//! Searching a community's messages, only in the channels the searcher
//! may see.

use selfchat_proto::community::{
    limits, CommunityErrorCode as Code, Message, SearchHas, SearchQuery,
};

use super::{refuse, sql, MessageRow, Outcome, MESSAGE_COLUMNS};
use crate::access;
use crate::db::Db;

/// A value to bind into the search's SQL.
enum Bind {
    Text(String),
    Int(i64),
}

/// `text` as a LIKE pattern that matches it anywhere (escape character `\`).
fn contains(text: &str) -> String {
    let mut out = String::from("%");
    for c in text.chars() {
        if matches!(c, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('%');
    out
}

impl Db {
    /// Messages matching `query` in the channels of `community` that `by`
    /// can see, newest first, and whether an older page has more.
    pub async fn search(
        &self,
        community: &str,
        by: &str,
        query: &SearchQuery,
    ) -> Outcome<(Vec<Message>, bool)> {
        let words: Vec<String> = query
            .words
            .split_whitespace()
            .map(str::to_lowercase)
            .collect();
        if query.words.chars().count() > limits::SEARCH {
            return refuse(Code::Invalid, "That search is too long.");
        }
        let has_filter = query.from.is_some()
            || query.mentions.is_some()
            || query.has.is_some()
            || query.before.is_some()
            || query.after.is_some();
        if words.is_empty() && !has_filter {
            return refuse(Code::Invalid, "Type a word or add a filter to search.");
        }

        let mut conn = self.pool().acquire().await?;
        let conn = &mut *conn;
        let mut channels: Vec<String> = access::visible_channels_in(conn, community, by)
            .await?
            .into_iter()
            .collect();
        if channels.is_empty() {
            // Not in the community, or nothing to see in it.
            access::access_in(conn, community, by).await?;
        }
        channels.sort();
        if let Some(channel) = &query.channel {
            if !channels.contains(channel) {
                return refuse(Code::NotFound, "There's no such channel.");
            }
            channels = vec![channel.clone()];
        }
        if channels.is_empty() {
            return Ok((vec![], false));
        }

        let mut binds: Vec<Bind> = vec![];
        let next = |bind: Bind, binds: &mut Vec<Bind>| {
            binds.push(bind);
            format!("${}", binds.len())
        };
        let mut wheres: Vec<String> = vec![];
        let slots: Vec<String> = channels
            .iter()
            .map(|c| next(Bind::Text(c.clone()), &mut binds))
            .collect();
        wheres.push(format!("channel IN ({})", slots.join(", ")));
        for word in &words {
            let slot = next(Bind::Text(contains(word)), &mut binds);
            wheres.push(format!("LOWER(text) LIKE {slot} ESCAPE '\\'"));
        }
        if let Some(from) = &query.from {
            let slot = next(Bind::Text(from.clone()), &mut binds);
            wheres.push(format!("author = {slot}"));
        }
        if let Some(who) = &query.mentions {
            // Mentions are kept as a JSON list of identities.
            let slot = next(Bind::Text(contains(&format!("\"{who}\""))), &mut binds);
            wheres.push(format!("mentions LIKE {slot} ESCAPE '\\'"));
        }
        match query.has {
            Some(SearchHas::File) => {
                wheres.push("EXISTS (SELECT 1 FROM files f WHERE f.message = messages.id)".into())
            }
            Some(SearchHas::Image) => wheres.push(
                "EXISTS (SELECT 1 FROM files f WHERE f.message = messages.id AND f.mime LIKE 'image/%')"
                    .into(),
            ),
            Some(SearchHas::Video) => wheres.push(
                "EXISTS (SELECT 1 FROM files f WHERE f.message = messages.id AND f.mime LIKE 'video/%')"
                    .into(),
            ),
            Some(SearchHas::Link) => wheres.push(
                "(LOWER(text) LIKE '%http://%' OR LOWER(text) LIKE '%https://%')".into(),
            ),
            None => {}
        }
        if let Some(before) = query.before {
            let slot = next(Bind::Int(before), &mut binds);
            wheres.push(format!("sent_at < {slot}"));
        }
        if let Some(after) = query.after {
            let slot = next(Bind::Int(after), &mut binds);
            wheres.push(format!("sent_at >= {slot}"));
        }
        if let Some(older) = &query.older_than {
            let row: Option<(i64, String)> = sqlx::query_as(
                "SELECT m.sent_at, m.channel FROM messages m JOIN channels c ON c.id = m.channel WHERE m.id = $1 AND c.community = $2",
            )
            .bind(older)
            .bind(community)
            .fetch_optional(&mut *conn)
            .await?;
            let Some((at, channel)) = row else {
                return refuse(Code::NotFound, "There's no such message.");
            };
            // Only a message in a channel they can see marks a place.
            if !channels.contains(&channel)
                && !self
                    .visible_channels(community, by)
                    .await?
                    .contains(&channel)
            {
                return refuse(Code::NotFound, "There's no such message.");
            }
            let at_slot = next(Bind::Int(at), &mut binds);
            let id_slot = next(Bind::Text(older.clone()), &mut binds);
            wheres.push(format!(
                "(sent_at < {at_slot} OR (sent_at = {at_slot} AND id < {id_slot}))"
            ));
        }

        let limit = query.limit.clamp(1, limits::PAGE) as i64;
        let limit_slot = next(Bind::Int(limit + 1), &mut binds);
        let statement = sql(format!(
            "SELECT {MESSAGE_COLUMNS} FROM messages WHERE {} ORDER BY sent_at DESC, id DESC LIMIT {limit_slot}",
            wheres.join(" AND ")
        ));
        let mut q = sqlx::query_as::<_, MessageRow>(statement);
        for bind in binds {
            q = match bind {
                Bind::Text(t) => q.bind(t),
                Bind::Int(i) => q.bind(i),
            };
        }
        let rows: Vec<MessageRow> = q.fetch_all(&mut *conn).await?;
        let more = rows.len() as i64 > limit;
        let rows = &rows[..rows.len().min(limit as usize)];
        Ok((self.with_extras(rows).await?, more))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use selfchat_proto::community::{ChannelKind, OverrideTarget, Permission, EVERYONE};
    use selfchat_proto::identity::DeviceKey;

    use super::super::Fail;
    use super::*;

    const OWNER: &str = "owner";

    /// A community with Bob in it, its `general` channel, and a second
    /// channel `books` that only the owner can see.
    async fn setup() -> (tempfile::TempDir, Db, String, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(None, dir.path()).await.unwrap();
        let token = db.new_owner_token(Duration::from_secs(60)).await.unwrap();
        let key = DeviceKey::generate().public().encode();
        let community = db
            .create_community(&token, &key, "Book club", OWNER)
            .await
            .unwrap()
            .id;
        let code = db
            .create_invite(&community, OWNER, None, None)
            .await
            .unwrap()
            .code;
        db.join(&code, "bob").await.unwrap();
        let general = db
            .snapshot(&community, OWNER, &|_| false)
            .await
            .unwrap()
            .channels[0]
            .id
            .clone();
        let (secret, _) = db
            .create_channel(&community, OWNER, "secret", ChannelKind::Text, None)
            .await
            .unwrap();
        let everyone = OverrideTarget::Role {
            id: EVERYONE.into(),
        };
        db.set_override(
            &secret.id,
            OWNER,
            &everyone,
            &[],
            &[Permission::ViewChannel],
        )
        .await
        .unwrap();
        (dir, db, community, general, secret.id)
    }

    fn query(words: &str) -> SearchQuery {
        SearchQuery {
            words: words.into(),
            limit: 50,
            ..Default::default()
        }
    }

    fn texts(found: &(Vec<Message>, bool)) -> Vec<String> {
        found.0.iter().map(|m| m.text.clone()).collect()
    }

    async fn say(db: &Db, channel: &str, by: &str, text: &str, mentions: &[String]) -> Message {
        // Messages sent in the same millisecond have no order worth testing.
        tokio::time::sleep(Duration::from_millis(3)).await;
        let nonce = crate::store::new_id();
        db.send(channel, by, text, &nonce, None, &[], mentions)
            .await
            .unwrap()
            .0
    }

    fn refused<T: std::fmt::Debug>(outcome: Outcome<T>) -> Code {
        match outcome {
            Err(Fail::Refused(code, _)) => code,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn every_word_must_be_there_in_any_case_and_order() {
        let (_dir, db, community, general, _) = setup().await;
        say(&db, &general, OWNER, "Trip to the Lake on Friday", &[]).await;
        say(&db, &general, "bob", "the lake is cold", &[]).await;
        say(&db, &general, "bob", "100% sure_thing", &[]).await;
        assert_eq!(
            texts(
                &db.search(&community, "bob", &query("LAKE trip"))
                    .await
                    .unwrap()
            ),
            ["Trip to the Lake on Friday"]
        );
        let both = db.search(&community, "bob", &query("lake")).await.unwrap();
        assert_eq!(
            texts(&both),
            ["the lake is cold", "Trip to the Lake on Friday"]
        );
        // % and _ are plain characters.
        assert_eq!(
            texts(&db.search(&community, "bob", &query("100%")).await.unwrap()).len(),
            1
        );
        assert!(
            db.search(&community, "bob", &query("%"))
                .await
                .unwrap()
                .0
                .len()
                == 1
        );
        assert!(
            db.search(&community, "bob", &query("_"))
                .await
                .unwrap()
                .0
                .len()
                == 1
        );
        assert!(
            db.search(&community, "bob", &query("sure_"))
                .await
                .unwrap()
                .0
                .len()
                == 1
        );
        assert!(db
            .search(&community, "bob", &query("sureXthing"))
            .await
            .unwrap()
            .0
            .is_empty());
    }

    #[tokio::test]
    async fn empty_and_too_long_searches_are_refused() {
        let (_dir, db, community, _, _) = setup().await;
        assert_eq!(
            refused(db.search(&community, "bob", &query("  ")).await),
            Code::Invalid
        );
        let long = "a".repeat(limits::SEARCH + 1);
        assert_eq!(
            refused(db.search(&community, "bob", &query(&long)).await),
            Code::Invalid
        );
        assert_eq!(
            refused(db.search(&community, "stranger", &query("a")).await),
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn filters_narrow_the_results() {
        let (_dir, db, community, general, _) = setup().await;
        let plain = say(&db, &general, OWNER, "plain note", &[]).await;
        say(&db, &general, "bob", "see https://example.org now", &[]).await;
        say(&db, &general, "bob", "hello @owner", &[OWNER.to_string()]).await;
        // A message with a picture and one with a video.
        let image = db
            .add_file(
                "img1",
                &community,
                &general,
                "bob",
                "a.png",
                "image/png",
                3,
                None,
                None,
            )
            .await
            .unwrap();
        let video = db
            .add_file(
                "vid1",
                &community,
                &general,
                "bob",
                "a.mp4",
                "video/mp4",
                3,
                None,
                None,
            )
            .await
            .unwrap();
        let (pic, _) = db
            .send(
                &general,
                "bob",
                "a picture",
                "n-pic",
                None,
                &[image.id],
                &[],
            )
            .await
            .unwrap();
        db.send(&general, "bob", "a film", "n-vid", None, &[video.id], &[])
            .await
            .unwrap();

        let by = |q: SearchQuery| {
            let db = &db;
            let community = &community;
            async move { texts(&db.search(community, "bob", &q).await.unwrap()) }
        };
        assert_eq!(
            by(SearchQuery {
                from: Some(OWNER.into()),
                ..query("")
            })
            .await,
            ["plain note"]
        );
        assert_eq!(
            by(SearchQuery {
                mentions: Some(OWNER.into()),
                ..query("")
            })
            .await,
            ["hello @owner"]
        );
        assert_eq!(
            by(SearchQuery {
                has: Some(SearchHas::Link),
                ..query("")
            })
            .await,
            ["see https://example.org now"]
        );
        assert_eq!(
            by(SearchQuery {
                has: Some(SearchHas::Image),
                ..query("")
            })
            .await,
            ["a picture"]
        );
        assert_eq!(
            by(SearchQuery {
                has: Some(SearchHas::Video),
                ..query("")
            })
            .await,
            ["a film"]
        );
        assert_eq!(
            by(SearchQuery {
                has: Some(SearchHas::File),
                ..query("")
            })
            .await
            .len(),
            2
        );
        // Words and a filter together.
        assert!(by(SearchQuery {
            has: Some(SearchHas::Image),
            ..query("film")
        })
        .await
        .is_empty());
        // Time: before is exclusive, after inclusive.
        assert_eq!(
            by(SearchQuery {
                after: Some(pic.sent_at),
                ..query("")
            })
            .await
            .first()
            .map(String::as_str),
            Some("a film")
        );
        assert!(by(SearchQuery {
            before: Some(plain.sent_at),
            ..query("note")
        })
        .await
        .is_empty());
        assert_eq!(
            by(SearchQuery {
                after: Some(plain.sent_at),
                ..query("note")
            })
            .await
            .len(),
            1
        );
    }

    #[tokio::test]
    async fn a_channel_you_cant_see_is_never_searched() {
        let (_dir, db, community, general, secret) = setup().await;
        say(&db, &general, OWNER, "open plans", &[]).await;
        say(&db, &secret, OWNER, "secret plans", &[]).await;
        assert_eq!(
            texts(&db.search(&community, "bob", &query("plans")).await.unwrap()),
            ["open plans"]
        );
        assert_eq!(
            texts(&db.search(&community, OWNER, &query("plans")).await.unwrap()).len(),
            2
        );
        // Narrowing to a channel you can't see is a not-found, as is a
        // paging mark in it.
        let narrowed = SearchQuery {
            channel: Some(secret.clone()),
            ..query("plans")
        };
        assert_eq!(
            refused(db.search(&community, "bob", &narrowed).await),
            Code::NotFound
        );
        let (hidden, _) = db.messages(&secret, OWNER, None, 10).await.unwrap();
        let mark = SearchQuery {
            older_than: Some(hidden[0].id.clone()),
            ..query("plans")
        };
        assert_eq!(
            refused(db.search(&community, "bob", &mark).await),
            Code::NotFound
        );
        // The owner can narrow to either.
        let only = SearchQuery {
            channel: Some(secret),
            ..query("plans")
        };
        assert_eq!(
            texts(&db.search(&community, OWNER, &only).await.unwrap()),
            ["secret plans"]
        );
    }

    #[tokio::test]
    async fn pages_follow_on_with_older_than() {
        let (_dir, db, community, general, _) = setup().await;
        for i in 0..5 {
            say(&db, &general, "bob", &format!("note {i}"), &[]).await;
        }
        let first = db
            .search(
                &community,
                "bob",
                &SearchQuery {
                    limit: 2,
                    ..query("note")
                },
            )
            .await
            .unwrap();
        assert!(first.1, "more to come");
        let second = db
            .search(
                &community,
                "bob",
                &SearchQuery {
                    limit: 2,
                    older_than: Some(first.0[1].id.clone()),
                    ..query("note")
                },
            )
            .await
            .unwrap();
        assert!(second.1);
        let third = db
            .search(
                &community,
                "bob",
                &SearchQuery {
                    limit: 2,
                    older_than: Some(second.0[1].id.clone()),
                    ..query("note")
                },
            )
            .await
            .unwrap();
        assert!(!third.1);
        let all: Vec<String> = [first, second, third].iter().flat_map(texts).collect();
        assert_eq!(all, ["note 4", "note 3", "note 2", "note 1", "note 0"]);
    }
}
