//! Who may do what: roles and overrides read from the database, decided
//! by [`selfchat_proto::community::permissions`], the same function the app
//! uses. Every request that changes or reads a community asks here.

use std::collections::{BTreeSet, HashSet};

use selfchat_proto::community::{
    self as proto, CommunityErrorCode as Code, CommunityRole, Permission, PermissionOverride,
    Place, Role, Who,
};
use sqlx::AnyConnection;

use crate::store::{Fail, Outcome};

/// Where a permission is asked about.
#[derive(Debug, Clone, Copy)]
pub enum At<'a> {
    Community,
    Category(&'a str),
    Channel(&'a str),
}

/// Someone in a community, and the community's roles.
#[derive(Debug, Clone)]
pub struct Access {
    pub identity: String,
    pub owner: bool,
    /// Their roles, besides everyone.
    pub roles: Vec<String>,
    /// The community's roles, highest first.
    pub all: Vec<CommunityRole>,
}

type RoleRow = (String, String, Option<String>, i64, i64, String);

fn role_from((id, name, color, position, listed, permissions): RoleRow) -> CommunityRole {
    CommunityRole {
        id,
        name,
        color: color.filter(|c| !c.is_empty()),
        position: position.max(0) as u32,
        listed: listed != 0,
        permissions: serde_json::from_str(&permissions).unwrap_or_default(),
    }
}

pub fn overrides_from(json: &str) -> Vec<PermissionOverride> {
    serde_json::from_str(json).unwrap_or_default()
}

/// A community's roles, highest first.
pub async fn roles_in(conn: &mut AnyConnection, community: &str) -> Outcome<Vec<CommunityRole>> {
    let rows: Vec<RoleRow> = sqlx::query_as(
        "SELECT id, name, color, position, listed, permissions FROM roles WHERE community = $1 ORDER BY position DESC, id",
    )
    .bind(community)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().map(role_from).collect())
}

/// Someone's roles, besides everyone.
pub async fn member_roles_in(
    conn: &mut AnyConnection,
    community: &str,
    identity: &str,
) -> Outcome<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT role FROM member_roles WHERE community = $1 AND identity = $2 ORDER BY role",
    )
    .bind(community)
    .bind(identity)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().map(|(r,)| r).collect())
}

pub async fn owner_in(conn: &mut AnyConnection, community: &str) -> Outcome<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as("SELECT owner FROM communities WHERE id = $1")
        .bind(community)
        .fetch_optional(&mut *conn)
        .await?;
    Ok(row.map(|(o,)| o))
}

/// Someone's access to a community, or a refusal that doesn't say whether
/// it exists when they're not in it.
pub async fn access_in(
    conn: &mut AnyConnection,
    community: &str,
    identity: &str,
) -> Outcome<Access> {
    let member: Option<(String,)> =
        sqlx::query_as("SELECT identity FROM members WHERE community = $1 AND identity = $2")
            .bind(community)
            .bind(identity)
            .fetch_optional(&mut *conn)
            .await?;
    if member.is_none() {
        return Err(Fail::Refused(
            Code::NotFound,
            "There's no such community, or you're not in it.".into(),
        ));
    }
    Ok(Access {
        identity: identity.into(),
        owner: owner_in(conn, community).await?.as_deref() == Some(identity),
        roles: member_roles_in(conn, community, identity).await?,
        all: roles_in(conn, community).await?,
    })
}

/// A channel's overrides, whether it follows its category, and the
/// category's overrides. Refuses if it isn't in this community.
async fn channel_place_in(
    conn: &mut AnyConnection,
    community: &str,
    channel: &str,
) -> Outcome<(
    Vec<PermissionOverride>,
    bool,
    Option<Vec<PermissionOverride>>,
)> {
    let row: Option<(Option<String>, String, i64)> =
        sqlx::query_as("SELECT category, overrides, follows_category FROM channels WHERE id = $1 AND community = $2")
            .bind(channel)
            .bind(community)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((category, own, follows)) = row else {
        return Err(Fail::Refused(
            Code::NotFound,
            "There's no such channel.".into(),
        ));
    };
    let category = match category {
        Some(c) => category_overrides_in(conn, &c).await?,
        None => None,
    };
    Ok((overrides_from(&own), follows != 0, category))
}

async fn category_overrides_in(
    conn: &mut AnyConnection,
    category: &str,
) -> Outcome<Option<Vec<PermissionOverride>>> {
    let row: Option<(String,)> = sqlx::query_as("SELECT overrides FROM categories WHERE id = $1")
        .bind(category)
        .fetch_optional(&mut *conn)
        .await?;
    Ok(row.map(|(o,)| overrides_from(&o)))
}

impl Access {
    pub fn who(&self) -> Who<'_> {
        Who {
            identity: &self.identity,
            owner: self.owner,
            roles: &self.roles,
        }
    }

    /// Where they stand: you only manage roles and people below you.
    pub fn rank(&self) -> u32 {
        proto::rank(self.who(), &self.all)
    }

    /// What they may do in the community as a whole.
    pub fn community(&self) -> BTreeSet<Permission> {
        proto::permissions(self.who(), &self.all, Place::community())
    }

    /// What they may do at `at` in `community`.
    pub async fn at(
        &self,
        conn: &mut AnyConnection,
        community: &str,
        at: At<'_>,
    ) -> Outcome<BTreeSet<Permission>> {
        Ok(match at {
            At::Community => self.community(),
            At::Category(category) => {
                let found: Option<(String,)> = sqlx::query_as(
                    "SELECT overrides FROM categories WHERE id = $1 AND community = $2",
                )
                .bind(category)
                .bind(community)
                .fetch_optional(&mut *conn)
                .await?;
                let Some((own,)) = found else {
                    return Err(Fail::Refused(
                        Code::NotFound,
                        "There's no such category.".into(),
                    ));
                };
                let own = overrides_from(&own);
                proto::permissions(self.who(), &self.all, Place::category(&own))
            }
            At::Channel(channel) => {
                let (own, follows, category) = channel_place_in(conn, community, channel).await?;
                let set = proto::permissions(
                    self.who(),
                    &self.all,
                    Place::channel(&own, follows, category.as_deref()),
                );
                // A channel you can't see is no channel at all.
                if !set.contains(&Permission::ViewChannel) {
                    return Err(Fail::Refused(
                        Code::NotFound,
                        "There's no such channel.".into(),
                    ));
                }
                set
            }
        })
    }

    /// The old three tiers, for apps from before roles.
    pub fn tier(&self) -> Role {
        tier(self.owner, &self.community())
    }
}

/// Owner, moderator (anyone who can look after channels or people) or member.
pub fn tier(owner: bool, community: &BTreeSet<Permission>) -> Role {
    if owner {
        Role::Owner
    } else if community.contains(&Permission::ManageChannels)
        || community.contains(&Permission::RemoveMembers)
    {
        Role::Moderator
    } else {
        Role::Member
    }
}

/// Refuses unless `set` has `permission`.
pub fn need(set: &BTreeSet<Permission>, permission: Permission, message: &str) -> Outcome<()> {
    if set.contains(&permission) {
        Ok(())
    } else {
        Err(Fail::Refused(Code::NotAllowed, message.into()))
    }
}

/// Someone's access, and that they may do `permission` at `at`.
pub async fn require(
    conn: &mut AnyConnection,
    community: &str,
    identity: &str,
    at: At<'_>,
    permission: Permission,
    message: &str,
) -> Outcome<(Access, BTreeSet<Permission>)> {
    let access = access_in(conn, community, identity).await?;
    let set = access.at(conn, community, at).await?;
    need(&set, permission, message)?;
    Ok((access, set))
}

/// The channels someone can see in a community.
pub async fn visible_channels_in(
    conn: &mut AnyConnection,
    community: &str,
    identity: &str,
) -> Outcome<HashSet<String>> {
    let access = match access_in(conn, community, identity).await {
        Ok(a) => a,
        Err(Fail::Refused(..)) => return Ok(HashSet::new()),
        Err(e) => return Err(e),
    };
    let channels: Vec<(String, Option<String>, String, i64)> = sqlx::query_as(
        "SELECT id, category, overrides, follows_category FROM channels WHERE community = $1",
    )
    .bind(community)
    .fetch_all(&mut *conn)
    .await?;
    let categories: Vec<(String, String)> =
        sqlx::query_as("SELECT id, overrides FROM categories WHERE community = $1")
            .bind(community)
            .fetch_all(&mut *conn)
            .await?;
    let categories: Vec<(String, Vec<PermissionOverride>)> = categories
        .into_iter()
        .map(|(id, o)| (id, overrides_from(&o)))
        .collect();
    let mut out = HashSet::new();
    for (id, category, own, follows) in channels {
        let own = overrides_from(&own);
        let category = category.and_then(|c| {
            categories
                .iter()
                .find(|(id, _)| *id == c)
                .map(|(_, o)| o.as_slice())
        });
        let set = proto::permissions(
            access.who(),
            &access.all,
            Place::channel(&own, follows != 0, category),
        );
        if set.contains(&Permission::ViewChannel) {
            out.insert(id);
        }
    }
    Ok(out)
}
