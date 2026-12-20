//! selfchat-community: runs a community server.
//!
//!   selfchat-community run          start the server (the default)
//!   selfchat-community owner-link   a link to create a community and own it
//!   selfchat-community status       what the server holds
//!   selfchat-community migrate --to postgres   move from SQLite to PostgreSQL

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use qrcode::render::unicode::Dense1x2;
use qrcode::QrCode;
use selfchat_community::db::{meta, Db, SQLITE_FILE};
use selfchat_community::endpoint::{id_string, CommunityEndpoint, EndpointConfig, DEFAULT_PORT};
use selfchat_community::files::Files;
use selfchat_community::key;
use selfchat_community::serve::Server;
use selfchat_proto::community::OwnerLink;

/// How long an owner link works.
const OWNER_LINK_VALID: Duration = Duration::from_secs(60 * 60);

#[derive(Parser)]
#[command(
    name = "selfchat-community",
    version,
    about = "selfchat community server"
)]
struct Cli {
    /// Where the server keeps its key and, with SQLite, its database.
    #[arg(
        long,
        global = true,
        env = "SELFCHAT_DATA_DIR",
        default_value = "/var/lib/selfchat-community"
    )]
    data_dir: PathBuf,

    /// A PostgreSQL database (postgres://…) instead of SQLite in the data folder.
    #[arg(
        long,
        global = true,
        env = "SELFCHAT_DATABASE_URL",
        hide_env_values = true
    )]
    database_url: Option<String>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Start the community server.
    Run(RunArgs),
    /// Show a link that creates a community on this server and makes
    /// whoever opens it first its owner. It works once, for an hour.
    OwnerLink,
    /// Show what this community server holds.
    Status,
    /// Move this server's communities from SQLite to the PostgreSQL database
    /// in SELFCHAT_DATABASE_URL. Stop the server first.
    Migrate {
        /// Where to.
        #[arg(long)]
        to: MoveTo,
    },
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum MoveTo {
    Postgres,
}

#[derive(clap::Args)]
struct RunArgs {
    /// Don't use public relays: only apps that can reach this machine
    /// directly can connect.
    #[arg(long, env = "SELFCHAT_NO_RELAYS")]
    no_relays: bool,

    /// The UDP port to listen on. Open it so apps connect straight to this
    /// server instead of through a relay. If it's taken, a free one is used.
    #[arg(long, default_value_t = DEFAULT_PORT)]
    port: u16,

    /// Don't publish this server's address to the Mainline DHT. Apps still
    /// connect through its links (its key and relay) and the addresses
    /// they last reached it at. Without this, the DHT is used where this
    /// machine can reach it.
    #[arg(long)]
    no_dht: bool,
}

impl Default for RunArgs {
    fn default() -> Self {
        Self {
            no_relays: false,
            port: DEFAULT_PORT,
            no_dht: false,
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // iroh's own news only when something's wrong; RUST_LOG for more.
    let quiet = "info,iroh=warn,iroh_mainline_address_lookup=off,iroh_mdns_address_lookup=warn,n0_mainline=off,swarm_discovery=warn,sqlx=warn";
    tracing_subscriber::fmt()
        // An empty RUST_LOG (Compose passes one through) means the default.
        .with_env_filter(
            match std::env::var("RUST_LOG")
                .ok()
                .filter(|v| !v.trim().is_empty())
            {
                Some(filter) => tracing_subscriber::EnvFilter::new(filter),
                None => tracing_subscriber::EnvFilter::new(quiet),
            },
        )
        // Colours only in a terminal, not in `docker logs` or the journal.
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();
    let cli = Cli::parse();
    match cli
        .command
        .as_ref()
        .unwrap_or(&Command::Run(RunArgs::default()))
    {
        Command::Run(args) => run(&cli, args).await,
        Command::OwnerLink => owner_link(&cli).await,
        Command::Status => status(&cli).await,
        Command::Migrate {
            to: MoveTo::Postgres,
        } => migrate(&cli).await,
    }
}

async fn open_db(cli: &Cli) -> Result<Arc<Db>> {
    Ok(Arc::new(
        Db::open(cli.database_url.as_deref(), &cli.data_dir).await?,
    ))
}

async fn run(cli: &Cli, args: &RunArgs) -> Result<()> {
    let db = open_db(cli).await?;
    let key = key::load_or_make(&cli.data_dir)?;
    tracing::info!(database = %db.backend(), data_dir = %cli.data_dir.display(), "starting the community server");
    let cfg = EndpointConfig {
        relays: !args.no_relays,
        port: args.port,
        dht: !args.no_dht,
        ..Default::default()
    };
    let files = Files::new(cli.data_dir.join("files"))?;
    let server = Arc::new(Server::new(db.clone(), files));
    // Uploads no message took, and files whose message was deleted.
    {
        let server = server.clone();
        tokio::spawn(async move {
            loop {
                match server.files.sweep(&server.db).await {
                    Ok(0) => {}
                    Ok(n) => tracing::info!(files = n, "threw away files no message holds"),
                    Err(e) => tracing::warn!(error = %e, "couldn't tidy the files folder"),
                }
                tokio::time::sleep(Duration::from_secs(60 * 60)).await;
            }
        });
    }
    let endpoint = CommunityEndpoint::start(key, server, cfg).await?;

    // On first start, print an owner link in the logs, so whoever started
    // the server can create the first community without running a command.
    if db.meta(meta::FIRST_OWNER_LINK).await?.is_none() {
        if !args.no_relays && !endpoint.online(Duration::from_secs(15)).await {
            tracing::warn!("no relay reached yet: the owner link below has no relay, so the app may take longer to connect");
        }
        let relay = endpoint.addr().relay_urls().next().map(|u| u.to_string());
        if let Some(relay) = &relay {
            db.set_meta(meta::RELAY, relay).await?;
        }
        print_owner_link(&db, id_string(&endpoint.id()), relay).await?;
        db.set_meta(
            meta::FIRST_OWNER_LINK,
            &selfchat_community::now().to_string(),
        )
        .await?;
    }

    shutdown_signal().await;
    tracing::info!("stopping");
    endpoint.shutdown().await;
    db.close().await;
    Ok(())
}

async fn owner_link(cli: &Cli) -> Result<()> {
    let db = open_db(cli).await?;
    let key = key::load(&cli.data_dir)?.with_context(|| {
        format!(
            "there's no community server in {} yet. Start it first (`selfchat-community run`).",
            cli.data_dir.display()
        )
    })?;
    let relay = db.meta(meta::RELAY).await?;
    if relay.is_none() {
        println!("Tip: start the server first (`selfchat-community run`) so the link includes its relay and connecting is quick.");
    }
    print_owner_link(&db, id_string(&key.public()), relay).await
}

async fn print_owner_link(db: &Db, server: String, relay: Option<String>) -> Result<()> {
    let token = db.new_owner_token(OWNER_LINK_VALID).await?;
    let link = OwnerLink {
        v: 1,
        server,
        relay,
        token,
    }
    .encode();
    let qr = QrCode::new(link.as_bytes())?
        .render::<Dense1x2>()
        .dark_color(Dense1x2::Light)
        .light_color(Dense1x2::Dark)
        .quiet_zone(true)
        .build();
    println!("\nTo create a community on this server and become its owner, open this link in the selfchat app (or scan this code on a phone):\n");
    println!("{qr}");
    println!("Or paste this link:\n  {link}\n");
    println!("It works once, for the next hour. Run `selfchat-community owner-link` for another.");
    Ok(())
}

async fn migrate(cli: &Cli) -> Result<()> {
    let file = cli.data_dir.join(SQLITE_FILE);
    anyhow::ensure!(
        file.exists(),
        "there's no SQLite database to move at {}",
        file.display()
    );
    let url = cli
        .database_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .context(
            "put the PostgreSQL database's address in SELFCHAT_DATABASE_URL (postgres://…) first",
        )?;
    let old = Db::open(None, &cli.data_dir).await?;
    let new = Db::open(Some(url), &cli.data_dir).await?;
    println!("Moving {} to PostgreSQL…", file.display());
    let rows = selfchat_community::migrate::to_postgres(&old, &new).await?;
    let (communities, members) = new
        .counts()
        .await
        .map_err(|_| anyhow::anyhow!("moved, but couldn't count the communities"))?;
    old.close().await;
    new.close().await;
    println!("Done: {communities} communities with {members} people in them ({rows} rows).");
    println!("Start the server with SELFCHAT_DATABASE_URL set from now on. Keep the data folder: it holds the server's key and the files people sent.");
    println!("The SQLite database is unchanged. Delete it once you've seen everything is there.");
    Ok(())
}

async fn status(cli: &Cli) -> Result<()> {
    let db = open_db(cli).await?;
    match key::load(&cli.data_dir)? {
        Some(key) => println!("Server: {}", id_string(&key.public())),
        None => println!(
            "Server: not started yet (no key in {})",
            cli.data_dir.display()
        ),
    }
    println!(
        "Relay: {}",
        db.meta(meta::RELAY)
            .await?
            .unwrap_or_else(|| "none yet".into())
    );
    let size = bytes(db.size().await?);
    match db.sqlite_file() {
        Some(file) => println!("Database: SQLite, {size} ({})", file.display()),
        None => println!("Database: PostgreSQL, {size}"),
    }
    println!("Key: {}", key::path(&cli.data_dir).display());
    match db.counts().await {
        Ok((communities, members)) => {
            println!("Communities: {communities}, with {members} people in them")
        }
        Err(_) => println!("Communities: couldn't count them"),
    }
    println!("Owner links waiting: {}", db.owner_tokens_waiting().await?);
    db.close().await;
    Ok(())
}

fn bytes(n: u64) -> String {
    match n {
        0..1_000 => format!("{n} B"),
        1_000..1_000_000 => format!("{:.1} kB", n as f64 / 1e3),
        1_000_000..1_000_000_000 => format!("{:.1} MB", n as f64 / 1e6),
        _ => format!("{:.1} GB", n as f64 / 1e9),
    }
}

/// Ctrl-C, or the stop signal Docker and systemd send.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("can listen for SIGTERM");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_is_the_default() {
        let cli = Cli::try_parse_from(["selfchat-community"]).unwrap();
        assert!(cli.command.is_none());
        let cli = Cli::try_parse_from(["selfchat-community", "owner-link", "--data-dir", "/tmp/x"])
            .unwrap();
        assert!(matches!(cli.command, Some(Command::OwnerLink)));
        assert_eq!(cli.data_dir, PathBuf::from("/tmp/x"));
    }

    #[test]
    fn sizes_read_well() {
        assert_eq!(bytes(512), "512 B");
        assert_eq!(bytes(2_500), "2.5 kB");
        assert_eq!(bytes(3_400_000), "3.4 MB");
    }
}
