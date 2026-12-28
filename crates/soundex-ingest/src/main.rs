use std::path::PathBuf;

use clap::{Parser, Subcommand};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "soundex-ingest", about = "Static dump ingestion & search index builder for Soundex")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Ingest a MusicBrainz dump directory (Milestone 1)
    Musicbrainz {
        #[arg(long)]
        dump_dir: PathBuf,
    },
    /// Ingest ListenBrainz popularity statistics (Milestone 1)
    Listenbrainz {
        #[arg(long)]
        dump_path: PathBuf,
    },
    /// Ingest an AcoustID Chromaprint dump (Milestone 3)
    Acoustid {
        #[arg(long)]
        dump_path: PathBuf,
    },
    /// Ingest a Discogs XML dump (Milestone 4)
    Discogs {
        #[arg(long)]
        dump_path: PathBuf,
    },
    /// Rebuild the Tantivy search index from PostgreSQL
    RebuildIndex {
        #[arg(long, env = "SOUNDEX_INDEX_DIR", default_value = "./data/tantivy")]
        index_dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();
    match cli.command {
        Command::Musicbrainz { dump_dir } => {
            info!(?dump_dir, "MusicBrainz ingestion will be implemented in Milestone 1");
        }
        Command::Listenbrainz { dump_path } => {
            info!(?dump_path, "ListenBrainz ingestion will be implemented in Milestone 1");
        }
        Command::Acoustid { dump_path } => {
            info!(?dump_path, "AcoustID ingestion will be implemented in Milestone 3");
        }
        Command::Discogs { dump_path } => {
            info!(?dump_path, "Discogs ingestion will be implemented in Milestone 4");
        }
        Command::RebuildIndex { index_dir } => {
            let _engine = soundex_search::SearchEngine::open_or_create(&index_dir)?;
            info!(?index_dir, "Initialized Tantivy index directory");
        }
    }

    Ok(())
}
