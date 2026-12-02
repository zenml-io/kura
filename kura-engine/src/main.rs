use std::sync::Arc;

use clap::Parser;
use kura_engine::{Config, Kura, S3Config};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(name = "kura", about = "Kura S3-backed AI agent trace storage engine")]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:18095")]
    listen: String,
    #[arg(long, env = "KURA_S3_ENDPOINT", default_value = "http://127.0.0.1:19000")]
    s3_endpoint: String,
    #[arg(long, env = "KURA_S3_BUCKET", default_value = "kura-engine")]
    s3_bucket: String,
    #[arg(long, env = "KURA_S3_REGION", default_value = "us-east-1")]
    s3_region: String,
    #[arg(long, env = "KURA_S3_ACCESS_KEY", default_value = "kuraadmin")]
    s3_access_key: String,
    #[arg(long, env = "KURA_S3_SECRET_KEY", default_value = "kurabenchpassword")]
    s3_secret_key: String,
    #[arg(long, env = "KURA_S3_PREFIX", default_value = "kura")]
    s3_prefix: String,
    #[arg(long, default_value_t = 512)]
    cache_mb: u64,
    #[arg(long, default_value_t = 3)]
    wal_zstd_level: i32,
    #[arg(long, default_value_t = 6)]
    compact_zstd_level: i32,
    #[arg(long, default_value_t = 2)]
    s3_max_retries: usize,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .init();

    let cli = Cli::parse();
    let cfg = Config {
        s3: S3Config {
            endpoint: cli.s3_endpoint,
            bucket: cli.s3_bucket,
            region: cli.s3_region,
            access_key: cli.s3_access_key,
            secret_key: cli.s3_secret_key,
            prefix: cli.s3_prefix,
            allow_http: true,
            max_retries: cli.s3_max_retries,
        },
        cache_max_bytes: cli.cache_mb * 1024 * 1024,
        wal_zstd_level: cli.wal_zstd_level,
        compact_zstd_level: cli.compact_zstd_level,
        ..Default::default()
    };

    let engine = Arc::new(Kura::open(cfg).await?);
    kura_engine::server::serve(engine, &cli.listen).await?;
    Ok(())
}
