use std::path::PathBuf;
use std::sync::Arc;

use clap::error::ErrorKind;
use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use kura_engine::auth::AuthConfig;
use kura_engine::{Config, Kura, PromotedAttrs, RuleWatcher, RuleWatcherConfig, S3Config};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(name = "kura", about = "Kura S3-backed AI agent trace storage engine")]
struct Cli {
    /// Optional subcommand. Without one, `kura` runs the server with the flags below.
    #[command(subcommand)]
    command: Option<Command>,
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
    #[arg(long, env = "KURA_S3_SECRET_KEY", default_value = "kurabenchpassword", hide_env_values = true)]
    s3_secret_key: String,
    /// Optional temporary AWS STS / SSO session token (`x-amz-security-token`).
    #[arg(long, env = "KURA_S3_SESSION_TOKEN", hide_env_values = true)]
    s3_session_token: Option<String>,
    #[arg(long, env = "KURA_S3_PREFIX", default_value = "kura")]
    s3_prefix: String,
    /// Optional local single-process data directory (no S3 or Docker required).
    #[arg(long, env = "KURA_DATA_DIR")]
    data_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 512)]
    cache_mb: u64,
    #[arg(long, env = "KURA_DISK_CACHE_DIR")]
    disk_cache_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 2048)]
    disk_cache_mb: u64,
    #[arg(long, default_value_t = 3)]
    wal_zstd_level: i32,
    #[arg(long, default_value_t = 6)]
    compact_zstd_level: i32,
    #[arg(long, default_value_t = 55_000)]
    compact_batch_max_rows: usize,
    #[arg(long, default_value_t = 32)]
    auto_compact_wal_runs: usize,
    #[arg(long, default_value_t = 48_000)]
    auto_compact_wal_rows: usize,
    #[arg(long, default_value_t = false)]
    read_only: bool,
    #[arg(long, default_value_t = 2_000)]
    replica_poll_ms: u64,
    #[arg(long)]
    retention_days: Option<u32>,
    /// Keep error/timeout traces forever when expiring old runs via retention.
    #[arg(long, default_value_t = false)]
    retention_keep_errors: bool,
    /// Keep annotated/scored traces forever when expiring old runs via retention.
    #[arg(long, default_value_t = false)]
    retention_keep_annotated: bool,
    /// Run as a stdio Model Context Protocol (MCP) JSON-RPC server instead of HTTP.
    #[arg(long, default_value_t = false)]
    mcp_stdio: bool,
    #[arg(long, default_value_t = 3_600)]
    orphan_gc_grace_secs: u64,
    #[arg(long, default_value_t = 30)]
    retired_deletion_grace_secs: u64,
    #[arg(long, default_value_t = 16)]
    max_concurrent_ingests: usize,
    /// Maximum concurrent read queries admitted before returning 429 Too Many Requests (1..=1024, default 8).
    #[arg(long, env = "KURA_MAX_CONCURRENT_QUERIES", default_value_t = 8, value_parser = clap::value_parser!(u16).range(1..=1024))]
    max_concurrent_queries: u16,
    /// Per-query execution timeout in seconds before returning 504 Gateway Timeout (1..=3600, default 30s).
    #[arg(long, env = "KURA_QUERY_TIMEOUT_SECS", default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=3600))]
    query_timeout_secs: u64,
    /// Bearer token with every permission: ingest, read, annotate, rules and admin routes (logged as "admin").
    #[arg(long, env = "KURA_ADMIN_TOKEN", hide_env_values = true)]
    admin_token: Option<String>,
    /// Bearer token that may read, search, export, tail, and use MCP read tools (logged as "read").
    #[arg(long, env = "KURA_READ_TOKEN", hide_env_values = true)]
    read_token: Option<String>,
    /// Bearer token that may only write spans: POST /v1/traces and /v1/ingest (logged as "ingest").
    #[arg(long, env = "KURA_INGEST_TOKEN", hide_env_values = true)]
    ingest_token: Option<String>,
    /// Bearer token that may do everything --read-token may, plus write annotations: POST
    /// /v1/annotations and MCP kura_annotate (logged as "annotate"). No ingest or admin routes.
    #[arg(long, env = "KURA_ANNOTATE_TOKEN", hide_env_values = true)]
    annotate_token: Option<String>,
    /// Bearer token that may do everything --read-token may, plus create, change, delete and
    /// backfill saved rules (logged as "rules"). No ingest or admin routes.
    #[arg(long, env = "KURA_RULES_TOKEN", hide_env_values = true)]
    rules_token: Option<String>,
    /// JSON file of named tokens ({"tokens": [{"name", "role", "token"}]}), re-read when it changes.
    #[arg(long, env = "KURA_TOKENS_FILE")]
    tokens_file: Option<PathBuf>,
    #[arg(long, default_value_t = 2)]
    s3_max_retries: usize,
    /// Pause between saved-rule watcher passes on the writer (ms).
    #[arg(long, env = "KURA_RULES_POLL_MS", default_value_t = 1_000)]
    rules_poll_ms: u64,
    /// How long a trace must receive no new spans before saved rules judge it, unless a rule
    /// sets its own `settled_for_ms` (ms).
    #[arg(long, env = "KURA_RULES_SETTLED_MS", default_value_t = kura_engine::DEFAULT_SETTLED_FOR_MS)]
    rules_settled_ms: u64,
    /// Attributes to store as typed columns in new runs, as path:type pairs (types: f64, i64,
    /// bool, string), e.g. `retrieval.latency_ms:f64,customer.id:string`. Repeatable.
    #[arg(long = "promote-attr", env = "KURA_PROMOTE_ATTRS")]
    promote_attr: Vec<String>,
    /// Memory ceiling per `POST /v1/sql` / `kura_sql` query in MiB (16..=65536, default 256). A query
    /// that needs more fails with an error instead of growing the process. Only used by builds
    /// with `--features sql`.
    #[arg(long, env = "KURA_SQL_MEMORY_LIMIT_MB", default_value_t = 256, value_parser = clap::value_parser!(u64).range(16..=65_536))]
    sql_memory_limit_mb: u64,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Check that an object store (or a --data-dir) supports what Kura needs: create-only PUTs,
    /// one winner per conditional-write race, read-after-write and list-after-write. Exits 0 only
    /// if every check passes.
    CheckStore(kura_engine::check_store::CheckStoreArgs),
}

/// Parse the command line. A server flag typed BEFORE a subcommand (`kura --data-dir /x
/// check-store`) is a usage error (exit 2): the subcommand has its own flags, so the server flag
/// would be silently dropped and `check-store` would probe the default endpoint instead. Only
/// flags typed on the command line count; `KURA_*` environment variables set for the server stay
/// allowed (which is why this is not clap's `args_conflicts_with_subcommands`).
fn parse_cli<I, T>(args: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let mut cmd = Cli::command();
    let matches = cmd.try_get_matches_from_mut(args)?;
    if let Some(sub) = matches.subcommand_name() {
        let typed: Vec<String> = cmd
            .get_arguments()
            .filter(|a| matches.value_source(a.get_id().as_str()) == Some(ValueSource::CommandLine))
            .map(|a| format!("--{}", a.get_long().unwrap_or(a.get_id().as_str())))
            .collect();
        if !typed.is_empty() {
            let msg = format!("{} must come after `{sub}`, not before it (e.g. `kura {sub} {}`)", typed.join(", "), typed[0]);
            return Err(cmd.error(ErrorKind::ArgumentConflict, msg));
        }
    }
    Cli::from_arg_matches(&matches)
}

/// `kura check-store`: print the report and exit 0 (all pass), 1 (a check failed) or 2 (could not run).
async fn check_store(args: kura_engine::check_store::CheckStoreArgs) -> ! {
    match kura_engine::check_store::run(&args).await {
        Ok(report) => {
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report).expect("report serializes"));
            } else {
                print!("{}", report.render_table());
            }
            std::process::exit(if report.passed() { 0 } else { 1 });
        }
        Err(e) => {
            eprintln!("kura check-store could not run: {e}");
            std::process::exit(2);
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Always write logs to stderr so `--mcp-stdio` JSON-RPC output on stdout is never corrupted.
    // The `kura::access` access log is on by default; silence it with
    // `RUST_LOG=warn,kura::access=off` (setting `RUST_LOG` replaces the whole default filter).
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn,kura::access=info".into()),
        )
        .init();

    let cli = parse_cli(std::env::args_os()).unwrap_or_else(|e| e.exit());
    if let Some(Command::CheckStore(args)) = cli.command {
        check_store(args).await;
    }
    let auth_cfg = AuthConfig {
        admin_token: cli.admin_token.clone(),
        read_token: cli.read_token,
        ingest_token: cli.ingest_token,
        annotate_token: cli.annotate_token,
        rules_token: cli.rules_token,
        tokens_file: cli.tokens_file,
    };
    let cfg = Config {
        s3: S3Config {
            endpoint: cli.s3_endpoint,
            bucket: cli.s3_bucket,
            region: cli.s3_region,
            access_key: cli.s3_access_key,
            secret_key: cli.s3_secret_key,
            session_token: cli.s3_session_token,
            prefix: cli.s3_prefix,
            allow_http: true,
            max_retries: cli.s3_max_retries,
        },
        data_dir: cli.data_dir,
        cache_max_bytes: cli.cache_mb * 1024 * 1024,
        disk_cache_dir: cli.disk_cache_dir,
        disk_cache_max_bytes: cli.disk_cache_mb * 1024 * 1024,
        wal_zstd_level: cli.wal_zstd_level,
        compact_zstd_level: cli.compact_zstd_level,
        compact_batch_max_rows: cli.compact_batch_max_rows,
        max_spans_per_compacted_run: cli.compact_batch_max_rows.max(60_000),
        auto_compact_wal_runs: cli.auto_compact_wal_runs,
        auto_compact_wal_rows: cli.auto_compact_wal_rows,
        read_only: cli.read_only,
        replica_poll_ms: cli.replica_poll_ms,
        retention_days: cli.retention_days,
        retention_keep_errors: cli.retention_keep_errors,
        retention_keep_annotated: cli.retention_keep_annotated,
        orphan_gc_grace_secs: cli.orphan_gc_grace_secs,
        retired_deletion_grace_secs: cli.retired_deletion_grace_secs,
        max_concurrent_ingests: cli.max_concurrent_ingests,
        max_concurrent_queries: usize::from(cli.max_concurrent_queries),
        query_timeout_secs: cli.query_timeout_secs,
        admin_token: cli.admin_token,
        promoted_attrs: PromotedAttrs::parse(&cli.promote_attr.join(","))?,
        sql_memory_limit_mb: cli.sql_memory_limit_mb,
    };

    // Load and validate token flags / `--tokens-file` once before `Kura::open`: opening writes a
    // new fencing nonce to `CURRENT`, so a bad config must abort before it fences out a healthy
    // writer and startup never reads `--tokens-file` a second time.
    let prepared_auth = if cli.mcp_stdio {
        None
    } else {
        Some(kura_engine::auth::Authenticator::prepare(&auth_cfg)?)
    };
    let engine = Arc::new(Kura::open(cfg).await?);
    // Load every live run's Bloom frame in the background so the first trace lookup after a
    // restart already prunes (`CURRENT` no longer carries the filters, issue #17).
    engine.spawn_bloom_prefetch().await;
    // Saved rules are judged on the writer only; `spawn` returns `None` on a `--read-only` replica.
    let watcher_cfg = RuleWatcherConfig {
        poll_ms: cli.rules_poll_ms,
        default_settled_for_ms: cli.rules_settled_ms,
        ..RuleWatcherConfig::default()
    };
    let watcher = RuleWatcher::spawn(&engine, watcher_cfg);
    let res = if cli.mcp_stdio {
        kura_engine::mcp::serve_stdio(engine).await
    } else {
        kura_engine::server::serve_with_prepared_auth(
            engine,
            &cli.listen,
            prepared_auth.expect("prepared auth loaded for HTTP mode"),
        )
        .await
    };
    if let Some(w) = watcher {
        w.stop().await;
    }
    res?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::{parse_cli, Cli, Command};

    /// Server flags keep working without a subcommand; `check-store` takes its own flags.
    #[test]
    fn server_flags_and_check_store_subcommand_both_parse() {
        use clap::Parser;
        let cli = Cli::try_parse_from(["kura", "--listen", "0.0.0.0:1", "--data-dir", "/tmp/x"]).unwrap();
        assert!(cli.command.is_none());
        assert_eq!(cli.listen, "0.0.0.0:1");
        let cli = Cli::try_parse_from(["kura", "check-store", "--s3-bucket", "b", "--rounds", "2"]).unwrap();
        let Some(super::Command::CheckStore(args)) = cli.command else { panic!("subcommand") };
        assert_eq!((args.s3_bucket.as_str(), args.rounds, args.concurrency), ("b", 2, 16));
    }

    /// `kura --help` prints `[env: NAME=value]` for env-backed flags unless the value is hidden;
    /// a token set in the environment must never show up there.
    #[test]
    fn token_flags_hide_env_values_in_help() {
        let cmd = Cli::command();
        for id in ["admin_token", "read_token", "ingest_token", "annotate_token", "rules_token", "s3_secret_key", "s3_session_token"] {
            let arg = cmd.get_arguments().find(|a| a.get_id() == id).unwrap();
            assert!(arg.is_hide_env_values_set(), "--{id} must set hide_env_values");
        }
        let check_cmd = cmd.find_subcommand("check-store").unwrap();
        for id in ["s3_secret_key", "s3_session_token"] {
            let arg = check_cmd.get_arguments().find(|a| a.get_id() == id).unwrap();
            assert!(arg.is_hide_env_values_set(), "check-store --{id} must set hide_env_values");
        }
        for (id, env) in [("annotate_token", "KURA_ANNOTATE_TOKEN"), ("rules_token", "KURA_RULES_TOKEN")] {
            let arg = cmd.get_arguments().find(|a| a.get_id() == id).unwrap();
            assert_eq!(arg.get_env().and_then(|e| e.to_str()), Some(env), "--{id}");
        }
    }

    /// A server flag before `check-store` would be dropped and the default endpoint probed
    /// instead, so it is refused; the same flag after the subcommand, or set through `KURA_*`
    /// environment variables, works.
    #[test]
    fn server_flags_before_a_subcommand_are_refused_but_env_vars_are_not() {
        for argv in [&["kura", "--s3-bucket", "b", "check-store"][..], &["kura", "--data-dir", "/tmp/x", "check-store"]] {
            let err = parse_cli(argv).unwrap_err();
            assert_eq!((err.kind(), err.exit_code()), (clap::error::ErrorKind::ArgumentConflict, 2), "{argv:?}");
            assert!(err.to_string().contains("must come after `check-store`"), "{err}");
        }
        let cli = parse_cli(["kura", "check-store", "--data-dir", "/tmp/x"]).unwrap();
        let Some(Command::CheckStore(args)) = cli.command else { panic!("subcommand") };
        assert_eq!(args.data_dir.as_deref(), Some(std::path::Path::new("/tmp/x")));
        // The only test in this binary that touches the environment; the others pass every
        // KURA_S3_BUCKET-backed flag they assert on explicitly.
        unsafe { std::env::set_var("KURA_S3_BUCKET", "b") };
        let cli = parse_cli(["kura", "check-store"]);
        unsafe { std::env::remove_var("KURA_S3_BUCKET") };
        let Some(Command::CheckStore(args)) = cli.unwrap().command else { panic!("subcommand") };
        assert_eq!(args.s3_bucket, "b");
    }
}
