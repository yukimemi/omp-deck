use clap::{Parser, Subcommand};
use omp_deck::bind::{choose_bind, tailscale_ip_output};
use omp_deck::config::Config;
use omp_deck::omp::{Omp, RealOmp};
use omp_deck::registry::LocalRegistry;
use omp_deck::relay::Relay;
use omp_deck::repos;
use omp_deck::server::Launcher;
use omp_deck::update::{self, RealUpdater};
use omp_deck::{notify, now_ms, server, view};
use std::future::IntoFuture;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

fn register_listener(mut address: SocketAddr) -> std::io::Result<tempfile::NamedTempFile> {
    let dir = dirs::home_dir()
        .ok_or(std::io::ErrorKind::NotFound)?
        .join(".omp-deck")
        .join("listeners");
    std::fs::create_dir_all(&dir)?;
    if address.ip().is_unspecified() {
        address.set_ip(if address.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    let mut file = tempfile::Builder::new()
        .prefix(&format!("{}-", std::process::id()))
        .suffix(".url")
        .tempfile_in(dir)?;
    writeln!(file, "http://{address}")?;
    Ok(file)
}

/// Resolves when the user asks the server to stop: Ctrl+C everywhere,
/// SIGTERM on Unix, and console close on Windows. SIGHUP is deliberately
/// left alone so `nohup omp-deck serve &` keeps surviving a logout, and on
/// Unix a signal the parent already set to `SIG_IGN` (a background job in a
/// non-job-control shell ignores SIGINT) stays ignored instead of being
/// replaced by a handler. A handler that cannot be installed never
/// resolves, so a setup failure cannot stop the server.
async fn stop_signal() {
    async fn or_pending<T, E>(installed: Result<T, E>) -> T {
        match installed {
            Ok(value) => value,
            Err(_) => std::future::pending().await,
        }
    }
    // Read before any handler below is installed.
    #[cfg(unix)]
    let (watch_int, watch_term) = (
        !ignored_at_startup(libc::SIGINT),
        !ignored_at_startup(libc::SIGTERM),
    );
    #[cfg(not(unix))]
    let watch_int = true;
    let ctrl_c = async {
        if !watch_int {
            std::future::pending::<()>().await;
        }
        or_pending(tokio::signal::ctrl_c().await).await;
    };
    #[cfg(unix)]
    let platform = async {
        use tokio::signal::unix::{SignalKind, signal};
        if !watch_term {
            std::future::pending::<()>().await;
        }
        let mut term = or_pending(signal(SignalKind::terminate())).await;
        term.recv().await;
    };
    #[cfg(windows)]
    let platform = async {
        let mut close = or_pending(tokio::signal::windows::ctrl_close()).await;
        close.recv().await;
    };
    #[cfg(not(any(unix, windows)))]
    let platform = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = platform => {}
    }
}

/// Whether `signal` was set to `SIG_IGN` by whoever started this process.
#[cfg(unix)]
fn ignored_at_startup(signal: libc::c_int) -> bool {
    let mut current = std::mem::MaybeUninit::<libc::sigaction>::uninit();
    // SAFETY: a null new action makes sigaction a pure query that only
    // writes the current disposition into `current`.
    let rc = unsafe { libc::sigaction(signal, std::ptr::null(), current.as_mut_ptr()) };
    // SAFETY: sigaction returned 0, so it initialised `current`.
    rc == 0 && unsafe { current.assume_init() }.sa_sigaction == libc::SIG_IGN
}

const REPO_SCAN_TTL: std::time::Duration = std::time::Duration::from_secs(30);
const REMOTE_TTL: std::time::Duration = std::time::Duration::from_secs(600);
const REMOTE_FAIL_TTL: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Parser)]
#[command(
    version,
    about = "Web dashboard for local omp Direct and collab sessions"
)]
struct Cli {
    /// Path to the omp executable (default: look it up on PATH)
    #[arg(long, global = true, env = "OMP_DECK_OMP")]
    omp: Option<PathBuf>,
    /// Config file with [repos] roots, [models] list and [relay] bind (default: <config dir>/omp-deck/config.toml)
    #[arg(long, global = true, env = "OMP_DECK_CONFIG")]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve the dashboard over HTTP (no authentication: the tailnet is the boundary)
    Serve {
        /// Address to listen on, ADDR:PORT (default: this machine's Tailscale IPv4, any free port)
        #[arg(long)]
        bind: Option<String>,
        /// Discord webhook URL; posts a message once a session gets a title
        #[arg(long, env = "OMP_DECK_DISCORD_WEBHOOK")]
        discord_webhook: Option<String>,
    },
    /// Print the live collab sessions on the terminal
    List {
        /// Print the parsed model as JSON
        #[arg(long)]
        json: bool,
    },
    /// Internal: own the pty of one omp session (spawned by `serve`)
    #[command(hide = true)]
    PtyHost {
        /// The omp executable followed by its arguments
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 1..)]
        argv: Vec<String>,
    },
    /// Take over a headless session from this terminal: stop it, then run
    /// `omp --resume` in the foreground
    Resume {
        /// Instance id, session id or a unique prefix of either (default: pick from a list)
        id: Option<String>,
    },
    /// Check for and install a newer omp-deck release
    SelfUpdate {
        /// Install without prompting
        #[arg(short = 'y', long)]
        yes: bool,
        /// Only check for an update; do not install
        #[arg(long)]
        check: bool,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    // The pty host must not start a runtime, the update check or anything
    // else the server does: it is a tiny process that outlives the server.
    if let Command::PtyHost { argv } = cli.command {
        return omp_deck::omp::run_pty_host(argv);
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(run(cli))
}

async fn run(cli: Cli) -> ExitCode {
    // Skip the background check for `self-update` itself: it already does
    // its own explicit check, and the two would race the same GitHub call.
    // Also skipped for `resume`: a banner would mix into the foreground TUI.
    let auto_update = if matches!(
        cli.command,
        Command::SelfUpdate { .. } | Command::Resume { .. }
    ) {
        None
    } else {
        update::maybe_spawn_auto_update_check()
    };
    let omp_path = cli.omp.clone();
    let omp = Arc::new(RealOmp::new(cli.omp));
    let result = match cli.command {
        Command::Serve {
            bind,
            discord_webhook,
        } => serve(omp, omp_path, bind, discord_webhook, cli.config).await,
        Command::List { json } => list(&omp, json).await,
        Command::Resume { id } => {
            return match omp_deck::takeover::run(&omp, id.as_deref()).await {
                Ok(code) => ExitCode::from(u8::try_from(code).unwrap_or(1)),
                Err(msg) => {
                    eprintln!("omp-deck: {msg}");
                    ExitCode::FAILURE
                }
            };
        }
        Command::SelfUpdate { yes, check } => update::run_self_update(yes, check).await,
        Command::PtyHost { .. } => unreachable!("handled before the runtime starts"),
    };
    if let Some(handle) = auto_update {
        update::finalize_auto_update_check(handle).await;
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("omp-deck: {msg}");
            ExitCode::FAILURE
        }
    }
}

async fn list(omp: &RealOmp, json: bool) -> Result<(), String> {
    let hosts = omp.list().await.map_err(|e| e.to_string())?;
    if json {
        let out = serde_json::to_string_pretty(&hosts).map_err(|e| e.to_string())?;
        println!("{out}");
    } else {
        print!("{}", view::render_table(&hosts, now_ms()));
    }
    Ok(())
}

async fn start_relay(address: SocketAddr) -> Result<tokio::task::JoinHandle<()>, String> {
    let hosts = LocalRegistry::default_dir().ok_or("cannot find the home directory")?;
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .map_err(|e| format!("cannot bind the relay to {address}: {e}"))?;
    let relay = Relay::new(Arc::new(LocalRegistry::new(hosts)))
        .map_err(|e| format!("cannot start the relay: {e}"))?;
    Ok(tokio::spawn(async move {
        if let Err(e) = relay.serve(listener).await {
            eprintln!("omp-deck: relay stopped: {e}");
        }
    }))
}

async fn serve(
    omp: Arc<RealOmp>,
    omp_path: Option<PathBuf>,
    bind: Option<String>,
    discord_webhook: Option<String>,
    config_path: Option<PathBuf>,
) -> Result<(), String> {
    // Captured before anything runs: a self-update replaces the on-disk
    // binary while this process keeps running, and on Linux that turns
    // `current_exe()` into a `(deleted)`-suffixed path once the original
    // inode is gone.
    let exe = std::env::current_exe().map_err(|e| format!("cannot resolve current exe: {e}"))?;
    let config = Config::load_or_default(config_path.as_deref()).map_err(|e| format!("{e:#}"))?;
    let launcher = Arc::new(Launcher {
        repos: repos::Cache::new(config.repos.roots, REPO_SCAN_TTL),
        remote: omp_deck::remote::Remote::new(
            Arc::new(omp_deck::remote::RealGitHub),
            REMOTE_TTL,
            REMOTE_FAIL_TTL,
        ),
        models: config.models.list,
        catalog: Default::default(),
        sessions_root: omp_deck::sessions::default_root(),
        home: dirs::home_dir(),
    });
    let tailscale = if bind.is_none() {
        tailscale_ip_output().await
    } else {
        None
    };
    let chosen = choose_bind(bind.as_deref(), tailscale.as_deref())?;
    if let Some(warning) = &chosen.warning {
        eprintln!("omp-deck: {warning}");
    }
    let listener = tokio::net::TcpListener::bind(chosen.addr)
        .await
        .map_err(|e| format!("cannot bind {}: {e}", chosen.addr))?;
    let local = listener.local_addr().map_err(|e| e.to_string())?;
    let relay = match config.relay.bind {
        Some(address) => Some(start_relay(address).await?),
        None => None,
    };
    println!("http://{local}/");
    let registration = match register_listener(local) {
        Ok(file) => Some(file),
        Err(err) => {
            eprintln!("omp-deck: cannot register local listener: {err}");
            None
        }
    };
    if let Some(webhook) = &discord_webhook {
        tokio::spawn(notify::run(omp.clone(), webhook.clone()));
    }
    let (restart_tx, mut restart_rx) = tokio::sync::watch::channel(false);
    let router =
        server::router_with_updater(omp, launcher, Arc::new(RealUpdater::new()), restart_tx);
    // `/api/self-update` (server.rs) flips `restart_tx` once it has replaced
    // the on-disk binary; only then does the graceful shutdown below let
    // `axum::serve` return, which drops the `TcpListener` and frees the
    // port. Only after that does the successor get spawned -- spawning it
    // any earlier would race it for the port (see `update::spawn_successor`).
    let server = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = restart_rx.wait_for(|v| *v).await;
        })
        .into_future();
    tokio::select! {
        result = server => result.map_err(|e| e.to_string())?,
        () = stop_signal() => {
            // An ordinary stop (Ctrl+C, SIGTERM, closing the console) used
            // to kill the process without running destructors, leaving the
            // listener file behind. Dropping `server` here cancels it without
            // waiting on open streams; return a clean exit (a service
            // manager treats SIGTERM followed by status 0 as a normal stop)
            // and spawn no successor.
            drop(registration);
            return Ok(());
        }
    }
    drop(registration);
    if let Some(relay) = relay {
        // Frees the port for the successor; the sockets go with this process.
        relay.abort();
        let _ = relay.await;
    }
    update::spawn_successor(
        &exe,
        local,
        omp_path.as_deref(),
        config_path.as_deref(),
        discord_webhook.as_deref(),
    )
    .map_err(|e| format!("failed to spawn successor after self-update: {e}"))
}
