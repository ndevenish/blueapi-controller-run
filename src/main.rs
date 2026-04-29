//! Drop-in replacement for the `blueapi` CLI that handles only the hot path
//! `blueapi -c <CONFIG> controller run [opts] <PLAN> [<PARAMS>]`.
//!
//! Anything else — `serve`, `login`, `controller state`, even just
//! `--version` — is forwarded to the next `blueapi` on PATH (the upstream
//! Python CLI) by `exec`-ing it with our argv unchanged. The hot path
//! handled here uses two REST calls (POST /tasks, PUT /worker/task) plus
//! an optional STOMP subscription on `/topic/public.worker.event`, reusing
//! the same YAML config and OIDC token cache as upstream.

mod blueapi;
mod config;
mod stomp;

use std::ffi::OsString;
use std::fs;
use std::io::IsTerminal;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use clap::{ArgAction, Parser, Subcommand};
use serde_json::Value;

use crate::blueapi::{ApiError, BlueApi};
use crate::config::{AppConfig, LoggingConfig};
use crate::stomp::{Outcome, StompClient};

// ---------------------------------------------------------------------------
// CLI
//
// Single-variant `controller` and `run` enums on purpose: clap rejects any
// other top-level subcommand or controller subsubcommand, which is exactly
// the trigger we want for passthrough. The flag shape mirrors upstream
// blueapi (`blueapi/cli/cli.py`); anything not modelled here punts.
// ---------------------------------------------------------------------------

#[derive(Parser)]
#[command(name = "blueapi", bin_name = "blueapi")]
struct Cli {
    /// Path to blueapi YAML config (same schema as upstream `-c`)
    #[arg(short = 'c', long = "config", required = true)]
    config: PathBuf,

    /// Verbose stderr logging
    #[arg(short = 'v', long = "verbose", action = ArgAction::SetTrue)]
    verbose: bool,

    #[command(subcommand)]
    cmd: TopCmd,
}

#[derive(Subcommand)]
enum TopCmd {
    /// Client utility for controlling and introspecting the worker
    Controller {
        #[command(subcommand)]
        cmd: ControllerCmd,
    },
}

#[derive(Subcommand)]
enum ControllerCmd {
    /// Run a plan with parameters
    Run(RunArgs),
}

#[derive(clap::Args)]
struct RunArgs {
    /// Instrument session associated with running the plan
    #[arg(short = 'i', long = "instrument-session", required = true)]
    instrument_session: String,

    /// Submit plan and exit immediately (skips STOMP wait)
    #[arg(long = "background", visible_alias = "bg", action = ArgAction::SetTrue)]
    background: bool,

    /// Wait for completion via STOMP (default; here for symmetry with blueapi CLI)
    #[arg(
        long = "foreground",
        visible_alias = "fg",
        action = ArgAction::SetTrue,
        conflicts_with = "background"
    )]
    foreground: bool,

    /// Timeout for the plan in seconds (foreground only). None hangs forever.
    #[arg(short = 't', long = "timeout")]
    timeout: Option<f64>,

    /// Plan name to run
    name: String,

    /// JSON object of plan parameters (default: `{}`)
    #[arg(default_value = "{}")]
    parameters: String,
}

// ---------------------------------------------------------------------------
// Passthrough: when args don't match `controller run`, exec the next
// `blueapi` on PATH (the upstream Python CLI) with our argv unchanged.
// ---------------------------------------------------------------------------

fn passthrough(argv: &[OsString]) -> Result<()> {
    let me = std::env::current_exe()
        .ok()
        .and_then(|p| p.canonicalize().ok());

    let path = std::env::var_os("PATH").ok_or_else(|| anyhow!("PATH is not set"))?;
    for dir in std::env::split_paths(&path) {
        let candidate = dir.join("blueapi");
        if !candidate.is_file() {
            continue;
        }
        if let (Some(me), Ok(canon)) = (me.as_ref(), candidate.canonicalize()) {
            if &canon == me {
                continue;
            }
        }
        let arg0 = argv
            .first()
            .cloned()
            .unwrap_or_else(|| OsString::from("blueapi"));
        let err = std::process::Command::new(&candidate)
            .arg0(&arg0)
            .args(argv.iter().skip(1))
            .exec();
        return Err(anyhow::Error::new(err)
            .context(format!("exec {} for passthrough", candidate.display())));
    }
    bail!(
        "no other `blueapi` found on PATH to pass through to (this binary only handles \
         `blueapi -c <CONFIG> controller run ...`)"
    )
}

// ---------------------------------------------------------------------------
// Auth: cache directory + login banner
// ---------------------------------------------------------------------------

fn cache_dir() -> PathBuf {
    std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let home = std::env::var_os("HOME").unwrap_or_default();
            PathBuf::from(home).join(".cache")
        })
}

fn print_login_banner(config_path: &Path, reason: &str) {
    let tty = std::io::stderr().is_terminal();
    let (yel, bold, reset) = if tty {
        ("\x1b[33m", "\x1b[1m", "\x1b[0m")
    } else {
        ("", "", "")
    };
    let bar: String = "═".repeat(72);
    eprintln!();
    eprintln!("{yel}╔{bar}╗{reset}");
    eprintln!("{yel}║{reset}  {bold}AUTHENTICATION REQUIRED{reset}");
    eprintln!("{yel}║{reset}");
    eprintln!("{yel}║{reset}  {reason}");
    eprintln!("{yel}║{reset}");
    eprintln!("{yel}║{reset}  Refresh your token by running:");
    eprintln!(
        "{yel}║{reset}      {bold}blueapi -c {} login{reset}",
        config_path.display()
    );
    eprintln!("{yel}╚{bar}╝{reset}");
    eprintln!();
}

// ---------------------------------------------------------------------------
// Logging setup (extracted from config; graylog is parsed but not forwarded —
// adding GELF would re-introduce the slow startup we're trying to avoid)
// ---------------------------------------------------------------------------

fn note_logging(cfg: &LoggingConfig, verbose: bool) {
    if !verbose {
        return;
    }
    if let Some(level) = &cfg.level {
        eprintln!("[log] level = {level}");
    }
    if let Some(g) = &cfg.graylog {
        eprintln!(
            "[log] graylog.enabled = {}, url = {} (GELF forwarding not implemented)",
            g.enabled, g.url
        );
    }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

fn main() -> Result<()> {
    let argv: Vec<OsString> = std::env::args_os().collect();
    let (config, verbose, run) = match Cli::try_parse_from(&argv) {
        Ok(Cli {
            config,
            verbose,
            cmd: TopCmd::Controller {
                cmd: ControllerCmd::Run(run),
            },
        }) => (config, verbose, run),
        Err(_) => return passthrough(&argv),
    };

    let cfg_text = fs::read_to_string(&config)
        .with_context(|| format!("reading config {}", config.display()))?;
    let cfg = AppConfig::from_yaml(&cfg_text).context("parsing config YAML")?;

    note_logging(&cfg.logging, verbose);

    let foreground = !run.background;

    if verbose {
        eprintln!("[cfg] api.url     = {}", cfg.api.url);
        eprintln!("[cfg] stomp.enabled = {}", cfg.stomp.enabled);
        if let Some(u) = &cfg.stomp.url {
            eprintln!("[cfg] stomp.url   = {u}");
        }
        eprintln!(
            "[run] mode = {}",
            if foreground {
                "foreground"
            } else {
                "background"
            }
        );
    }

    if foreground && !cfg.stomp.enabled {
        bail!("Stomp configuration required to run plans in foreground is missing or disabled");
    }

    let params: Value =
        serde_json::from_str(&run.parameters).context("parameters must be valid JSON")?;
    if !params.is_object() {
        bail!("parameters must be a JSON object");
    }

    let api = BlueApi::new(&cfg.api.url, &cache_dir(), verbose);
    if let Some(reason) = &api.auth_banner_reason {
        print_login_banner(&config, reason);
    }
    let banner_shown = api.auth_banner_reason.is_some();

    // 1) POST /tasks  →  { "task_id": "<uuid>" }
    let task_id = match api.create_task(&run.name, &params, &run.instrument_session) {
        Ok(id) => id,
        Err(ApiError::Unauthorised { code, .. }) => {
            if !banner_shown {
                print_login_banner(
                    &config,
                    &format!("Server rejected your access token (HTTP {code})."),
                );
            }
            bail!("Unauthorised request");
        }
        Err(ApiError::Status { code, body }) => {
            bail!(handle_create_task_error(code, &body, &run.name));
        }
        Err(ApiError::Transport(e)) => return Err(e).context("POST /tasks"),
    };

    if verbose {
        eprintln!("[task] created {task_id}");
    }

    if !foreground {
        // 2) PUT /worker/task to start it, then exit
        start_task(&api, &task_id, &config, banner_shown)?;
        println!("{task_id}");
        return Ok(());
    }

    // foreground: subscribe BEFORE we tell the worker to start, otherwise we can
    // miss the completion event. Same ordering blueapi's client uses.
    let stomp_url = cfg
        .stomp
        .url
        .as_deref()
        .ok_or_else(|| anyhow!("stomp.url not configured but stomp.enabled = true"))?;
    let mut stomp = StompClient::connect(stomp_url, cfg.stomp.auth.as_ref())
        .context("connecting to STOMP broker")?;
    stomp.subscribe("0", "/topic/public.worker.event")?;

    start_task(&api, &task_id, &config, banner_shown)?;
    if verbose {
        eprintln!("[task] started {task_id}, waiting for completion");
    }

    let deadline = run
        .timeout
        .map(|t| Instant::now() + Duration::from_secs_f64(t));
    let outcome = stomp.wait_for_completion(&task_id, deadline)?;
    let _ = stomp.disconnect();

    match outcome {
        Outcome::Success { result, ty } => match (result, ty.as_str()) {
            (Value::Null, "NoneType") => println!("Plan succeeded"),
            (Value::Null, t) => println!("Plan returned unserializable result of type '{t}'"),
            (r, _) => println!("Plan succeeded: {r}"),
        },
        Outcome::Error { ty, message } => {
            println!("Plan failed: {ty}: {message}");
            std::process::exit(1);
        }
    }
    Ok(())
}

fn start_task(
    api: &BlueApi,
    task_id: &str,
    config_path: &Path,
    banner_already_shown: bool,
) -> Result<()> {
    match api.start_task(task_id) {
        Ok(()) => Ok(()),
        Err(ApiError::Unauthorised { code, body }) => {
            if !banner_already_shown {
                print_login_banner(
                    config_path,
                    &format!("Server rejected your access token (HTTP {code})."),
                );
            }
            bail!("PUT /worker/task failed ({code}): {body}");
        }
        Err(ApiError::Status { code, body }) => {
            bail!("PUT /worker/task failed ({code}): {body}")
        }
        Err(ApiError::Transport(e)) => Err(e).context("PUT /worker/task"),
    }
}

fn handle_create_task_error(code: u16, body: &str, plan: &str) -> String {
    match code {
        401 | 403 => "Unauthorised request".to_string(),
        404 => format!("Plan '{plan}' was not recognised"),
        422 => {
            // Try to surface the FastAPI validation detail
            if let Ok(v) = serde_json::from_str::<Value>(body) {
                if let Some(detail) = v.get("detail") {
                    return format!("Incorrect parameters supplied: {detail}");
                }
            }
            format!("Incorrect parameters supplied: {body}")
        }
        _ => format!("POST /tasks failed ({code}): {body}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_accepts_minimal_run_invocation() {
        let cli = Cli::try_parse_from([
            "blueapi",
            "-c",
            "cfg.yaml",
            "controller",
            "run",
            "-i",
            "sess",
            "myplan",
        ])
        .unwrap();
        assert_eq!(cli.config, PathBuf::from("cfg.yaml"));
        assert!(!cli.verbose);
        let TopCmd::Controller {
            cmd: ControllerCmd::Run(run),
        } = cli.cmd;
        assert_eq!(run.name, "myplan");
        assert_eq!(run.instrument_session, "sess");
        assert_eq!(run.parameters, "{}");
        assert!(!run.background);
        assert!(!run.foreground);
        assert!(run.timeout.is_none());
    }

    #[test]
    fn cli_parses_full_run_invocation() {
        let cli = Cli::try_parse_from([
            "blueapi",
            "-c",
            "cfg.yaml",
            "-v",
            "controller",
            "run",
            "-i",
            "sess",
            "--bg",
            "-t",
            "1.5",
            "myplan",
            "{\"x\": 1}",
        ])
        .unwrap();
        assert!(cli.verbose);
        let TopCmd::Controller {
            cmd: ControllerCmd::Run(run),
        } = cli.cmd;
        assert!(run.background);
        assert_eq!(run.timeout, Some(1.5));
        assert_eq!(run.parameters, "{\"x\": 1}");
    }

    #[test]
    fn cli_rejects_foreground_with_background() {
        let res = Cli::try_parse_from([
            "blueapi",
            "-c",
            "c",
            "controller",
            "run",
            "-i",
            "s",
            "--fg",
            "--bg",
            "p",
        ]);
        let err = match res {
            Ok(_) => panic!("expected clap to reject --fg with --bg"),
            Err(e) => e,
        };
        // clap surfaces the conflict — used by main() to fall through to passthrough.
        assert!(err.to_string().to_lowercase().contains("cannot be used"));
    }

    #[test]
    fn cli_rejects_unknown_subcommand() {
        // Passthrough trigger: anything not modelled here must not parse.
        assert!(Cli::try_parse_from(["blueapi", "-c", "c", "serve"]).is_err());
        assert!(Cli::try_parse_from(["blueapi", "--version"]).is_err());
        assert!(Cli::try_parse_from(["blueapi", "-c", "c", "controller", "state"]).is_err());
    }

    #[test]
    fn cli_requires_config_and_session() {
        assert!(Cli::try_parse_from(["blueapi", "controller", "run", "-i", "s", "p"]).is_err());
        assert!(Cli::try_parse_from(["blueapi", "-c", "c", "controller", "run", "p"]).is_err());
    }

    #[test]
    fn create_task_error_401_403() {
        assert_eq!(
            handle_create_task_error(401, "", "p"),
            "Unauthorised request"
        );
        assert_eq!(
            handle_create_task_error(403, "", "p"),
            "Unauthorised request"
        );
    }

    #[test]
    fn create_task_error_404_names_plan() {
        assert_eq!(
            handle_create_task_error(404, "", "ascan"),
            "Plan 'ascan' was not recognised"
        );
    }

    #[test]
    fn create_task_error_422_extracts_detail() {
        let body = r#"{"detail": [{"loc": ["body", "x"], "msg": "field required"}]}"#;
        let msg = handle_create_task_error(422, body, "p");
        assert!(msg.starts_with("Incorrect parameters supplied: "));
        assert!(msg.contains("field required"));
    }

    #[test]
    fn create_task_error_422_falls_back_to_raw_body() {
        let msg = handle_create_task_error(422, "not json", "p");
        assert_eq!(msg, "Incorrect parameters supplied: not json");
    }

    #[test]
    fn create_task_error_422_without_detail_field() {
        // Valid JSON but no `detail` key → use raw body.
        let msg = handle_create_task_error(422, r#"{"other": 1}"#, "p");
        assert_eq!(msg, r#"Incorrect parameters supplied: {"other": 1}"#);
    }

    #[test]
    fn create_task_error_other_status_includes_code_and_body() {
        let msg = handle_create_task_error(500, "boom", "p");
        assert_eq!(msg, "POST /tasks failed (500): boom");
    }
}
