//! Lightweight reimplementation of `blueapi controller run`.
//!
//! Reads the same YAML config that blueapi accepts (api/stomp/logging
//! sections), reuses the cached OIDC access token from
//! `${XDG_CACHE_HOME:-~/.cache}/blueapi_cache`, and drives the worker via two
//! REST calls (POST /tasks, PUT /worker/task) plus an optional STOMP
//! subscription on `/topic/public.worker.event` for foreground waits.

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, IsTerminal, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;
use clap::{ArgAction, Parser};
use serde::Deserialize;
use serde_json::{json, Value};

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Debug, Parser)]
#[command(
    name = "blueapi-controller-run",
    about = "Fast reimplementation of `blueapi controller run`",
    version
)]
struct Cli {
    /// Path to blueapi YAML config (same schema as `blueapi -c`)
    #[arg(short = 'c', long = "config", required = true)]
    config: PathBuf,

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

    /// Verbose stderr logging
    #[arg(short = 'v', long, action = ArgAction::SetTrue)]
    verbose: bool,

    /// Plan name to run
    name: String,

    /// JSON object of plan parameters (default: `{}`)
    #[arg(default_value = "{}")]
    parameters: String,
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct AppConfig {
    api: ApiConfig,
    stomp: StompConfig,
    logging: LoggingConfig,
}

#[derive(Debug, Deserialize)]
#[serde(default)]
struct ApiConfig {
    url: String,
}
impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            url: "http://localhost:8000".into(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct StompConfig {
    enabled: bool,
    url: Option<String>,
    auth: Option<BasicAuth>,
}

#[derive(Debug, Deserialize)]
struct BasicAuth {
    username: String,
    password: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct LoggingConfig {
    level: Option<String>,
    graylog: Option<GraylogConfig>,
}

#[derive(Debug, Deserialize)]
struct GraylogConfig {
    enabled: bool,
    url: String,
}

// ---------------------------------------------------------------------------
// Auth: load + refresh `${XDG_CACHE_HOME:-~/.cache}/blueapi_cache`
// ---------------------------------------------------------------------------

/// Refresh tokens that will expire within this many seconds.
const TOKEN_LEEWAY_SECS: u64 = 30;

fn cache_path() -> PathBuf {
    let cache_dir = std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let home = std::env::var_os("HOME").unwrap_or_default();
            PathBuf::from(home).join(".cache")
        });
    cache_dir.join("blueapi_cache")
}

fn load_cache(path: &Path) -> Result<Value> {
    let raw =
        fs::read(path).with_context(|| format!("reading token cache at {}", path.display()))?;
    let trimmed: &[u8] = raw
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map(|i| &raw[..=i])
        .unwrap_or(&[]);
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(trimmed)
        .context("base64-decoding token cache")?;
    serde_json::from_slice(&decoded).context("parsing token cache JSON")
}

fn save_cache(path: &Path, cache: &Value) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let json = serde_json::to_vec(cache).context("serialising cache")?;
    let encoded = base64::engine::general_purpose::STANDARD.encode(&json);
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = parent.join(format!(".blueapi_cache.tmp.{}", std::process::id()));
    {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)
            .with_context(|| format!("creating {}", tmp.display()))?;
        f.write_all(encoded.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)
        .with_context(|| format!("renaming {} -> {}", tmp.display(), path.display()))?;
    Ok(())
}

/// Pull `exp` (unix seconds) out of a JWT payload without verifying signature.
/// Returns None if the token is malformed.
fn jwt_exp(token: &str) -> Option<u64> {
    let payload = token.split('.').nth(1)?;
    let mut padded = payload.to_string();
    while padded.len() % 4 != 0 {
        padded.push('=');
    }
    let bytes = base64::engine::general_purpose::URL_SAFE
        .decode(padded.as_bytes())
        .ok()?;
    let v: Value = serde_json::from_slice(&bytes).ok()?;
    v.get("exp").and_then(Value::as_u64)
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

struct AuthOutcome {
    /// Access token to send in `Authorization: Bearer …`. None if no cache or
    /// cache had no token.
    token: Option<String>,
    /// If Some, the caller should print the login banner with this reason.
    banner_reason: Option<String>,
}

fn obtain_token(cache_path: &Path, http: &reqwest::blocking::Client, verbose: bool) -> AuthOutcome {
    let mut cache = match load_cache(cache_path) {
        Ok(c) => c,
        Err(e) => {
            if verbose {
                eprintln!("[auth] no cached token ({e:#}); proceeding unauthenticated");
            }
            return AuthOutcome {
                token: None,
                banner_reason: None,
            };
        }
    };

    let access = cache
        .get("access_token")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if access.is_empty() {
        return AuthOutcome {
            token: None,
            banner_reason: Some("Cached entry has no access token.".into()),
        };
    }

    let expired = match jwt_exp(&access) {
        Some(exp) => now_secs() + TOKEN_LEEWAY_SECS >= exp,
        None => true, // unparseable -> assume expired, force refresh
    };

    if !expired {
        return AuthOutcome {
            token: Some(access),
            banner_reason: None,
        };
    }

    if verbose {
        eprintln!("[auth] access token expired; attempting refresh");
    }

    match refresh_cache(&mut cache, http) {
        Ok(()) => {
            if let Err(e) = save_cache(cache_path, &cache) {
                eprintln!("[auth] warning: failed to persist refreshed cache: {e:#}");
            }
            let new = cache
                .get("access_token")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if verbose {
                eprintln!("[auth] token refreshed successfully");
            }
            AuthOutcome {
                token: Some(new),
                banner_reason: None,
            }
        }
        Err(e) => AuthOutcome {
            token: Some(access), // try the stale token anyway; server will 401
            banner_reason: Some(format!("Token refresh failed: {e}")),
        },
    }
}

fn refresh_cache(cache: &mut Value, http: &reqwest::blocking::Client) -> Result<()> {
    let oidc = cache
        .get("oidc_config")
        .ok_or_else(|| anyhow!("cache missing oidc_config block"))?;
    let well_known_url = oidc
        .get("well_known_url")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("cache missing oidc_config.well_known_url"))?
        .to_string();
    let client_id = oidc
        .get("client_id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("cache missing oidc_config.client_id"))?
        .to_string();
    let refresh_token = cache
        .get("refresh_token")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("cache missing refresh_token"))?
        .to_string();
    if refresh_token.is_empty() {
        bail!("cached refresh_token is empty");
    }

    let wk: Value = http
        .get(&well_known_url)
        .send()
        .with_context(|| format!("GET {well_known_url}"))?
        .error_for_status()
        .context("fetching OIDC discovery document")?
        .json()
        .context("parsing OIDC discovery document")?;
    let token_endpoint = wk
        .get("token_endpoint")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("OIDC discovery doc missing token_endpoint"))?;

    let resp = http
        .post(token_endpoint)
        .form(&[
            ("client_id", client_id.as_str()),
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token.as_str()),
        ])
        .send()
        .context("POST to token endpoint")?;
    let status = resp.status();
    if !status.is_success() {
        bail!(
            "token endpoint returned {status}: {}",
            resp.text().unwrap_or_default()
        );
    }
    let body: Value = resp.json().context("parsing token response")?;
    let access = body
        .get("access_token")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("refresh response missing access_token"))?
        .to_string();
    // Some IdPs rotate refresh tokens, others don't return one — keep the old.
    let new_refresh = body
        .get("refresh_token")
        .and_then(Value::as_str)
        .unwrap_or(&refresh_token)
        .to_string();
    let id_token = body
        .get("id_token")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    cache["access_token"] = json!(access);
    cache["refresh_token"] = json!(new_refresh);
    cache["id_token"] = json!(id_token);
    Ok(())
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
    let cli = Cli::parse();

    let cfg_text = fs::read_to_string(&cli.config)
        .with_context(|| format!("reading config {}", cli.config.display()))?;
    let cfg: AppConfig = serde_yaml::from_str(&cfg_text).context("parsing config YAML")?;

    note_logging(&cfg.logging, cli.verbose);

    let foreground = !cli.background;

    if cli.verbose {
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
        serde_json::from_str(&cli.parameters).context("parameters must be valid JSON")?;
    if !params.is_object() {
        bail!("parameters must be a JSON object");
    }

    let http = reqwest::blocking::Client::builder()
        .build()
        .context("building HTTP client")?;

    let cache_path_buf = cache_path();
    let auth = obtain_token(&cache_path_buf, &http, cli.verbose);
    let token = auth.token.unwrap_or_default();
    if let Some(reason) = &auth.banner_reason {
        print_login_banner(&cli.config, reason);
    }

    let api_base = cfg.api.url.trim_end_matches('/').to_string();
    let task_request = json!({
        "name": cli.name,
        "params": params,
        "instrument_session": cli.instrument_session,
    });

    // 1) POST /tasks  →  { "task_id": "<uuid>" }
    let mut req = http.post(format!("{api_base}/tasks")).json(&task_request);
    if !token.is_empty() {
        req = req.bearer_auth(&token);
    }
    let resp = req.send().context("POST /tasks")?;
    let status = resp.status();
    let body_text = resp.text().unwrap_or_default();
    if !status.is_success() {
        if (status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN)
            && auth.banner_reason.is_none()
        {
            print_login_banner(
                &cli.config,
                &format!(
                    "Server rejected your access token (HTTP {}).",
                    status.as_u16()
                ),
            );
        }
        bail!(handle_create_task_error(
            status.as_u16(),
            &body_text,
            &cli.name
        ));
    }
    let task_id = serde_json::from_str::<Value>(&body_text)
        .ok()
        .as_ref()
        .and_then(|v| v.get("task_id"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("POST /tasks: response had no task_id: {body_text}"))?
        .to_string();

    if cli.verbose {
        eprintln!("[task] created {task_id}");
    }

    let banner_already_shown = auth.banner_reason.is_some();
    if !foreground {
        // 2) PUT /worker/task to start it, then exit
        start_task(
            &http,
            &api_base,
            &token,
            &task_id,
            &cli.config,
            banner_already_shown,
        )?;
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

    start_task(
        &http,
        &api_base,
        &token,
        &task_id,
        &cli.config,
        banner_already_shown,
    )?;
    if cli.verbose {
        eprintln!("[task] started {task_id}, waiting for completion");
    }

    let deadline = cli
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
    http: &reqwest::blocking::Client,
    api_base: &str,
    token: &str,
    task_id: &str,
    config_path: &Path,
    banner_already_shown: bool,
) -> Result<()> {
    let mut req = http
        .put(format!("{api_base}/worker/task"))
        .json(&json!({ "task_id": task_id }));
    if !token.is_empty() {
        req = req.bearer_auth(token);
    }
    let resp = req.send().context("PUT /worker/task")?;
    let status = resp.status();
    if !status.is_success() {
        if (status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN)
            && !banner_already_shown
        {
            print_login_banner(
                config_path,
                &format!(
                    "Server rejected your access token (HTTP {}).",
                    status.as_u16()
                ),
            );
        }
        bail!(
            "PUT /worker/task failed ({}): {}",
            status,
            resp.text().unwrap_or_default()
        );
    }
    Ok(())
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

// ---------------------------------------------------------------------------
// Minimal STOMP 1.2 client (frames terminated by 0x00)
// ---------------------------------------------------------------------------

struct StompClient {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

#[derive(Debug)]
struct Frame {
    command: String,
    #[allow(dead_code)]
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

enum Outcome {
    Success { result: Value, ty: String },
    Error { ty: String, message: String },
}

impl StompClient {
    fn connect(url: &str, auth: Option<&BasicAuth>) -> Result<Self> {
        let (host, port) = parse_tcp_url(url)?;
        let stream = TcpStream::connect((host.as_str(), port))
            .with_context(|| format!("connecting to STOMP {host}:{port}"))?;
        let writer = stream.try_clone()?;
        let mut client = Self {
            reader: BufReader::new(stream),
            writer,
        };

        let mut headers = vec![
            ("accept-version".to_string(), "1.0,1.1,1.2".to_string()),
            ("host".to_string(), host.clone()),
            ("heart-beat".to_string(), "0,0".to_string()),
        ];
        if let Some(a) = auth {
            headers.push(("login".into(), a.username.clone()));
            headers.push(("passcode".into(), a.password.clone()));
        }
        client.send_frame("CONNECT", &headers, &[])?;
        let f = client.read_frame()?;
        if f.command != "CONNECTED" {
            bail!(
                "expected CONNECTED, got {} (headers={:?})",
                f.command,
                f.headers
            );
        }
        Ok(client)
    }

    fn subscribe(&mut self, id: &str, destination: &str) -> Result<()> {
        let headers = [
            ("id".to_string(), id.to_string()),
            ("destination".to_string(), destination.to_string()),
            ("ack".to_string(), "auto".to_string()),
        ];
        self.send_frame("SUBSCRIBE", &headers, &[])
    }

    fn disconnect(&mut self) -> Result<()> {
        self.send_frame("DISCONNECT", &[], &[])
    }

    fn send_frame(
        &mut self,
        command: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<()> {
        let mut buf = Vec::with_capacity(64 + body.len());
        buf.extend_from_slice(command.as_bytes());
        buf.push(b'\n');
        for (k, v) in headers {
            buf.extend_from_slice(k.as_bytes());
            buf.push(b':');
            buf.extend_from_slice(v.as_bytes());
            buf.push(b'\n');
        }
        buf.push(b'\n');
        buf.extend_from_slice(body);
        buf.push(0);
        self.writer.write_all(&buf)?;
        self.writer.flush()?;
        Ok(())
    }

    fn read_frame(&mut self) -> Result<Frame> {
        loop {
            let mut buf = Vec::new();
            // STOMP frames end with a NUL byte. Heart-beats are bare \n
            // characters; read_until(0x00) gobbles them as part of the next
            // frame's prefix and we strip them below.
            let n = self.reader.read_until(0u8, &mut buf)?;
            if n == 0 {
                bail!("STOMP connection closed");
            }
            if buf.last() == Some(&0) {
                buf.pop();
            }
            let start = buf
                .iter()
                .position(|&b| b != b'\n' && b != b'\r')
                .unwrap_or(buf.len());
            let frame = &buf[start..];
            if frame.is_empty() {
                continue; // pure heart-beat run
            }

            let header_end =
                find_header_end(frame).ok_or_else(|| anyhow!("malformed STOMP frame"))?;
            let header_section = std::str::from_utf8(&frame[..header_end])
                .context("STOMP headers were not valid UTF-8")?;
            let body = frame[header_end..].to_vec();

            let mut lines = header_section.lines();
            let command = lines.next().unwrap_or("").to_string();
            let mut headers = HashMap::new();
            for line in lines {
                if line.is_empty() {
                    continue;
                }
                if let Some((k, v)) = line.split_once(':') {
                    // STOMP says first occurrence wins
                    headers
                        .entry(k.to_string())
                        .or_insert_with(|| v.to_string());
                }
            }
            return Ok(Frame {
                command,
                headers,
                body,
            });
        }
    }

    fn wait_for_completion(&mut self, task_id: &str, deadline: Option<Instant>) -> Result<Outcome> {
        loop {
            if let Some(d) = deadline {
                let now = Instant::now();
                if now >= d {
                    bail!("timed out waiting for plan completion");
                }
                self.reader.get_ref().set_read_timeout(Some(d - now))?;
            }
            let frame = self.read_frame()?;
            if frame.command != "MESSAGE" {
                continue;
            }
            // Body is a JSON-serialised AnyEvent (WorkerEvent | ProgressEvent | DataEvent).
            let v: Value = match serde_json::from_slice(&frame.body) {
                Ok(v) => v,
                Err(_) => continue,
            };
            // We only care about WorkerEvents, which carry `task_status`.
            let ts = match v.get("task_status") {
                Some(ts) if !ts.is_null() => ts,
                _ => continue,
            };
            let event_task_id = ts
                .get("task_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if event_task_id != task_id {
                continue;
            }
            let complete = ts
                .get("task_complete")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !complete {
                continue;
            }
            return Ok(parse_outcome(ts));
        }
    }
}

fn parse_outcome(task_status: &Value) -> Outcome {
    let result = task_status.get("result");
    let outcome_tag = result
        .and_then(|r| r.get("outcome"))
        .and_then(Value::as_str)
        .unwrap_or("");
    match outcome_tag {
        "error" => {
            let r = result.unwrap();
            Outcome::Error {
                ty: r
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("Error")
                    .to_string(),
                message: r
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            }
        }
        _ => {
            // success or null result
            let r = result.unwrap_or(&Value::Null);
            Outcome::Success {
                result: r.get("result").cloned().unwrap_or(Value::Null),
                ty: r
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("NoneType")
                    .to_string(),
            }
        }
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some(i + 2);
        }
        if i + 3 < buf.len() && &buf[i..i + 4] == b"\r\n\r\n" {
            return Some(i + 4);
        }
        i += 1;
    }
    None
}

fn parse_tcp_url(url: &str) -> Result<(String, u16)> {
    let rest = url.strip_prefix("tcp://").unwrap_or(url);
    let rest = rest.trim_end_matches('/');
    let (host, port_s) = rest.rsplit_once(':').unwrap_or((rest, "61613"));
    let port: u16 = port_s
        .parse()
        .with_context(|| format!("invalid port in stomp url: {url}"))?;
    Ok((host.to_string(), port))
}
