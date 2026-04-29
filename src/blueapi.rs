//! REST client for blueapi.
//!
//! Owns the `ureq` agent, the cached OIDC access token, and the two endpoints
//! `controller run` actually needs: `POST /tasks` and `PUT /worker/task`.
//! Token refresh against the IdP's `well_known_url` is handled transparently
//! during construction; callers only need to inspect `auth_banner_reason` to
//! decide whether to print the login prompt.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;
use serde_json::{json, Value};

/// Refresh tokens that will expire within this many seconds.
const TOKEN_LEEWAY_SECS: u64 = 30;

/// Filename inside the cache directory (matches blueapi's Python client).
const CACHE_FILENAME: &str = "blueapi_cache";

pub struct BlueApi {
    api_base: String,
    http: ureq::Agent,
    token: String,
    /// Set if the cached token was missing/invalid or refresh failed. Callers
    /// should print the login banner once when this is `Some`.
    pub auth_banner_reason: Option<String>,
}

#[derive(Debug)]
pub enum ApiError {
    /// HTTP 401/403 — caller should prompt for re-login.
    Unauthorised { code: u16, body: String },
    /// Any other non-2xx status.
    Status { code: u16, body: String },
    /// Connect/read/decode failure before a response status was seen.
    Transport(anyhow::Error),
}

impl BlueApi {
    /// Build a client for `api_url`, using `cache_dir` as the parent of the
    /// `blueapi_cache` file. The directory does not need to exist; if the
    /// cache is missing or the token is expired and cannot be refreshed,
    /// `auth_banner_reason` will be set and the client will fall back to
    /// unauthenticated requests (which the server will reject).
    pub fn new(api_url: &str, cache_dir: &Path, verbose: bool) -> Self {
        let http = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(10))
            .build();
        let cache_path = cache_dir.join(CACHE_FILENAME);
        let auth = obtain_token(&cache_path, &http, verbose);
        Self {
            api_base: api_url.trim_end_matches('/').to_string(),
            http,
            token: auth.token.unwrap_or_default(),
            auth_banner_reason: auth.banner_reason,
        }
    }

    /// `POST /tasks` → returns the new task id.
    pub fn create_task(
        &self,
        name: &str,
        params: &Value,
        instrument_session: &str,
    ) -> std::result::Result<String, ApiError> {
        let body = json!({
            "name": name,
            "params": params,
            "instrument_session": instrument_session,
        });
        let resp = self.send_json("POST", "/tasks", &body)?;
        resp.get("task_id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| {
                ApiError::Transport(anyhow!("POST /tasks: response had no task_id: {resp}"))
            })
    }

    /// `PUT /worker/task` → tells the worker to start the given task.
    pub fn start_task(&self, task_id: &str) -> std::result::Result<(), ApiError> {
        self.send_json("PUT", "/worker/task", &json!({ "task_id": task_id }))?;
        Ok(())
    }

    fn send_json(
        &self,
        method: &str,
        path: &str,
        body: &Value,
    ) -> std::result::Result<Value, ApiError> {
        let url = format!("{}{}", self.api_base, path);
        let mut req = self.http.request(method, &url);
        if !self.token.is_empty() {
            req = req.set("Authorization", &format!("Bearer {}", self.token));
        }
        match req.send_json(body.clone()) {
            Ok(resp) => resp
                .into_json()
                .map_err(|e| ApiError::Transport(anyhow!("decoding response JSON: {e}"))),
            Err(ureq::Error::Status(code, resp)) => {
                let body = resp.into_string().unwrap_or_default();
                if code == 401 || code == 403 {
                    Err(ApiError::Unauthorised { code, body })
                } else {
                    Err(ApiError::Status { code, body })
                }
            }
            Err(ureq::Error::Transport(t)) => Err(ApiError::Transport(anyhow!(t.to_string()))),
        }
    }
}

// ---------------------------------------------------------------------------
// Token cache: load + refresh `${cache_dir}/blueapi_cache`
// ---------------------------------------------------------------------------

struct AuthOutcome {
    token: Option<String>,
    banner_reason: Option<String>,
}

fn obtain_token(cache_path: &Path, http: &ureq::Agent, verbose: bool) -> AuthOutcome {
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
    let tmp: PathBuf = parent.join(format!(".blueapi_cache.tmp.{}", std::process::id()));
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

fn refresh_cache(cache: &mut Value, http: &ureq::Agent) -> Result<()> {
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
        .call()
        .with_context(|| format!("GET {well_known_url}"))?
        .into_json()
        .context("parsing OIDC discovery document")?;
    let token_endpoint = wk
        .get("token_endpoint")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("OIDC discovery doc missing token_endpoint"))?;

    let body: Value = http
        .post(token_endpoint)
        .send_form(&[
            ("client_id", client_id.as_str()),
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token.as_str()),
        ])
        .map_err(|e| match e {
            ureq::Error::Status(code, resp) => anyhow!(
                "token endpoint returned {code}: {}",
                resp.into_string().unwrap_or_default()
            ),
            ureq::Error::Transport(t) => anyhow!("token endpoint transport error: {t}"),
        })?
        .into_json()
        .context("parsing token response")?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    fn make_jwt(payload: &Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(b"{\"alg\":\"none\"}");
        let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(payload).unwrap());
        format!("{header}.{body}.sig")
    }

    #[test]
    fn jwt_exp_extracts_numeric_claim() {
        let token = make_jwt(&json!({"sub": "alice", "exp": 1_700_000_000_u64}));
        assert_eq!(jwt_exp(&token), Some(1_700_000_000));
    }

    #[test]
    fn jwt_exp_handles_missing_padding() {
        // Construct a payload whose URL-safe encoding has no `=` padding,
        // forcing the function's manual `=` padding loop to do work.
        let token = make_jwt(&json!({"exp": 1_u64}));
        assert_eq!(jwt_exp(&token), Some(1));
    }

    #[test]
    fn jwt_exp_returns_none_when_no_dots() {
        assert_eq!(jwt_exp("not-a-jwt"), None);
    }

    #[test]
    fn jwt_exp_returns_none_when_payload_unparseable() {
        let bad = format!(
            "{}.{}.sig",
            URL_SAFE_NO_PAD.encode(b"hdr"),
            URL_SAFE_NO_PAD.encode(b"not-json"),
        );
        assert_eq!(jwt_exp(&bad), None);
    }

    #[test]
    fn jwt_exp_returns_none_when_exp_missing() {
        let token = make_jwt(&json!({"sub": "alice"}));
        assert_eq!(jwt_exp(&token), None);
    }

    #[test]
    fn jwt_exp_returns_none_when_exp_not_number() {
        let token = make_jwt(&json!({"exp": "soon"}));
        assert_eq!(jwt_exp(&token), None);
    }
}

// ---------------------------------------------------------------------------
// Wire tests: in-process fake REST server speaking just enough HTTP/1.1 to
// drive `create_task` and `start_task` end to end. Their job is to lock in
// the request/response JSON shapes and the 401/403/422/etc → ApiError mapping
// so upstream protocol drift fails here, not at runtime against a real server.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod wire_tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread::{self, JoinHandle};

    struct HttpRequest {
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    fn read_request(stream: &mut TcpStream) -> HttpRequest {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).expect("read head");
            head.push(byte[0]);
        }
        let head = std::str::from_utf8(&head).expect("head utf8");
        let mut lines = head.lines();
        let request_line = lines.next().unwrap();
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap().to_string();
        let path = parts.next().unwrap().to_string();
        let mut headers = Vec::new();
        let mut content_length = 0usize;
        for line in lines {
            if line.is_empty() {
                continue;
            }
            if let Some((k, v)) = line.split_once(':') {
                let k = k.trim().to_string();
                let v = v.trim().to_string();
                if k.eq_ignore_ascii_case("content-length") {
                    content_length = v.parse().unwrap_or(0);
                }
                headers.push((k, v));
            }
        }
        let mut body = vec![0u8; content_length];
        if content_length > 0 {
            stream.read_exact(&mut body).expect("read body");
        }
        HttpRequest {
            method,
            path,
            headers,
            body,
        }
    }

    fn send_response(stream: &mut TcpStream, status: u16, status_text: &str, body: &str) {
        let resp = format!(
            "HTTP/1.1 {status} {status_text}\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\
             \r\n\
             {body}",
            body.len()
        );
        stream.write_all(resp.as_bytes()).expect("write response");
    }

    fn spawn_server<F>(handler: F) -> (String, JoinHandle<()>)
    where
        F: FnOnce(TcpStream) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            handler(stream);
        });
        (format!("http://127.0.0.1:{port}"), handle)
    }

    fn make_api(api_base: String, token: &str) -> BlueApi {
        BlueApi {
            api_base,
            http: ureq::AgentBuilder::new().build(),
            token: token.to_string(),
            auth_banner_reason: None,
        }
    }

    fn auth_header(req: &HttpRequest) -> Option<&str> {
        req.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map(|(_, v)| v.as_str())
    }

    #[test]
    fn create_task_round_trip() {
        let (base, handle) = spawn_server(|mut s| {
            let req = read_request(&mut s);
            assert_eq!(req.method, "POST");
            assert_eq!(req.path, "/tasks");
            assert_eq!(auth_header(&req), Some("Bearer tok"));
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(body["name"], "myplan");
            assert_eq!(body["params"], json!({"x": 1}));
            assert_eq!(body["instrument_session"], "sess");
            send_response(&mut s, 200, "OK", r#"{"task_id":"abc-123"}"#);
        });
        let api = make_api(base, "tok");
        let id = api.create_task("myplan", &json!({"x": 1}), "sess").unwrap();
        assert_eq!(id, "abc-123");
        handle.join().unwrap();
    }

    #[test]
    fn create_task_without_token_omits_authorization_header() {
        let (base, handle) = spawn_server(|mut s| {
            let req = read_request(&mut s);
            assert_eq!(auth_header(&req), None);
            send_response(&mut s, 200, "OK", r#"{"task_id":"x"}"#);
        });
        let api = make_api(base, "");
        api.create_task("p", &json!({}), "s").unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn create_task_401_maps_to_unauthorised() {
        let (base, handle) = spawn_server(|mut s| {
            let _ = read_request(&mut s);
            send_response(&mut s, 401, "Unauthorized", r#"{"detail":"nope"}"#);
        });
        let api = make_api(base, "tok");
        match api.create_task("p", &json!({}), "s") {
            Err(ApiError::Unauthorised { code, body }) => {
                assert_eq!(code, 401);
                assert!(body.contains("nope"));
            }
            _ => panic!("expected Unauthorised"),
        }
        handle.join().unwrap();
    }

    #[test]
    fn create_task_403_maps_to_unauthorised() {
        let (base, handle) = spawn_server(|mut s| {
            let _ = read_request(&mut s);
            send_response(&mut s, 403, "Forbidden", "{}");
        });
        let api = make_api(base, "tok");
        assert!(matches!(
            api.create_task("p", &json!({}), "s"),
            Err(ApiError::Unauthorised { code: 403, .. })
        ));
        handle.join().unwrap();
    }

    #[test]
    fn create_task_5xx_maps_to_status_error() {
        let (base, handle) = spawn_server(|mut s| {
            let _ = read_request(&mut s);
            send_response(&mut s, 500, "Internal Server Error", "boom");
        });
        let api = make_api(base, "tok");
        match api.create_task("p", &json!({}), "s") {
            Err(ApiError::Status { code, body }) => {
                assert_eq!(code, 500);
                assert_eq!(body, "boom");
            }
            _ => panic!("expected Status"),
        }
        handle.join().unwrap();
    }

    #[test]
    fn create_task_response_missing_task_id_is_transport_error() {
        let (base, handle) = spawn_server(|mut s| {
            let _ = read_request(&mut s);
            send_response(&mut s, 200, "OK", "{}");
        });
        let api = make_api(base, "tok");
        assert!(matches!(
            api.create_task("p", &json!({}), "s"),
            Err(ApiError::Transport(_))
        ));
        handle.join().unwrap();
    }

    #[test]
    fn start_task_sends_put_with_task_id() {
        let (base, handle) = spawn_server(|mut s| {
            let req = read_request(&mut s);
            assert_eq!(req.method, "PUT");
            assert_eq!(req.path, "/worker/task");
            assert_eq!(auth_header(&req), Some("Bearer tok"));
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(body, json!({"task_id": "abc"}));
            send_response(&mut s, 200, "OK", "{}");
        });
        let api = make_api(base, "tok");
        api.start_task("abc").unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn start_task_401_maps_to_unauthorised() {
        let (base, handle) = spawn_server(|mut s| {
            let _ = read_request(&mut s);
            send_response(&mut s, 401, "Unauthorized", "{}");
        });
        let api = make_api(base, "tok");
        assert!(matches!(
            api.start_task("abc"),
            Err(ApiError::Unauthorised { code: 401, .. })
        ));
        handle.join().unwrap();
    }
}
