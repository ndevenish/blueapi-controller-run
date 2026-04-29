//! Minimal STOMP 1.2 client (frames terminated by 0x00).
//!
//! Hand-rolled because the maintained Rust STOMP crates either depend on
//! tokio or pull in nom/futures trees that we don't want to drag into a
//! cold-start-sensitive binary. We only need CONNECT, SUBSCRIBE, MESSAGE
//! receive, and DISCONNECT — the surface here matches that.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Instant;

use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value;

use crate::config::BasicAuth;

pub struct StompClient {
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

pub enum Outcome {
    Success { result: Value, ty: String },
    Error { ty: String, message: String },
}

impl StompClient {
    pub fn connect(url: &str, auth: Option<&BasicAuth>) -> Result<Self> {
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

    pub fn subscribe(&mut self, id: &str, destination: &str) -> Result<()> {
        let headers = [
            ("id".to_string(), id.to_string()),
            ("destination".to_string(), destination.to_string()),
            ("ack".to_string(), "auto".to_string()),
        ];
        self.send_frame("SUBSCRIBE", &headers, &[])
    }

    pub fn disconnect(&mut self) -> Result<()> {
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

    pub fn wait_for_completion(
        &mut self,
        task_id: &str,
        deadline: Option<Instant>,
    ) -> Result<Outcome> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_tcp_url_with_scheme_and_port() {
        assert_eq!(
            parse_tcp_url("tcp://broker:61613").unwrap(),
            ("broker".to_string(), 61613)
        );
    }

    #[test]
    fn parse_tcp_url_without_scheme() {
        assert_eq!(
            parse_tcp_url("broker:61613").unwrap(),
            ("broker".to_string(), 61613)
        );
    }

    #[test]
    fn parse_tcp_url_defaults_port_when_omitted() {
        assert_eq!(
            parse_tcp_url("tcp://broker").unwrap(),
            ("broker".to_string(), 61613)
        );
    }

    #[test]
    fn parse_tcp_url_strips_trailing_slash() {
        assert_eq!(
            parse_tcp_url("tcp://broker:61613/").unwrap(),
            ("broker".to_string(), 61613)
        );
    }

    #[test]
    fn parse_tcp_url_rejects_bad_port() {
        let err = parse_tcp_url("tcp://broker:nope").unwrap_err();
        assert!(err.to_string().contains("invalid port"), "{err}");
    }

    #[test]
    fn find_header_end_lf() {
        assert_eq!(find_header_end(b"CMD\nh:v\n\nbody"), Some(9));
    }

    #[test]
    fn find_header_end_crlf() {
        assert_eq!(find_header_end(b"CMD\r\nh:v\r\n\r\nbody"), Some(12));
    }

    #[test]
    fn find_header_end_returns_none_when_absent() {
        assert_eq!(find_header_end(b"no terminator"), None);
    }

    #[test]
    fn parse_outcome_error_carries_type_and_message() {
        let ts = json!({
            "result": {"outcome": "error", "type": "ValueError", "message": "bad arg"}
        });
        match parse_outcome(&ts) {
            Outcome::Error { ty, message } => {
                assert_eq!(ty, "ValueError");
                assert_eq!(message, "bad arg");
            }
            Outcome::Success { .. } => panic!("expected Error"),
        }
    }

    #[test]
    fn parse_outcome_success_with_result() {
        let ts = json!({
            "result": {"outcome": "success", "type": "int", "result": 42}
        });
        match parse_outcome(&ts) {
            Outcome::Success { result, ty } => {
                assert_eq!(result, json!(42));
                assert_eq!(ty, "int");
            }
            Outcome::Error { .. } => panic!("expected Success"),
        }
    }

    #[test]
    fn parse_outcome_success_when_result_block_absent() {
        // task_status with no `result` field at all → treat as a None-returning success.
        let ts = json!({"task_complete": true});
        match parse_outcome(&ts) {
            Outcome::Success { result, ty } => {
                assert_eq!(result, Value::Null);
                assert_eq!(ty, "NoneType");
            }
            Outcome::Error { .. } => panic!("expected Success"),
        }
    }

    #[test]
    fn parse_outcome_unknown_outcome_tag_is_success() {
        // Anything that isn't "error" falls through to the success arm.
        let ts = json!({"result": {"outcome": "weird", "type": "str", "result": "x"}});
        match parse_outcome(&ts) {
            Outcome::Success { result, ty } => {
                assert_eq!(result, json!("x"));
                assert_eq!(ty, "str");
            }
            Outcome::Error { .. } => panic!("expected Success"),
        }
    }
}

// ---------------------------------------------------------------------------
// Wire tests: in-process fake broker speaking just enough STOMP 1.2 to drive
// the client through CONNECT → SUBSCRIBE → MESSAGE. Their job is to lock in
// the WorkerEvent / task_status JSON shape so upstream protocol drift is
// caught here instead of by a hung foreground wait at runtime.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod wire_tests {
    use super::*;
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread::{self, JoinHandle};
    use std::time::{Duration, Instant};

    fn read_server_frame(stream: &mut TcpStream) -> Vec<u8> {
        let mut out = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            let n = stream.read(&mut byte).expect("server read");
            if n == 0 || byte[0] == 0 {
                return out;
            }
            out.push(byte[0]);
        }
    }

    fn message_frame(body: &str) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(
            b"MESSAGE\n\
              destination:/topic/public.worker.event\n\
              message-id:1\n\
              subscription:0\n\
              content-type:application/json\n\
              \n",
        );
        out.extend_from_slice(body.as_bytes());
        out.push(0);
        out
    }

    fn spawn_broker<F>(handler: F) -> (String, JoinHandle<()>)
    where
        F: FnOnce(TcpStream) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            handler(stream);
        });
        (format!("tcp://127.0.0.1:{port}"), handle)
    }

    /// Localhost — anything taking longer than this is a bug, not a slow test.
    fn deadline() -> Option<Instant> {
        Some(Instant::now() + Duration::from_secs(5))
    }

    fn drive_handshake(s: &mut TcpStream) {
        let f = read_server_frame(s);
        assert!(
            f.starts_with(b"CONNECT\n"),
            "expected CONNECT, got {:?}",
            String::from_utf8_lossy(&f)
        );
        s.write_all(b"CONNECTED\nversion:1.2\n\n\0").unwrap();
        let f = read_server_frame(s);
        assert!(
            f.starts_with(b"SUBSCRIBE\n"),
            "expected SUBSCRIBE, got {:?}",
            String::from_utf8_lossy(&f)
        );
    }

    #[test]
    fn completion_event_returns_success_outcome() {
        let body = json!({
            "task_status": {
                "task_id": "abc",
                "task_complete": true,
                "result": {"outcome": "success", "type": "int", "result": 42}
            }
        })
        .to_string();
        let (url, handle) = spawn_broker(move |mut s| {
            drive_handshake(&mut s);
            s.write_all(&message_frame(&body)).unwrap();
        });
        let mut client = StompClient::connect(&url, None).unwrap();
        client.subscribe("0", "/topic/public.worker.event").unwrap();
        match client.wait_for_completion("abc", deadline()).unwrap() {
            Outcome::Success { result, ty } => {
                assert_eq!(result, json!(42));
                assert_eq!(ty, "int");
            }
            Outcome::Error { .. } => panic!("expected Success"),
        }
        handle.join().unwrap();
    }

    #[test]
    fn completion_event_returns_error_outcome() {
        let body = json!({
            "task_status": {
                "task_id": "abc",
                "task_complete": true,
                "result": {"outcome": "error", "type": "ValueError", "message": "bad arg"}
            }
        })
        .to_string();
        let (url, handle) = spawn_broker(move |mut s| {
            drive_handshake(&mut s);
            s.write_all(&message_frame(&body)).unwrap();
        });
        let mut client = StompClient::connect(&url, None).unwrap();
        client.subscribe("0", "/topic/public.worker.event").unwrap();
        match client.wait_for_completion("abc", deadline()).unwrap() {
            Outcome::Error { ty, message } => {
                assert_eq!(ty, "ValueError");
                assert_eq!(message, "bad arg");
            }
            Outcome::Success { .. } => panic!("expected Error"),
        }
        handle.join().unwrap();
    }

    #[test]
    fn events_for_other_task_ids_are_skipped() {
        let other = json!({
            "task_status": {
                "task_id": "other",
                "task_complete": true,
                "result": {"outcome": "success", "type": "NoneType"}
            }
        })
        .to_string();
        let mine = json!({
            "task_status": {
                "task_id": "abc",
                "task_complete": true,
                "result": {"outcome": "success", "type": "NoneType"}
            }
        })
        .to_string();
        let (url, handle) = spawn_broker(move |mut s| {
            drive_handshake(&mut s);
            s.write_all(&message_frame(&other)).unwrap();
            s.write_all(&message_frame(&mine)).unwrap();
        });
        let mut client = StompClient::connect(&url, None).unwrap();
        client.subscribe("0", "/topic/public.worker.event").unwrap();
        assert!(matches!(
            client.wait_for_completion("abc", deadline()).unwrap(),
            Outcome::Success { .. }
        ));
        handle.join().unwrap();
    }

    #[test]
    fn incomplete_events_for_target_task_are_skipped() {
        let progress = json!({
            "task_status": {"task_id": "abc", "task_complete": false}
        })
        .to_string();
        let done = json!({
            "task_status": {
                "task_id": "abc",
                "task_complete": true,
                "result": {"outcome": "success", "type": "NoneType"}
            }
        })
        .to_string();
        let (url, handle) = spawn_broker(move |mut s| {
            drive_handshake(&mut s);
            s.write_all(&message_frame(&progress)).unwrap();
            s.write_all(&message_frame(&done)).unwrap();
        });
        let mut client = StompClient::connect(&url, None).unwrap();
        client.subscribe("0", "/topic/public.worker.event").unwrap();
        assert!(matches!(
            client.wait_for_completion("abc", deadline()).unwrap(),
            Outcome::Success { .. }
        ));
        handle.join().unwrap();
    }

    #[test]
    fn heart_beat_bytes_between_frames_are_skipped() {
        let body = json!({
            "task_status": {
                "task_id": "abc",
                "task_complete": true,
                "result": {"outcome": "success", "type": "NoneType"}
            }
        })
        .to_string();
        let (url, handle) = spawn_broker(move |mut s| {
            drive_handshake(&mut s);
            // Bare \n bytes are STOMP heart-beats and must be skipped.
            s.write_all(b"\n\n").unwrap();
            s.write_all(&message_frame(&body)).unwrap();
        });
        let mut client = StompClient::connect(&url, None).unwrap();
        client.subscribe("0", "/topic/public.worker.event").unwrap();
        assert!(matches!(
            client.wait_for_completion("abc", deadline()).unwrap(),
            Outcome::Success { .. }
        ));
        handle.join().unwrap();
    }

    #[test]
    fn connect_with_auth_sends_login_and_passcode_headers() {
        let auth = BasicAuth {
            username: "alice".into(),
            password: "hunter2".into(),
        };
        let (url, handle) = spawn_broker(|mut s| {
            let f = read_server_frame(&mut s);
            let head = String::from_utf8_lossy(&f);
            assert!(head.contains("\nlogin:alice\n"), "headers: {head}");
            assert!(head.contains("\npasscode:hunter2\n"), "headers: {head}");
            s.write_all(b"CONNECTED\nversion:1.2\n\n\0").unwrap();
        });
        let _ = StompClient::connect(&url, Some(&auth)).unwrap();
        handle.join().unwrap();
    }
}
