# CLAUDE.md

Agent-facing notes. See `README.md` for user-facing documentation.

Commit after every change.

## Purpose

This crate exists for one reason: `blueapi controller run` takes ~6 s to start
because the Python CLI eagerly imports bluesky, dodal, fastapi, pydantic, etc.
For routine remote-controller use that's all wasted work — the actual job is
two REST calls plus an optional STOMP subscription. This binary is a Rust
re-implementation of just that path. Everything else about the design follows
from "be fast" and "stay protocol-compatible with upstream blueapi".

The binary is named `blueapi` and is meant to shadow the upstream Python
`blueapi` on PATH. It only handles `blueapi -c <CONFIG> controller run …`;
every other invocation is forwarded by `exec` to the next `blueapi` on PATH
(the upstream Python CLI), with argv unchanged. Detection is via clap:
the CLI is a strict, single-variant `controller → run` subcommand tree, so
anything `try_parse_from` doesn't accept — unknown subcommands, `--help`,
`--version`, `-q`, `controller -o`, multiple `-c`, etc. — falls through to
passthrough.

## Layout

Single binary. `src/main.rs` is sectioned with banner comments; the YAML
config loader and the REST/auth client each live in their own module:

| file / section          | covers                                                          |
| ----------------------- | --------------------------------------------------------------- |
| `main.rs` § CLI         | `clap` derive — strict `controller run` shape; anything else punts to passthrough |
| `main.rs` § Passthrough | walks `PATH`, skips canonicalised self, `exec`s the next `blueapi` with our argv |
| `config.rs`             | hand-rolled YAML parser — only `api.url`, `stomp.{enabled,url,auth}`, and `logging.graylog` are read |
| `blueapi.rs`            | `BlueApi` REST client: cache load/save, JWT `exp` parsing, OIDC refresh, `POST /tasks`, `PUT /worker/task`. Returns `ApiError::Unauthorised` for 401/403 so `main` can drive the login banner. |
| `stomp.rs`              | hand-rolled STOMP 1.2 client over `std::net::TcpStream`. Exposes `StompClient::{connect, subscribe, wait_for_completion, disconnect}` and the `Outcome` enum. Hand-rolled because every maintained Rust STOMP crate (`stomp`, `tokio-stomp-2`, `async-stomp`) is async/tokio-based — pulling that in would defeat the cold-start goal. |
| `main.rs` § Auth        | cache directory resolution + login banner UI                    |
| `main.rs` § Main        | wiring: `BlueApi::create_task` → `BlueApi::start_task` → optional STOMP wait |

## When upstream blueapi changes

When something looks wrong on the wire, check the corresponding bit in the
blueapi Python source (in any venv that has `blueapi` installed):

| concern                 | upstream file                                       |
| ----------------------- | --------------------------------------------------- |
| `controller run` CLI    | `blueapi/cli/cli.py` (`run_plan`)                   |
| REST shapes             | `blueapi/client/rest.py` (`create_task`, `update_worker_task`) |
| Foreground wait flow    | `blueapi/client/client.py` (`run_task`)             |
| STOMP topic name        | `blueapi/client/event_bus.py` — `public.worker.event` |
| Cache + auth            | `blueapi/service/authentication.py`                 |
| `WorkerEvent` schema    | `blueapi/worker/event.py`                           |
| `OIDCConfig` shape      | `blueapi/config.py`                                 |

If the foreground wait stops returning, the most likely cause is a change in
the JSON shape of `WorkerEvent` or the `task_status` block. The matcher in
`stomp.rs`'s `StompClient::wait_for_completion` (and `parse_outcome` in the
same file) is shape-tolerant on purpose, but a renamed field will silently
keep it waiting forever — fix the parser to match.

## Conventions

- Pre-commit hooks run `cargo fmt --all -- --check` and
  `cargo clippy --all-targets --all-features -- -D warnings`. Both must pass.
- `anyhow::Result` everywhere; surface causes with `.context(...)`.
- Single-threaded, blocking I/O. Don't add `tokio` or any async runtime —
  pulling those crates in costs both compile time and binary startup.
- Keep dependencies minimal. Anything that adds a large transitive tree needs
  a strong reason.
- No spurious comments. Use the section banner comments to navigate; let the
  code speak for itself elsewhere.

## Testing

Two layers of `cargo test` coverage:

- Unit tests for the pure-logic units — YAML parser, JWT `exp` extraction,
  STOMP frame/URL/outcome parsers, CLI shape, `POST /tasks` error mapper.
- Wire tests against in-process fakes (a tiny HTTP server in `blueapi.rs`
  and a tiny STOMP broker in `stomp.rs`, both hand-rolled on a thread bound
  to `127.0.0.1:0`). These exist to lock in the JSON shapes of POST /tasks,
  PUT /worker/task, and `WorkerEvent.task_status` so upstream protocol
  drift fails `cargo test` rather than hanging the foreground wait at
  runtime. **Don't add a test-only async dep to grow this layer** — the
  hand-rolled fakes are deliberate; pulling in tokio or a mock-server crate
  defeats the cold-start goal even at test time.

End-to-end smoke testing against a running blueapi server is still the
authoritative check before a release.

- `cargo test` must pass.
- `cargo build --release` and `cargo clippy ... -D warnings` must be clean.
- For a real smoke test, point `-c` at a working `blueapi_config.yaml` and
  invoke a known plan. `--bg` exercises both REST calls without needing STOMP.
- To exercise passthrough without a real run: symlink `target/release/blueapi`
  into a directory that comes ahead of the upstream Python `blueapi` on PATH,
  then invoke something we don't handle (`blueapi --version`,
  `blueapi controller state`, etc.). The upstream CLI should respond.
- To exercise the auth-banner path without burning a real token, write a fake
  cache: a base64-encoded JSON `{oidc_config, access_token, refresh_token,
  id_token}` where `access_token` is a JWT with `exp` in the past and
  `oidc_config.well_known_url` points somewhere unreachable. Override
  `XDG_CACHE_HOME` to a temp dir and run.

## Things to avoid

- Don't add JWT signature verification. We trust the 0600 cache file; verifying
  signatures means fetching JWKS, more network, more deps, and no real safety
  win for a tool that just forwards the token.
- Don't reintroduce graylog/GELF forwarding. Logging is local-only by design.
- Don't paper over upstream protocol drift with lenient parsing. If a field
  goes away, fix the parser to match the new shape — silent skipping will hang
  the foreground wait.
- Don't implement the full OIDC device flow here. That's the one path where
  it's fine for the user to invoke the slow Python CLI (`blueapi login`); it
  only happens once per token rotation.

## Known caveats

- STOMP heart-beat is `0,0` (disabled). On networks with aggressive idle
  timeouts a long foreground wait could be dropped. If that's observed,
  implement a client heart-beat thread.
- Refresh-token rotation behaviour varies by IdP. The code keeps the old
  refresh token if the IdP didn't return a new one in the response.
