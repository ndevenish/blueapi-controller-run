# blueapi (fast `controller run` shim)

Drop-in replacement for the
[blueapi](https://github.com/DiamondLightSource/blueapi) CLI that handles
only `blueapi -c <CONFIG> controller run …` natively in Rust (~1 ms cold
start), and forwards every other invocation to the upstream Python `blueapi`.
Same REST + STOMP protocol, same YAML config, same OIDC token cache.

## Why

`controller run` does two REST calls plus an optional STOMP subscription.
The Python CLI imports bluesky, dodal, fastapi, pydantic, etc. before it
gets to that point. For routine remote-controller use the entire import
cost (~6 s) is wasted.

## Build

```sh
cargo build --release
# → target/release/blueapi
```

## Install

The binary is named `blueapi`. To make it the default for the hot path,
place it on PATH ahead of the upstream Python `blueapi`. For example, if
the Python CLI lives in a venv at `/opt/blueapi/.venv/bin/blueapi`:

```sh
mkdir -p ~/.local/bin
cp target/release/blueapi ~/.local/bin/blueapi
# ensure ~/.local/bin precedes /opt/blueapi/.venv/bin in PATH
```

You still need the upstream Python `blueapi` reachable on PATH — the shim
falls back to it for everything except `controller run`.

## Behaviour

When invoked, this binary parses argv with a strict `controller run`
matcher. If the invocation is exactly:

```
blueapi -c <config.yaml> [-v] controller run \
    -i <session> [--bg | --fg | --background | --foreground] \
    [-t <secs>] <plan> [<json-params>]
```

it handles the request natively. **Anything else** — `serve`, `login`,
`controller state`, `controller listen`, `--version`, `--help`, multiple
`-c` files, `-q`, the `controller -o` formatter, etc. — is forwarded to the
next `blueapi` on PATH (skipping itself) via `exec`, with argv unchanged.
The upstream CLI sees the user's original invocation and responds as
normal.

| flag                              | meaning                                                  |
| --------------------------------- | -------------------------------------------------------- |
| `-c, --config <PATH>`             | blueapi YAML config — only `api`, `stomp`, `logging` are read |
| `-v, --verbose`                   | extra stderr logging (config, auth, task lifecycle)      |
| `-i, --instrument-session <STR>`  | required by the server                                   |
| `--background` / `--bg`           | submit and exit (prints `task_id`)                       |
| `--foreground` / `--fg`           | wait for completion via STOMP (default)                  |
| `-t, --timeout <SECS>`            | foreground completion timeout                            |

`<json-params>` is a positional JSON object string; defaults to `{}`.

## Authentication

The OIDC token cache lives at `${XDG_CACHE_HOME:-~/.cache}/blueapi_cache` —
the same base64-encoded JSON file blueapi writes. To prime it once, run
`blueapi -c <config> login`; that invocation falls through to the upstream
Python CLI, which performs the browser-based OIDC device flow and writes
the cache. After that the shim reads the access token directly.

If the access token is within 30 s of expiry, the cache is refreshed in
place: the OIDC discovery doc is fetched, `grant_type=refresh_token` is
POSTed to the token endpoint, and the new tokens are written back
atomically (mode `0600`).

A yellow stderr banner is printed when the user needs to re-login — i.e.
when refresh fails, when the access token is missing from a present cache,
or when the API returns 401/403. The banner includes the exact
`blueapi -c <your config> login` command to fix it.

The initial OIDC device flow is **not** implemented in this binary — that
path stays in the Python CLI, reached via passthrough.

## Architecture

- `main.rs` § CLI — clap derive, strict `controller run` shape; anything
  else (including `--help`/`--version`) makes `try_parse_from` return an
  error, which we convert to a passthrough.
- `main.rs` § Passthrough — walks `PATH`, skips the canonicalised current
  exe, `exec`s the next `blueapi` with argv unchanged.
- `config.rs` — small hand-rolled YAML reader, only the keys we need.
- `blueapi.rs` — REST client: token cache load/save, JWT `exp` parse (no
  signature verification — we trust the 0600 cache file), OIDC refresh
  via discovery doc + token endpoint, `POST /tasks`, `PUT /worker/task`.
- `stomp.rs` — minimal hand-rolled STOMP 1.2 client over `TcpStream`;
  subscribes to `/topic/public.worker.event` and returns when a
  `WorkerEvent` arrives matching the task_id with `task_complete = true`.

## Limitations

- First-time login uses the upstream Python `blueapi login` (via the
  passthrough path).
- `logging.graylog` is parsed but GELF forwarding is not implemented;
  re-introducing it would defeat the cold-start goal.
- Pinned to the current upstream `/tasks`, `/worker/task`, and
  `WorkerEvent` shapes — if any drifts, this shim needs updating.

## Development

`cargo fmt` + `cargo clippy --all-targets --all-features -- -D warnings`
are enforced via pre-commit. Install hooks with:

```sh
pre-commit install
```
