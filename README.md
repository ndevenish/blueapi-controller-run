# blueapi-controller-run

Drop-in, ~1 ms cold-start replacement for `blueapi controller run`. Speaks the
same REST + STOMP protocol as upstream
[blueapi](https://github.com/DiamondLightSource/blueapi), reads the same YAML
config, and reuses the same OIDC token cache — without the ~6 s Python import
overhead.

## Why

`controller run` does two REST calls plus an optional STOMP subscription. The
Python CLI imports bluesky, dodal, fastapi, pydantic, etc. before it gets to
that point. For routine remote-controller use the entire import cost is wasted.

## Build

```sh
cargo build --release
# → target/release/blueapi-controller-run
```

## Usage

The flags mirror `blueapi -c <config> controller run`:

```
blueapi-controller-run -c <config.yaml> -i <session> \
    [--bg | --fg] [-t <secs>] [-v] <plan> [<json-params>]
```

| flag                              | meaning                                                  |
| --------------------------------- | -------------------------------------------------------- |
| `-c, --config <PATH>`             | blueapi YAML config — only `api`, `stomp`, `logging` are read |
| `-i, --instrument-session <STR>`  | required by the server                                   |
| `--background` / `--bg`           | submit and exit (prints `task_id`)                       |
| `--foreground` / `--fg`           | wait for completion via STOMP (default)                  |
| `-t, --timeout <SECS>`            | foreground completion timeout                            |
| `-v, --verbose`                   | extra stderr logging (config, auth, task lifecycle)      |

`<json-params>` is a positional JSON object string; defaults to `{}`.

## Authentication

The OIDC token cache lives at `${XDG_CACHE_HOME:-~/.cache}/blueapi_cache` —
the same base64-encoded JSON file blueapi writes. To prime it once, run
`blueapi -c <config> login` via the Python CLI (browser-based OIDC device
flow). After that this tool reads the access token directly.

If the access token is within 30 s of expiry, the cache is refreshed in place:
the OIDC discovery doc is fetched, `grant_type=refresh_token` is POSTed to the
token endpoint, and the new tokens are written back atomically (mode `0600`).

A yellow stderr banner is printed when the user needs to re-login — i.e. when
refresh fails, when the access token is missing from a present cache, or when
the API returns 401/403. The banner includes the exact
`blueapi -c <your config> login` command to fix it.

The initial OIDC device flow is **not** implemented here — that path keeps
living in the Python CLI.

## Architecture

Single file, `src/main.rs`, sectioned with banner comments:

- **CLI** — `clap` derive, mirrors blueapi's option shape.
- **Config** — `serde_yaml`, only the keys this tool needs.
- **Auth** — cache load/save, JWT `exp` parse (no signature verification — we
  trust the 0600 cache file), OIDC refresh via discovery doc + token endpoint.
- **Main** — `POST /tasks` → `PUT /worker/task` → optional STOMP wait.
- **STOMP** — minimal hand-rolled STOMP 1.2 client over `TcpStream`; subscribes
  to `/topic/public.worker.event` and returns when a `WorkerEvent` arrives
  matching the task_id with `task_complete = true`.

## Limitations

- First-time login must be done via the Python `blueapi login` command.
- `logging.graylog` is parsed but GELF forwarding is not implemented; doing so
  would re-introduce the slow startup we're avoiding.
- Pinned to the current upstream blueapi `/tasks` and `/worker/task` shape and
  the `WorkerEvent` schema — if either drifts, this tool will need updating.

## Development

`cargo fmt` + `cargo clippy --all-targets --all-features -- -D warnings` are
enforced via pre-commit. Install hooks with:

```sh
pre-commit install
```
