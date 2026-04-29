//! Config (YAML, minimal hand-rolled parser — see parse_yaml below)

use std::collections::HashMap;

use anyhow::{anyhow, Result};

#[derive(Debug, Default)]
pub struct AppConfig {
    pub api: ApiConfig,
    pub stomp: StompConfig,
    pub logging: LoggingConfig,
}

#[derive(Debug)]
pub struct ApiConfig {
    pub url: String,
}
impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            url: "http://localhost:8000".into(),
        }
    }
}

#[derive(Debug, Default)]
pub struct StompConfig {
    pub enabled: bool,
    pub url: Option<String>,
    pub auth: Option<BasicAuth>,
}

#[derive(Debug)]
pub struct BasicAuth {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Default)]
pub struct LoggingConfig {
    pub level: Option<String>,
    pub graylog: Option<GraylogConfig>,
}

#[derive(Debug)]
pub struct GraylogConfig {
    pub enabled: bool,
    pub url: String,
}

impl AppConfig {
    pub fn from_yaml(text: &str) -> Result<Self> {
        let flat = parse_yaml(text)?;
        let get = |k: &str| flat.get(k).cloned();
        let bool_ = |k: &str| {
            flat.get(k)
                .map(|s| matches!(s.as_str(), "true" | "True" | "yes" | "on"))
                .unwrap_or(false)
        };
        Ok(Self {
            api: ApiConfig {
                url: get("api.url").unwrap_or_else(|| "http://localhost:8000".into()),
            },
            stomp: StompConfig {
                enabled: bool_("stomp.enabled"),
                url: get("stomp.url"),
                auth: match (get("stomp.auth.username"), get("stomp.auth.password")) {
                    (Some(u), Some(p)) => Some(BasicAuth {
                        username: u,
                        password: p,
                    }),
                    _ => None,
                },
            },
            logging: LoggingConfig {
                level: get("logging.level"),
                graylog: get("logging.graylog.url").map(|url| GraylogConfig {
                    enabled: bool_("logging.graylog.enabled"),
                    url,
                }),
            },
        })
    }
}

/// Tiny YAML parser: handles the subset blueapi configs use — nested mappings
/// of `key: value` (scalar, optionally quoted), with `#` comments. Lines that
/// start with `-` are silently skipped (we don't read inside lists). Any
/// schema beyond that is rejected.
fn parse_yaml(text: &str) -> Result<HashMap<String, String>> {
    let mut out: HashMap<String, String> = HashMap::new();
    let mut stack: Vec<(usize, String)> = Vec::new();

    for (lineno, raw) in text.lines().enumerate() {
        let line = strip_yaml_comment(raw);
        if line.trim().is_empty() {
            continue;
        }
        let indent = line.bytes().take_while(|&b| b == b' ').count();
        let rest = &line[indent..];
        if rest.starts_with('-') {
            continue; // list entries not supported / not needed
        }

        while stack.last().is_some_and(|(i, _)| *i >= indent) {
            stack.pop();
        }

        let (key, value) = rest
            .split_once(':')
            .ok_or_else(|| anyhow!("config: line {} missing ':': {raw}", lineno + 1))?;
        let key = key.trim().to_string();
        let value = strip_yaml_quotes(value.trim());

        let mut path: Vec<&str> = stack.iter().map(|(_, k)| k.as_str()).collect();
        path.push(&key);
        let full_key = path.join(".");

        if value.is_empty() {
            stack.push((indent, key));
        } else {
            out.insert(full_key, value.to_string());
        }
    }
    Ok(out)
}

fn strip_yaml_comment(s: &str) -> &str {
    // Strip `#` comments but keep `#` that aren't preceded by whitespace
    // (e.g. fragments inside URLs). Doesn't try to handle `#` inside quoted
    // strings — blueapi configs don't use them.
    let mut prev = ' ';
    for (i, c) in s.char_indices() {
        if c == '#' && (i == 0 || prev == ' ' || prev == '\t') {
            return &s[..i];
        }
        prev = c;
    }
    s
}

fn strip_yaml_quotes(s: &str) -> &str {
    let b = s.as_bytes();
    if b.len() >= 2
        && ((b[0] == b'"' && b[b.len() - 1] == b'"') || (b[0] == b'\'' && b[b.len() - 1] == b'\''))
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}
