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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_yaml_yields_defaults() {
        let cfg = AppConfig::from_yaml("").unwrap();
        assert_eq!(cfg.api.url, "http://localhost:8000");
        assert!(!cfg.stomp.enabled);
        assert!(cfg.stomp.url.is_none());
        assert!(cfg.stomp.auth.is_none());
        assert!(cfg.logging.level.is_none());
        assert!(cfg.logging.graylog.is_none());
    }

    #[test]
    fn full_config_round_trip() {
        let yaml = "\
api:
  url: http://example:8000
stomp:
  enabled: true
  url: tcp://broker:61613
  auth:
    username: alice
    password: hunter2
logging:
  level: INFO
  graylog:
    enabled: true
    url: tcp://graylog:12201
";
        let cfg = AppConfig::from_yaml(yaml).unwrap();
        assert_eq!(cfg.api.url, "http://example:8000");
        assert!(cfg.stomp.enabled);
        assert_eq!(cfg.stomp.url.as_deref(), Some("tcp://broker:61613"));
        let auth = cfg.stomp.auth.expect("auth present");
        assert_eq!(auth.username, "alice");
        assert_eq!(auth.password, "hunter2");
        assert_eq!(cfg.logging.level.as_deref(), Some("INFO"));
        let g = cfg.logging.graylog.expect("graylog present");
        assert!(g.enabled);
        assert_eq!(g.url, "tcp://graylog:12201");
    }

    #[test]
    fn bool_truthy_variants() {
        for v in ["true", "True", "yes", "on"] {
            let yaml = format!("stomp:\n  enabled: {v}\n");
            assert!(AppConfig::from_yaml(&yaml).unwrap().stomp.enabled, "{v}");
        }
        for v in ["false", "False", "no", "off", "0"] {
            let yaml = format!("stomp:\n  enabled: {v}\n");
            assert!(!AppConfig::from_yaml(&yaml).unwrap().stomp.enabled, "{v}");
        }
    }

    #[test]
    fn comments_and_blank_lines_ignored() {
        let yaml = "\
# leading comment
api:
  url: http://x:1  # trailing comment

stomp:
  enabled: true
";
        let cfg = AppConfig::from_yaml(yaml).unwrap();
        assert_eq!(cfg.api.url, "http://x:1");
        assert!(cfg.stomp.enabled);
    }

    #[test]
    fn hash_inside_url_is_preserved() {
        // `#` not preceded by whitespace must NOT start a comment.
        let yaml = "api:\n  url: http://x/y#frag\n";
        let cfg = AppConfig::from_yaml(yaml).unwrap();
        assert_eq!(cfg.api.url, "http://x/y#frag");
    }

    #[test]
    fn list_lines_are_skipped() {
        let yaml = "\
api:
  url: http://x:1
items:
  - one
  - two
stomp:
  enabled: true
";
        let cfg = AppConfig::from_yaml(yaml).unwrap();
        assert_eq!(cfg.api.url, "http://x:1");
        assert!(cfg.stomp.enabled);
    }

    #[test]
    fn quoted_values_are_unwrapped() {
        let yaml = "api:\n  url: \"http://x:1\"\nstomp:\n  url: 'tcp://b:1'\n";
        let cfg = AppConfig::from_yaml(yaml).unwrap();
        assert_eq!(cfg.api.url, "http://x:1");
        assert_eq!(cfg.stomp.url.as_deref(), Some("tcp://b:1"));
    }

    #[test]
    fn missing_colon_is_an_error() {
        let err = AppConfig::from_yaml("api\n").unwrap_err();
        assert!(err.to_string().contains("missing ':'"), "{err}");
    }

    #[test]
    fn partial_stomp_auth_is_ignored() {
        let yaml = "stomp:\n  auth:\n    username: alice\n";
        let cfg = AppConfig::from_yaml(yaml).unwrap();
        assert!(cfg.stomp.auth.is_none());
    }

    #[test]
    fn graylog_requires_url() {
        let yaml = "logging:\n  graylog:\n    enabled: true\n";
        let cfg = AppConfig::from_yaml(yaml).unwrap();
        assert!(cfg.logging.graylog.is_none());
    }

    #[test]
    fn strip_comment_only_after_whitespace() {
        assert_eq!(strip_yaml_comment("foo # bar"), "foo ");
        assert_eq!(strip_yaml_comment("# whole line"), "");
        assert_eq!(strip_yaml_comment("foo#bar"), "foo#bar");
        assert_eq!(strip_yaml_comment("foo\t# bar"), "foo\t");
    }

    #[test]
    fn strip_quotes_only_when_matched() {
        assert_eq!(strip_yaml_quotes("\"hi\""), "hi");
        assert_eq!(strip_yaml_quotes("'hi'"), "hi");
        assert_eq!(strip_yaml_quotes("hi"), "hi");
        assert_eq!(strip_yaml_quotes("\"hi'"), "\"hi'");
        assert_eq!(strip_yaml_quotes("\""), "\"");
        assert_eq!(strip_yaml_quotes(""), "");
    }
}
