//! YAML configuration file support (`--config <path>`).
//!
//! Precedence: CLI flag > config file > built-in default.

use crate::ingest::{AggregateOp, AggregateRule};
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::Path;
use std::str::FromStr;

/// Built-in defaults, used when neither a CLI flag nor a config file
/// value is provided.
pub const DEFAULT_GRPC_LISTEN: &str = "0.0.0.0:4317";
pub const DEFAULT_HTTP_LISTEN: &str = "0.0.0.0:4318";
pub const DEFAULT_PROM_LISTEN: &str = "0.0.0.0:8889";
pub const DEFAULT_STALE_AFTER: u64 = 300;
pub const DEFAULT_MAX_SERIES: usize = 100_000;
/// Default OTLP ingest batch flush interval in seconds. `0` means immediate
/// ingest with no buffering.
pub const DEFAULT_FLUSH_INTERVAL: u64 = 30;

/// YAML configuration for rotel-collector. Every field is optional;
/// missing fields fall back to built-in defaults. Unknown fields are
/// rejected so typos surface as errors.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// gRPC OTLP listen address, e.g. `"0.0.0.0:4317"`.
    pub grpc_listen: Option<String>,
    /// HTTP OTLP listen address, e.g. `"0.0.0.0:4318"`.
    pub http_listen: Option<String>,
    /// Prometheus /metrics listen address, e.g. `"0.0.0.0:8889"`.
    pub prom_listen: Option<String>,
    /// Staleness TTL in seconds.
    pub stale_after: Option<u64>,
    /// Maximum number of active time series.
    pub max_series: Option<usize>,
    /// OTLP ingest batch flush interval in seconds (`0` = immediate,
    /// no buffering).
    pub flush_interval: Option<u64>,
    /// Label-aggregation rules (string form or structured form).
    pub aggregate_rules: Option<Vec<AggregateRuleConfig>>,
}

impl Config {
    /// Parse YAML text into a [`Config`]. Empty text yields the all-default
    /// configuration.
    pub fn from_yaml(s: &str) -> Result<Self, String> {
        if s.trim().is_empty() {
            return Ok(Self::default());
        }
        serde_yaml::from_str(s).map_err(|e| format!("invalid YAML: {e}"))
    }

    /// Load and parse a config file from disk.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let contents = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read config file {}: {e}", path.display()))?;
        Self::from_yaml(&contents).map_err(|e| format!("config file {}: {e}", path.display()))
    }

    /// Resolve final settings with precedence: CLI flag > config file >
    /// built-in default. CLI `--aggregate-rule` values are appended after
    /// config-file rules (config-file rules match first).
    pub fn resolve(&self, cli: &CliOverrides) -> Result<ResolvedConfig, String> {
        let grpc_listen = resolve_listen(
            cli.grpc_listen,
            &self.grpc_listen,
            DEFAULT_GRPC_LISTEN,
            "grpc_listen",
        )?;
        let http_listen = resolve_listen(
            cli.http_listen,
            &self.http_listen,
            DEFAULT_HTTP_LISTEN,
            "http_listen",
        )?;
        let prom_listen = resolve_listen(
            cli.prom_listen,
            &self.prom_listen,
            DEFAULT_PROM_LISTEN,
            "prom_listen",
        )?;

        let mut aggregate_rules = Vec::new();
        if let Some(rules) = &self.aggregate_rules {
            for rule in rules {
                aggregate_rules.push(rule.to_rule()?);
            }
        }
        aggregate_rules.extend(cli.aggregate_rules.iter().cloned());

        Ok(ResolvedConfig {
            grpc_listen,
            http_listen,
            prom_listen,
            stale_after: cli
                .stale_after
                .or(self.stale_after)
                .unwrap_or(DEFAULT_STALE_AFTER),
            max_series: cli
                .max_series
                .or(self.max_series)
                .unwrap_or(DEFAULT_MAX_SERIES),
            flush_interval: cli
                .flush_interval
                .or(self.flush_interval)
                .unwrap_or(DEFAULT_FLUSH_INTERVAL),
            aggregate_rules,
        })
    }
}

/// Explicit CLI flag values (`Some` = the user passed the flag).
#[derive(Debug, Clone, Default)]
pub struct CliOverrides {
    pub grpc_listen: Option<SocketAddr>,
    pub http_listen: Option<SocketAddr>,
    pub prom_listen: Option<SocketAddr>,
    pub stale_after: Option<u64>,
    pub max_series: Option<usize>,
    pub flush_interval: Option<u64>,
    /// CLI `--aggregate-rule` values; appended after config-file rules.
    pub aggregate_rules: Vec<AggregateRule>,
}

/// Fully-resolved runtime settings (defaults applied, addresses validated).
#[derive(Debug, Clone)]
pub struct ResolvedConfig {
    pub grpc_listen: SocketAddr,
    pub http_listen: SocketAddr,
    pub prom_listen: SocketAddr,
    pub stale_after: u64,
    pub max_series: usize,
    /// OTLP ingest batch flush interval in seconds (`0` = immediate).
    pub flush_interval: u64,
    pub aggregate_rules: Vec<AggregateRule>,
}

/// A single aggregate rule from the config file. Either a string in the CLI
/// form (`"prefix=...,drop=...,op=..."`) or a structured mapping
/// (`{ prefix: ..., drop: [...], op: ... }`).
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum AggregateRuleConfig {
    /// String form, parsed exactly like a CLI `--aggregate-rule` value.
    Cli(String),
    /// Structured YAML mapping.
    Structured {
        prefix: String,
        #[serde(default)]
        drop: Vec<String>,
        op: AggregateOp,
    },
}

impl AggregateRuleConfig {
    /// Convert to an [`AggregateRule`], validating the prefix and op.
    pub fn to_rule(&self) -> Result<AggregateRule, String> {
        match self {
            AggregateRuleConfig::Cli(s) => AggregateRule::from_str(s),
            AggregateRuleConfig::Structured { prefix, drop, op } => {
                if prefix.is_empty() {
                    return Err("aggregate-rule 'prefix' must not be empty".to_string());
                }
                Ok(AggregateRule {
                    prefix: prefix.clone(),
                    drop_labels: drop.clone(),
                    op: *op,
                })
            }
        }
    }
}

#[optimize(size)]
fn parse_listen(s: &str, what: &str) -> Result<SocketAddr, String> {
    s.parse::<SocketAddr>()
        .map_err(|e| format!("invalid {what} address {s:?}: {e}"))
}

#[optimize(size)]
fn resolve_listen(
    cli: Option<SocketAddr>,
    from_file: &Option<String>,
    default: &str,
    what: &str,
) -> Result<SocketAddr, String> {
    if let Some(addr) = cli {
        return Ok(addr);
    }
    if let Some(s) = from_file {
        return parse_listen(s, what);
    }
    parse_listen(default, what)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_full_yaml() {
        let yaml = r#"
grpc_listen: "127.0.0.1:4317"
http_listen: "127.0.0.1:4318"
prom_listen: "127.0.0.1:8889"
stale_after: 60
max_series: 42
aggregate_rules:
  - "prefix=scaph_process_,drop=pid,op=sum"
  - prefix: "foo_"
    drop: [a, b]
    op: avg
"#;
        let cfg = Config::from_yaml(yaml).unwrap();
        assert_eq!(cfg.grpc_listen.as_deref(), Some("127.0.0.1:4317"));
        assert_eq!(cfg.stale_after, Some(60));
        assert_eq!(cfg.max_series, Some(42));

        let resolved = cfg.resolve(&CliOverrides::default()).unwrap();
        assert_eq!(resolved.grpc_listen, "127.0.0.1:4317".parse().unwrap());
        assert_eq!(resolved.http_listen, "127.0.0.1:4318".parse().unwrap());
        assert_eq!(resolved.prom_listen, "127.0.0.1:8889".parse().unwrap());
        assert_eq!(resolved.stale_after, 60);
        assert_eq!(resolved.max_series, 42);
        assert_eq!(resolved.aggregate_rules.len(), 2);
        assert_eq!(resolved.aggregate_rules[0].prefix, "scaph_process_");
        assert_eq!(
            resolved.aggregate_rules[0].drop_labels,
            vec!["pid".to_string()]
        );
        assert_eq!(resolved.aggregate_rules[0].op, AggregateOp::Sum);
        assert_eq!(resolved.aggregate_rules[1].prefix, "foo_");
        assert_eq!(
            resolved.aggregate_rules[1].drop_labels,
            vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(resolved.aggregate_rules[1].op, AggregateOp::Avg);
    }

    #[test]
    fn partial_yaml_falls_back_to_defaults() {
        let cfg = Config::from_yaml("stale_after: 7\n").unwrap();
        let resolved = cfg.resolve(&CliOverrides::default()).unwrap();
        assert_eq!(resolved.stale_after, 7);
        assert_eq!(resolved.grpc_listen, DEFAULT_GRPC_LISTEN.parse().unwrap());
        assert_eq!(resolved.http_listen, DEFAULT_HTTP_LISTEN.parse().unwrap());
        assert_eq!(resolved.prom_listen, DEFAULT_PROM_LISTEN.parse().unwrap());
        assert_eq!(resolved.max_series, DEFAULT_MAX_SERIES);
        assert!(resolved.aggregate_rules.is_empty());
    }

    #[test]
    fn empty_yaml_uses_defaults() {
        let cfg = Config::from_yaml("").unwrap();
        let resolved = cfg.resolve(&CliOverrides::default()).unwrap();
        assert_eq!(resolved.stale_after, DEFAULT_STALE_AFTER);
        assert_eq!(resolved.max_series, DEFAULT_MAX_SERIES);
        assert_eq!(resolved.grpc_listen, DEFAULT_GRPC_LISTEN.parse().unwrap());
    }

    #[test]
    fn malformed_yaml_returns_err() {
        assert!(Config::from_yaml("grpc_listen: [unclosed").is_err());
        // Unknown field must be rejected.
        assert!(Config::from_yaml("grpc_listern: \"0.0.0.0:4317\"\n").is_err());
        // Invalid op in structured rule.
        assert!(Config::from_yaml("aggregate_rules:\n  - prefix: x_\n    op: multiply\n").is_err());
    }

    #[test]
    fn invalid_listen_address_returns_err() {
        let cfg = Config::from_yaml("grpc_listen: not-an-address\n").unwrap();
        assert!(cfg.resolve(&CliOverrides::default()).is_err());
    }

    #[test]
    fn missing_file_returns_err() {
        assert!(Config::from_file("/nonexistent/rotel-collector.yaml").is_err());
    }

    #[test]
    fn from_file_roundtrip() {
        let path = std::env::temp_dir().join(format!(
            "rotel-collector-cfg-test-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&path, "stale_after: 11\n").unwrap();
        let cfg = Config::from_file(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        let resolved = cfg.resolve(&CliOverrides::default()).unwrap();
        assert_eq!(resolved.stale_after, 11);
    }

    #[test]
    fn empty_file_uses_defaults() {
        let path = std::env::temp_dir().join(format!(
            "rotel-collector-cfg-empty-test-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&path, "").unwrap();
        let cfg = Config::from_file(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(cfg.stale_after, None);
    }

    #[test]
    fn cli_overrides_config_file_beats_default() {
        let cfg =
            Config::from_yaml("grpc_listen: \"127.0.0.1:9999\"\nstale_after: 60\nmax_series: 5\n")
                .unwrap();

        // CLI flag beats config file.
        let cli = CliOverrides {
            stale_after: Some(120),
            ..Default::default()
        };
        let resolved = cfg.resolve(&cli).unwrap();
        assert_eq!(resolved.stale_after, 120);
        // Config file beats default.
        assert_eq!(resolved.grpc_listen, "127.0.0.1:9999".parse().unwrap());

        // No CLI flag: config file value.
        let resolved = cfg.resolve(&CliOverrides::default()).unwrap();
        assert_eq!(resolved.stale_after, 60);
        assert_eq!(resolved.max_series, 5);

        // Nothing anywhere: built-in default.
        let resolved = Config::default().resolve(&CliOverrides::default()).unwrap();
        assert_eq!(resolved.stale_after, DEFAULT_STALE_AFTER);
        assert_eq!(resolved.max_series, DEFAULT_MAX_SERIES);
        assert_eq!(resolved.grpc_listen, DEFAULT_GRPC_LISTEN.parse().unwrap());
    }

    #[test]
    fn cli_aggregate_rules_appended_after_config_rules() {
        let cfg = Config::from_yaml("aggregate_rules:\n  - \"prefix=a_,drop=x,op=sum\"\n").unwrap();
        let cli = CliOverrides {
            aggregate_rules: vec!["prefix=b_,drop=y,op=max".parse().unwrap()],
            ..Default::default()
        };
        let resolved = cfg.resolve(&cli).unwrap();
        assert_eq!(resolved.aggregate_rules.len(), 2);
        assert_eq!(resolved.aggregate_rules[0].prefix, "a_");
        assert_eq!(resolved.aggregate_rules[1].prefix, "b_");
        assert_eq!(resolved.aggregate_rules[1].op, AggregateOp::Max);
    }

    #[test]
    fn structured_rule_missing_prefix_errors() {
        // Empty prefix is rejected by to_rule().
        let cfg = Config::from_yaml("aggregate_rules:\n  - prefix: \"\"\n    op: sum\n").unwrap();
        assert!(cfg.resolve(&CliOverrides::default()).is_err());
    }
}
