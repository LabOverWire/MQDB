// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

pub(crate) const BROKER_DEFAULT_LEVEL: LevelFilter = LevelFilter::WARN;
pub(crate) const COMMAND_DEFAULT_LEVEL: LevelFilter = LevelFilter::ERROR;

pub(crate) fn env_filter(default_level: LevelFilter) -> EnvFilter {
    filter_from(
        default_level,
        &std::env::var("RUST_LOG").unwrap_or_default(),
    )
}

fn filter_from(default_level: LevelFilter, rust_log: &str) -> EnvFilter {
    EnvFilter::builder()
        .with_default_directive(default_level.into())
        .parse_lossy(rust_log)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn max_level(default_level: LevelFilter, rust_log: &str) -> Option<LevelFilter> {
        filter_from(default_level, rust_log).max_level_hint()
    }

    #[test]
    fn broker_defaults_to_warn_without_rust_log() {
        assert_eq!(max_level(BROKER_DEFAULT_LEVEL, ""), Some(LevelFilter::WARN));
    }

    #[test]
    fn command_defaults_to_error_without_rust_log() {
        assert_eq!(
            max_level(COMMAND_DEFAULT_LEVEL, ""),
            Some(LevelFilter::ERROR)
        );
    }

    #[test]
    fn rust_log_overrides_broker_default_in_both_directions() {
        assert_eq!(
            max_level(BROKER_DEFAULT_LEVEL, "error"),
            Some(LevelFilter::ERROR)
        );
        assert_eq!(
            max_level(BROKER_DEFAULT_LEVEL, "debug"),
            Some(LevelFilter::DEBUG)
        );
    }

    #[test]
    fn rust_log_target_directive_replaces_default() {
        assert_eq!(
            max_level(BROKER_DEFAULT_LEVEL, "mqdb=info"),
            Some(LevelFilter::INFO)
        );
        let filter = filter_from(BROKER_DEFAULT_LEVEL, "mqdb=info").to_string();
        assert_eq!(filter, "mqdb=info");
    }

    #[test]
    fn invalid_rust_log_falls_back_to_default() {
        assert_eq!(
            max_level(BROKER_DEFAULT_LEVEL, "=="),
            Some(LevelFilter::WARN)
        );
    }
}
