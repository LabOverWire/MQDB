// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::path::{Path, PathBuf};

use crate::cli_types::{DevBaselineAction, DevBenchScenario};

fn scenario_name(scenario: &DevBenchScenario) -> &'static str {
    match scenario {
        DevBenchScenario::Pubsub { .. } => "pubsub",
        DevBenchScenario::Db { .. } => "db",
    }
}

fn bench_command(flag: &str, path: &Path, scenario: &str) -> String {
    format!("mqdb dev bench {flag} {} {scenario}", path.display())
}

pub(crate) fn cmd_dev_baseline(
    action: DevBaselineAction,
) -> Result<(), Box<dyn std::error::Error>> {
    let baselines_dir = PathBuf::from(".claude/benchmarks/baselines");

    match action {
        DevBaselineAction::Save { name, scenario } => {
            std::fs::create_dir_all(&baselines_dir)?;

            let scenario_name = scenario_name(&scenario);
            let path = baselines_dir.join(format!("{scenario_name}_{name}.json"));

            println!("To save baseline, first run benchmark with --output:");
            println!("  {}", bench_command("--output", &path, scenario_name));
        }
        DevBaselineAction::List => {
            if !baselines_dir.exists() {
                println!("No baselines saved yet.");
                println!("Create with: mqdb dev baseline save <name> pubsub|db");
                return Ok(());
            }

            println!("Saved baselines:");
            for entry in std::fs::read_dir(&baselines_dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.extension().is_some_and(|e| e == "json")
                    && let Some(name) = path.file_stem()
                {
                    println!("  {}", name.to_string_lossy());
                }
            }
        }
        DevBaselineAction::Compare { name, scenario } => {
            let scenario_name = scenario_name(&scenario);
            let path = baselines_dir.join(format!("{scenario_name}_{name}.json"));

            if !path.exists() {
                return Err(format!("Baseline not found: {}", path.display()).into());
            }

            println!("To compare against baseline, run benchmark with --baseline:");
            println!("  {}", bench_command("--baseline", &path, scenario_name));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::bench_command;
    use crate::cli_types::Cli;
    use clap::Parser;
    use std::path::Path;

    #[test]
    fn the_printed_bench_commands_parse() {
        let path = Path::new(".claude/benchmarks/baselines/db_v1.json");
        for flag in ["--output", "--baseline"] {
            for scenario in ["pubsub", "db"] {
                let command = bench_command(flag, path, scenario);
                let parsed = Cli::try_parse_from(command.split_whitespace());
                assert!(parsed.is_ok(), "{command}: {:?}", parsed.err());
            }
        }
    }
}
