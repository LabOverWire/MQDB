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

fn scenario_args(scenario: &DevBenchScenario) -> Vec<String> {
    match scenario {
        DevBenchScenario::Pubsub {
            publishers,
            subscribers,
            duration,
            size,
            qos,
        } => vec![
            "pubsub".to_string(),
            "--publishers".to_string(),
            publishers.to_string(),
            "--subscribers".to_string(),
            subscribers.to_string(),
            "--duration".to_string(),
            duration.to_string(),
            "--size".to_string(),
            size.to_string(),
            "--qos".to_string(),
            qos.to_string(),
        ],
        DevBenchScenario::Db {
            operations,
            concurrency,
            op,
        } => vec![
            "db".to_string(),
            "--operations".to_string(),
            operations.to_string(),
            "--concurrency".to_string(),
            concurrency.to_string(),
            "--op".to_string(),
            op.as_str().to_string(),
        ],
    }
}

fn bench_command(flag: &str, path: &Path, scenario: &DevBenchScenario) -> Vec<String> {
    ["mqdb", "dev", "bench", flag]
        .into_iter()
        .map(str::to_string)
        .chain(std::iter::once(path.display().to_string()))
        .chain(scenario_args(scenario))
        .collect()
}

fn shell_quoted(arg: &str) -> String {
    let plain = !arg.is_empty()
        && arg
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./:=,@%+".contains(c));
    if plain {
        arg.to_string()
    } else {
        format!("'{}'", arg.replace('\'', r"'\''"))
    }
}

fn shell_line(args: &[String]) -> String {
    args.iter()
        .map(|arg| shell_quoted(arg))
        .collect::<Vec<_>>()
        .join(" ")
}

fn baseline_path(baselines_dir: &Path, scenario: &DevBenchScenario, name: &str) -> PathBuf {
    baselines_dir.join(format!("{}_{name}.json", scenario_name(scenario)))
}

pub(crate) fn cmd_dev_baseline(
    action: DevBaselineAction,
) -> Result<(), Box<dyn std::error::Error>> {
    let baselines_dir = PathBuf::from(".claude/benchmarks/baselines");

    match action {
        DevBaselineAction::Save { name, scenario } => {
            std::fs::create_dir_all(&baselines_dir)?;
            let path = baseline_path(&baselines_dir, &scenario, &name);

            println!("To save baseline, first run benchmark with --output:");
            println!(
                "  {}",
                shell_line(&bench_command("--output", &path, &scenario))
            );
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
            let path = baseline_path(&baselines_dir, &scenario, &name);

            if !path.exists() {
                return Err(format!("Baseline not found: {}", path.display()).into());
            }

            println!("To compare against baseline, run benchmark with --baseline:");
            println!(
                "  {}",
                shell_line(&bench_command("--baseline", &path, &scenario))
            );
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{baseline_path, bench_command, scenario_args, shell_line};
    use crate::cli_types::{Cli, Commands, DevAction, DevBenchScenario, DevDbOp};
    use clap::Parser;
    use std::path::{Path, PathBuf};

    fn scenarios() -> [DevBenchScenario; 2] {
        [
            DevBenchScenario::Pubsub {
                publishers: 2,
                subscribers: 3,
                duration: 7,
                size: 128,
                qos: 1,
            },
            DevBenchScenario::Db {
                operations: 50,
                concurrency: 2,
                op: DevDbOp::Get,
            },
        ]
    }

    #[test]
    fn the_printed_bench_commands_run_the_same_benchmark() {
        let dir = Path::new(".claude/benchmarks/baselines");
        for scenario in scenarios() {
            let path = baseline_path(dir, &scenario, "my v1");
            for flag in ["--output", "--baseline"] {
                let command = bench_command(flag, &path, &scenario);
                let parsed = Cli::try_parse_from(&command);
                let Ok(Cli {
                    command:
                        Commands::Dev {
                            action:
                                DevAction::Bench {
                                    scenario: parsed_scenario,
                                    output,
                                    baseline,
                                    ..
                                },
                        },
                }) = parsed
                else {
                    panic!("{command:?} does not parse as dev bench");
                };
                let given = if flag == "--output" { output } else { baseline };
                assert_eq!(given, Some(path.clone()), "{command:?}");
                assert_eq!(
                    scenario_args(&parsed_scenario),
                    scenario_args(&scenario),
                    "{command:?}"
                );
            }
        }
    }

    #[test]
    fn the_shell_line_quotes_what_the_shell_would_split() {
        let args = [
            "mqdb".to_string(),
            "--output".to_string(),
            PathBuf::from("dir/db_my v1.json").display().to_string(),
            "it's".to_string(),
        ];
        assert_eq!(
            shell_line(&args),
            r"mqdb --output 'dir/db_my v1.json' 'it'\''s'"
        );
    }
}
