// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

mod baseline;
mod db;
mod helpers;
mod profiling;
mod runners;

use std::path::PathBuf;
use std::process::Child;
use std::time::Duration;

use crate::cli_types::{ConnectionArgs, DevBenchScenario};

pub(crate) use baseline::cmd_dev_baseline;
use db::{BenchOp, run_db_benchmark};
use helpers::{broker_listening, start_agent_for_bench, wait_for_broker_ready};
pub(crate) use profiling::{ProfileRun, cmd_dev_profile};
use runners::{
    PubsubRun, TIMESTAMP_BYTES, compare_with_baseline, print_bench_result, run_pubsub_benchmark,
};

#[derive(serde::Serialize, serde::Deserialize)]
struct DevBenchResult {
    scenario: String,
    timestamp: String,
    throughput: f64,
    latency_p50_us: u64,
    latency_p95_us: u64,
    latency_p99_us: u64,
    #[serde(default)]
    completed: u64,
    #[serde(default)]
    errors: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_error: Option<String>,
    config: serde_json::Value,
}

pub(crate) async fn cmd_dev_bench(
    scenario: DevBenchScenario,
    output: Option<PathBuf>,
    baseline: Option<PathBuf>,
    db: &str,
    port: u16,
) -> Result<(), Box<dyn std::error::Error>> {
    let run = bench_run(&scenario)?;
    let exe = std::env::current_exe()?;
    let conn = ConnectionArgs {
        broker: format!("127.0.0.1:{port}"),
        user: Some(crate::commands::dev::DEV_ADMIN_USER.to_string()),
        pass: Some(crate::commands::dev::DEV_ADMIN_PASS.to_string()),
        timeout: 30,
        insecure: false,
    };

    let agent = if broker_listening(port) {
        None
    } else {
        crate::commands::dev::refuse_db_in_use(db)?;
        println!("Starting agent for benchmark on port {port}...");
        let agent = start_agent_for_bench(&exe, db, port)?;
        println!("Agent started with PID: {}", agent.id());
        tokio::time::sleep(Duration::from_secs(2)).await;
        Some(agent)
    };

    let outcome = bench_and_report(&conn, run, output, baseline).await;
    match (outcome, agent) {
        (Err(e), Some(agent)) => Err(match stop_started_agent(agent) {
            Ok(()) => e,
            Err(stop) => format!("{e}; {stop}").into(),
        }),
        (outcome, _) => outcome,
    }
}

fn stop_started_agent(mut agent: Child) -> Result<(), String> {
    let pid = agent.id();
    println!("Stopping the agent started for this benchmark (PID {pid})...");
    agent
        .kill()
        .and_then(|()| agent.wait().map(drop))
        .map_err(|e| format!("could not stop the bench agent (pid {pid}): {e}"))
}

enum BenchRun {
    Pubsub(PubsubRun),
    Db {
        operations: u64,
        concurrency: u64,
        op: BenchOp,
    },
}

fn bench_run(scenario: &DevBenchScenario) -> Result<BenchRun, String> {
    match scenario {
        DevBenchScenario::Pubsub { size, .. } if *size < TIMESTAMP_BYTES => Err(format!(
            "--size must be at least {TIMESTAMP_BYTES} bytes, got {size}"
        )),
        DevBenchScenario::Pubsub {
            publishers,
            subscribers,
            duration,
            size,
            qos,
        } => Ok(BenchRun::Pubsub(PubsubRun {
            publishers: *publishers,
            subscribers: *subscribers,
            duration: *duration,
            size: *size,
            qos: mqtt5::QoS::from(*qos),
        })),
        DevBenchScenario::Db {
            operations,
            concurrency,
            op,
        } => Ok(BenchRun::Db {
            operations: *operations,
            concurrency: *concurrency,
            op: BenchOp::for_dev_bench(*op)?,
        }),
    }
}

async fn bench_and_report(
    conn: &ConnectionArgs,
    run: BenchRun,
    output: Option<PathBuf>,
    baseline: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    wait_for_broker_ready(conn, 30).await?;

    let result = match run {
        BenchRun::Pubsub(pubsub) => run_pubsub_benchmark(conn, &pubsub).await?,
        BenchRun::Db {
            operations,
            concurrency,
            op,
        } => run_db_benchmark(conn, operations, concurrency, op).await?,
    };

    print_bench_result(&result);

    if let Some(baseline_path) = baseline {
        compare_with_baseline(&result, &baseline_path)?;
    }

    if let Some(output_path) = output {
        let json = serde_json::to_string_pretty(&result)?;
        std::fs::write(&output_path, json)?;
        println!("\nResults saved to: {}", output_path.display());
    }

    Ok(())
}
