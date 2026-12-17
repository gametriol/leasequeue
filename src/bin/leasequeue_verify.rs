#![forbid(unsafe_code)]

use clap::Parser;
use leasequeue::{EnqueueOutcome, JobState, LeaseQueue, ManualClock, QueueConfig};
use serde::Serialize;
use std::process::ExitCode;
use std::sync::Arc;

#[derive(Parser)]
#[command(name = "leasequeue-verify", about = "Deterministic invariant verifier for leasequeue")]
struct Cli {
    #[arg(long, default_value_t = 50)]
    jobs: usize,
}

#[derive(Serialize)]
struct VerifySummary {
    overall_passed: bool,
    checks: Vec<CheckResult>,
}

#[derive(Serialize)]
struct CheckResult {
    name: &'static str,
    passed: bool,
    detail: String,
}

fn run_checks(num_jobs: usize) -> VerifySummary {
    let mut checks = Vec::new();

    // Check 1: Fencing token rejects stale worker ack
    let c1 = Arc::new(ManualClock::new(1_000));
    let q1 = match LeaseQueue::new(
        Arc::clone(&c1),
        QueueConfig {
            lease_duration_ms: 100,
            max_attempts: 3,
            base_backoff_ms: 10,
            max_backoff_ms: 100,
        },
    ) {
        Ok(q) => q,
        Err(e) => {
            return VerifySummary {
                overall_passed: false,
                checks: vec![CheckResult {
                    name: "init",
                    passed: false,
                    detail: e.to_string(),
                }],
            };
        }
    };

    let mut fencing_ok = false;
    if let Ok(EnqueueOutcome::Enqueued { job_id }) = q1.enqueue("task", "k1") {
        if let Ok(Some(claim1)) = q1.claim("w1") {
            c1.advance(150);
            if q1.requeue_expired().is_ok() {
                c1.advance(50);
                if let Ok(Some(claim2)) = q1.claim("w2") {
                    let stale_ack = q1.ack(job_id, claim1.lease_token);
                    let fresh_ack = q1.ack(job_id, claim2.lease_token);
                    fencing_ok = claim2.lease_token > claim1.lease_token
                        && stale_ack.is_err()
                        && fresh_ack.is_ok();
                }
            }
        }
    }
    checks.push(CheckResult {
        name: "fencing_token_isolation",
        passed: fencing_ok,
        detail: if fencing_ok {
            "stale lease_token rejected; newer lease_token accepted".to_string()
        } else {
            "fencing token check failed".to_string()
        },
    });

    // Check 2: Conservation of jobs across Ready/InFlight/Completed/DeadLetter
    let c2 = Arc::new(ManualClock::new(0));
    let mut conservation_ok = false;
    if let Ok(q2) = LeaseQueue::new(Arc::clone(&c2), QueueConfig::default()) {
        for i in 0..num_jobs {
            let _ = q2.enqueue(format!("job-{i}"), format!("key-{i}"));
        }
        for i in 0..num_jobs {
            if let Ok(Some(claimed)) = q2.claim("worker") {
                if i % 3 == 0 {
                    let _ = q2.ack(claimed.job_id, claimed.lease_token);
                } else {
                    for _ in 0..3 {
                        if let Ok(JobState::DeadLetter { .. }) =
                            q2.nack(claimed.job_id, claimed.lease_token, "err")
                        {
                            break;
                        }
                        c2.advance(20_000);
                        if let Ok(Some(re)) = q2.claim("worker") {
                            let _ = q2.ack(re.job_id, re.lease_token);
                            break;
                        }
                    }
                }
            }
        }
        if let Ok(cnt) = q2.counts() {
            let total = cnt.ready + cnt.in_flight + cnt.completed + cnt.dead_letter;
            conservation_ok = total == num_jobs;
        }
    }
    checks.push(CheckResult {
        name: "job_conservation",
        passed: conservation_ok,
        detail: format!("verified conservation across {num_jobs} jobs"),
    });

    let overall_passed = checks.iter().all(|c| c.passed);
    VerifySummary {
        overall_passed,
        checks,
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let summary = run_checks(cli.jobs);
    if let Ok(json) = serde_json::to_string_pretty(&summary) {
        println!("{json}");
    }
    if summary.overall_passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
