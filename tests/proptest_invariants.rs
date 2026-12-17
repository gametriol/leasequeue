#![forbid(unsafe_code)]

use leasequeue::{EnqueueOutcome, LeaseQueue, ManualClock, QueueConfig};
use proptest::prelude::*;
use std::sync::Arc;
use tempfile::NamedTempFile;

#[derive(Debug, Clone)]
enum Op {
    Enqueue { key_idx: u8 },
    Claim { worker_idx: u8 },
    AdvanceClock { delta_ms: u64 },
    RequeueExpired,
    AckLastValid,
    AckStale,
    HeartbeatLastValid,
    NackLastValid,
    RecoverFromLog,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..8).prop_map(|key_idx| Op::Enqueue { key_idx }),
        (0u8..4).prop_map(|worker_idx| Op::Claim { worker_idx }),
        (1u64..1000).prop_map(|delta_ms| Op::AdvanceClock { delta_ms }),
        Just(Op::RequeueExpired),
        Just(Op::AckLastValid),
        Just(Op::AckStale),
        Just(Op::HeartbeatLastValid),
        Just(Op::NackLastValid),
        Just(Op::RecoverFromLog),
    ]
}

proptest! {
    #[test]
    fn queue_invariants_hold_across_random_histories(ops in prop::collection::vec(op_strategy(), 1..80)) {
        let tmp = NamedTempFile::new().expect("tmp");
        let log_path = tmp.path().to_path_buf();
        let clock = Arc::new(ManualClock::new(100));
        let cfg = QueueConfig {
            lease_duration_ms: 200,
            max_attempts: 3,
            base_backoff_ms: 50,
            max_backoff_ms: 400,
        };

        let mut q = LeaseQueue::with_log(Arc::clone(&clock), cfg.clone(), &log_path).expect("init");
        let mut expected_total_jobs: usize = 0;
        let mut active_leases: Vec<(u64, u64)> = Vec::new();
        let mut stale_leases: Vec<(u64, u64)> = Vec::new();

        for op in ops {
            match op {
                Op::Enqueue { key_idx } => {
                    let key = format!("k-{key_idx}");
                    if let EnqueueOutcome::Enqueued { .. } = q.enqueue("p", key).expect("enq") {
                        expected_total_jobs += 1;
                    }
                }
                Op::Claim { worker_idx } => {
                    if let Some(c) = q.claim(format!("w-{worker_idx}")).expect("claim") {
                        // Any previous token for this job is now stale
                        for &(jid, tok) in &active_leases {
                            if jid == c.job_id {
                                stale_leases.push((jid, tok));
                            }
                        }
                        active_leases.retain(|&(jid, _)| jid != c.job_id);
                        active_leases.push((c.job_id, c.lease_token));
                    }
                }
                Op::AdvanceClock { delta_ms } => {
                    clock.advance(delta_ms);
                }
                Op::RequeueExpired => {
                    let _ = q.requeue_expired().expect("requeue");
                }
                Op::AckLastValid => {
                    if let Some((jid, tok)) = active_leases.pop() {
                        let _ = q.ack(jid, tok);
                        stale_leases.push((jid, tok));
                    }
                }
                Op::AckStale => {
                    if let Some(&(jid, tok)) = stale_leases.last() {
                        prop_assert!(q.ack(jid, tok).is_err());
                    }
                }
                Op::HeartbeatLastValid => {
                    if let Some(&(jid, tok)) = active_leases.last() {
                        let _ = q.heartbeat(jid, tok);
                    }
                }
                Op::NackLastValid => {
                    if let Some((jid, tok)) = active_leases.pop() {
                        let _ = q.nack(jid, tok, "prop-nack");
                        stale_leases.push((jid, tok));
                    }
                }
                Op::RecoverFromLog => {
                    q = LeaseQueue::recover(&log_path, Arc::clone(&clock), cfg.clone()).expect("recover");
                }
            }

            let cnt = q.counts().expect("counts");
            let total = cnt.ready + cnt.in_flight + cnt.completed + cnt.dead_letter;
            prop_assert_eq!(total, expected_total_jobs);
            prop_assert_eq!(cnt.idempotency_keys, expected_total_jobs);
        }
    }
}
