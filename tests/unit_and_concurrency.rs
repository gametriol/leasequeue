#![forbid(unsafe_code)]

use leasequeue::{
    EnqueueOutcome, JobState, LeaseQueue, ManualClock, QueueConfig, QueueError,
};
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::NamedTempFile;

#[test]
fn fencing_token_prevents_stale_ack_and_heartbeat() {
    let clock = Arc::new(ManualClock::new(1000));
    let q = LeaseQueue::new(
        Arc::clone(&clock),
        QueueConfig {
            lease_duration_ms: 100,
            max_attempts: 3,
            base_backoff_ms: 10,
            max_backoff_ms: 100,
        },
    )
    .expect("valid config");

    let EnqueueOutcome::Enqueued { job_id } = q.enqueue("payload", "idem-1").expect("enqueue")
    else {
        panic!("expected Enqueued");
    };

    let c1 = q.claim("worker-a").expect("claim").expect("job");
    assert_eq!(c1.lease_token, 1);

    clock.advance(100);
    assert_eq!(q.requeue_expired().expect("requeue"), 1);

    clock.advance(10);
    let c2 = q.claim("worker-a").expect("claim 2").expect("job 2");
    assert_eq!(c2.lease_token, 2);

    // Same worker_id ("worker-a") with stale lease_token=1 MUST fail!
    assert!(matches!(
        q.ack(job_id, c1.lease_token),
        Err(QueueError::StaleLeaseToken { .. })
    ));
    assert!(matches!(
        q.heartbeat(job_id, c1.lease_token),
        Err(QueueError::StaleLeaseToken { .. })
    ));

    // Fresh lease_token=2 succeeds
    q.ack(job_id, c2.lease_token).expect("fresh ack");
}

#[test]
fn exponential_backoff_and_dlq_idempotency_recovery() {
    let tmp = NamedTempFile::new().expect("temp file");
    let log_path = tmp.path().to_path_buf();
    let clock = Arc::new(ManualClock::new(0));
    let cfg = QueueConfig {
        lease_duration_ms: 50,
        max_attempts: 2,
        base_backoff_ms: 100,
        max_backoff_ms: 1000,
    };

    {
        let q = LeaseQueue::with_log(Arc::clone(&clock), cfg.clone(), &log_path).expect("init");
        q.enqueue("work", "k-dlq").expect("enq");

        let c1 = q.claim("w1").expect("c1").expect("job");
        let s1 = q.nack(c1.job_id, c1.lease_token, "fail-1").expect("nack1");
        assert!(matches!(s1, JobState::Ready { available_at_ms: 100 }));

        // Before backoff elapses, claim returns None
        assert!(q.claim("w1").expect("too early").is_none());

        clock.advance(100);
        let c2 = q.claim("w1").expect("c2").expect("job2");
        let s2 = q.nack(c2.job_id, c2.lease_token, "fail-2").expect("nack2");
        assert!(matches!(s2, JobState::DeadLetter { .. }));

        let dlq = q.drain_dlq().expect("drain");
        assert_eq!(dlq.len(), 1);
    }

    // Recover after crash & verify DeadLetter + idempotency retention
    let recovered = LeaseQueue::recover(&log_path, Arc::clone(&clock), cfg).expect("recover");
    let dup = recovered.enqueue("work", "k-dlq").expect("dup check");
    assert!(matches!(
        dup,
        EnqueueOutcome::Duplicate {
            state: JobState::DeadLetter { .. },
            ..
        }
    ));
    assert!(recovered.drain_dlq().expect("drain 2").is_empty());
}

#[test]
fn multithreaded_claim_never_double_leases() {
    let clock = Arc::new(ManualClock::new(0));
    let q = Arc::new(LeaseQueue::new(Arc::clone(&clock), QueueConfig::default()).expect("q"));

    const NUM_JOBS: usize = 64;
    for i in 0..NUM_JOBS {
        q.enqueue(format!("p-{i}"), format!("k-{i}")).expect("enq");
    }

    const WORKERS: usize = 8;
    let barrier = Arc::new(Barrier::new(WORKERS));
    let claimed_ids: Vec<Vec<u64>> = thread::scope(|s| {
        let mut handles = Vec::with_capacity(WORKERS);
        for w in 0..WORKERS {
            let q_ref = Arc::clone(&q);
            let b_ref = Arc::clone(&barrier);
            handles.push(s.spawn(move || {
                b_ref.wait();
                let mut mine = Vec::new();
                while let Some(job) = q_ref.claim(format!("worker-{w}")).expect("claim") {
                    mine.push(job.job_id);
                    q_ref.ack(job.job_id, job.lease_token).expect("ack");
                }
                mine
            }));
        }
        handles.into_iter().map(|h| h.join().expect("join")).collect()
    });

    let mut all_ids: Vec<u64> = claimed_ids.into_iter().flatten().collect();
    all_ids.sort_unstable();
    all_ids.dedup();
    assert_eq!(all_ids.len(), NUM_JOBS);
}
