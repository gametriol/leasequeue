# leasequeue

A deterministic, zero-`unsafe` (`#![forbid(unsafe_code)]`) leased job queue in **Rust (edition 2024, pinned to Rust 1.100.1)** featuring monotonic `lease_token` fencing, injectable `Clock` exponential backoff, JSON-lines crash recovery, `proptest` state-machine verification, and a `cargo-chef` offline Docker build.

---

## Job State Machine & Fencing Contract

```
                   claim() [lease_token++]
  Ready ────────────────────────────────────► InFlight { worker_id, lease_token, deadline }
    ▲                                           │            │               │
    │                                     ack() │     nack() │               │ requeue_expired()
    │  backoff < max_attempts                   ▼            │               │
    └─────────────────────────────────────── Completed       ▼               ▼
                                                     (attempts >= max_attempts)
                                                             │
                                                             ▼
                                                         DeadLetter { reason }
```

- **Fencing Tokens**: Every `claim()` issues a strictly increasing `lease_token`. `ack()` and `heartbeat()` require both `job_id` and the current `lease_token`, rejecting stale workers after lease expiration (`QueueError::StaleLeaseToken`).
- **Persistence & Recovery**: Operations append `LogEvent` JSON-lines to disk (`sync_data()`). `LeaseQueue::recover()` replays snapshots, job updates, and `DlqDrained` markers while preserving `attempts`, `next_lease_token`, and `idempotency_key` deduplication for `DeadLetter` jobs.
- **No `unsafe` & No Sleeps**: Enforces `#![forbid(unsafe_code)]`, typed `QueueError` returns (no `.unwrap()`/`.expect()` in library code), and deterministic `ManualClock` time control.

---

## Project Layout

```
leasequeue/
├── rust-toolchain.toml          # Pinned to 1.100.1 (rustfmt, clippy)
├── Cargo.toml                   # edition = "2024", clap, serde, serde_json, proptest
├── src/
│   ├── lib.rs                   # #![forbid(unsafe_code)] public exports
│   ├── clock.rs                 # Clock trait, SystemClock, ManualClock
│   ├── error.rs                 # Typed QueueError enum
│   ├── persistence.rs           # Append-only JSON-lines LogEvent persistence
│   ├── queue.rs                 # LeaseQueue state machine, backoff, DLQ, recovery
│   └── bin/leasequeue_verify.rs # Deterministic JSON invariant verifier CLI
├── tests/
│   ├── unit_and_concurrency.rs  # Fencing, DLQ recovery, std::thread::scope + Barrier
│   └── proptest_invariants.rs   # Random operation sequences & conservation invariants
├── challenges/
│   ├── challenge_01_fencing_token_ack/
│   └── challenge_02_idempotency_dlq_recovery/
├── verifier/check_challenges.sh # Isolated temp-dir challenge verifier
├── Dockerfile                   # rust:1.100.1-trixie + cargo-chef + non-root user
└── .github/workflows/ci.yml
```

---

## Building & Running

> **First-time lockfile setup** (if `Cargo.lock` is not yet generated):
> ```bash
> cargo generate-lockfile
> ```

```bash
# 1. Format & Clippy checks
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings

# 2. Run unit, concurrency, and proptest state-machine suites
cargo test --locked
# Or with cargo-nextest:
cargo nextest run --locked

# 3. Run deterministic CLI invariant verifier
cargo run --locked --bin leasequeue-verify -- --jobs 50

# 4. Verify both challenge bundles
chmod +x verifier/check_challenges.sh
./verifier/check_challenges.sh

# 5. Build & run offline inside Docker (--network none)
docker build -t leasequeue:latest .
docker run --rm --network none leasequeue:latest
```
