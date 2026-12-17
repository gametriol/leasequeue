# Challenge 01: Stale Worker Ack Completes Newer Owner's Lease

## Problem Statement
When a worker's lease expires and the job is reclaimed by a new worker with a higher `lease_token`, the stalled original worker may still send a delayed `ack(job_id, lease_token)`.

## Symptoms
A delayed `ack()` carrying an older `lease_token` succeeds and marks the job `Completed`, cutting short the active lease held by the newer owner.

## Requirements
- Enforce monotonic fencing-token validation on `ack()` so any `lease_token` other than the currently active `InFlight` token is rejected with `QueueError::StaleLeaseToken`.
