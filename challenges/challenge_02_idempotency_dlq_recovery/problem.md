# Challenge 02: Dead-Letter Idempotency Lost Across Recovery

## Problem Statement
Jobs that exhaust `max_attempts` transition to `DeadLetter` and must remain deduplicated by their `idempotency_key` across process restarts.

## Symptoms
After `LeaseQueue::recover()` replays the JSON-lines persistence log, resubmitting a previously dead-lettered `idempotency_key` creates a brand-new `Ready` job and silently re-executes it.

## Requirements
- Preserve `idempotency_index` entries for `DeadLetter` jobs during `recover()` so duplicate submissions return `EnqueueOutcome::Duplicate`.
