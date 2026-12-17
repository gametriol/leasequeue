#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::clock::Clock;
use crate::error::QueueError;
use crate::persistence::{LogEvent, append_event, read_events};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueueConfig {
    pub lease_duration_ms: u64,
    pub max_attempts: u32,
    pub base_backoff_ms: u64,
    pub max_backoff_ms: u64,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            lease_duration_ms: 5_000,
            max_attempts: 3,
            base_backoff_ms: 100,
            max_backoff_ms: 10_000,
        }
    }
}

impl QueueConfig {
    pub fn validate(&self) -> Result<(), QueueError> {
        if self.lease_duration_ms == 0 {
            return Err(QueueError::InvalidConfig("lease_duration_ms must be > 0"));
        }
        if self.max_attempts == 0 {
            return Err(QueueError::InvalidConfig("max_attempts must be > 0"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum JobState {
    Ready {
        available_at_ms: u64,
    },
    InFlight {
        worker_id: String,
        lease_token: u64,
        deadline_ms: u64,
    },
    Completed {
        completed_at_ms: u64,
    },
    DeadLetter {
        reason: String,
        dead_at_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobRecord {
    pub id: u64,
    pub payload: String,
    pub idempotency_key: String,
    pub attempts: u32,
    pub state: JobState,
    pub dlq_drained: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnqueueOutcome {
    Enqueued { job_id: u64 },
    Duplicate { job_id: u64, state: JobState },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedJob {
    pub job_id: u64,
    pub payload: String,
    pub lease_token: u64,
    pub deadline_ms: u64,
    pub attempts: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueueCounts {
    pub ready: usize,
    pub in_flight: usize,
    pub completed: usize,
    pub dead_letter: usize,
    pub idempotency_keys: usize,
}

struct InnerState {
    next_job_id: u64,
    next_lease_token: u64,
    jobs: BTreeMap<u64, JobRecord>,
    idempotency_index: HashMap<String, u64>,
    log_path: Option<PathBuf>,
}

pub struct LeaseQueue<C: Clock> {
    clock: Arc<C>,
    config: QueueConfig,
    inner: Mutex<InnerState>,
}

impl<C: Clock> LeaseQueue<C> {
    pub fn new(clock: Arc<C>, config: QueueConfig) -> Result<Self, QueueError> {
        config.validate()?;
        Ok(Self {
            clock,
            config,
            inner: Mutex::new(InnerState {
                next_job_id: 1,
                next_lease_token: 1,
                jobs: BTreeMap::new(),
                idempotency_index: HashMap::new(),
                log_path: None,
            }),
        })
    }

    pub fn with_log(
        clock: Arc<C>,
        config: QueueConfig,
        log_path: impl AsRef<Path>,
    ) -> Result<Self, QueueError> {
        let q = Self::new(clock, config)?;
        {
            let mut guard = q
                .inner
                .lock()
                .map_err(|_| QueueError::InvalidState {
                    job_id: 0,
                    expected: "unpoisoned mutex",
                })?;
            guard.log_path = Some(log_path.as_ref().to_path_buf());
        }
        Ok(q)
    }

    pub fn recover(
        path: impl AsRef<Path>,
        clock: Arc<C>,
        config: QueueConfig,
    ) -> Result<Self, QueueError> {
        let log_path = path.as_ref().to_path_buf();
        let events = read_events(&log_path)?;
        let q = Self::with_log(clock, config, &log_path)?;
        let mut guard = q
            .inner
            .lock()
            .map_err(|_| QueueError::InvalidState {
                job_id: 0,
                expected: "unpoisoned mutex",
            })?;

        for ev in events {
            match ev {
                LogEvent::Snapshot {
                    next_job_id,
                    next_lease_token,
                    jobs,
                } => {
                    guard.next_job_id = next_job_id;
                    guard.next_lease_token = next_lease_token;
                    guard.jobs.clear();
                    guard.idempotency_index.clear();
                    for job in jobs {
                        guard
                            .idempotency_index
                            .insert(job.idempotency_key.clone(), job.id);
                        guard.jobs.insert(job.id, job);
                    }
                }
                LogEvent::JobUpdated(job) => {
                    if job.id >= guard.next_job_id {
                        guard.next_job_id = job.id + 1;
                    }
                    if let JobState::InFlight { lease_token, .. } = job.state {
                        if lease_token >= guard.next_lease_token {
                            guard.next_lease_token = lease_token + 1;
                        }
                    }
                    guard
                        .idempotency_index
                        .insert(job.idempotency_key.clone(), job.id);
                    guard.jobs.insert(job.id, job);
                }
                LogEvent::DlqDrained { job_ids } => {
                    for id in job_ids {
                        if let Some(job) = guard.jobs.get_mut(&id) {
                            job.dlq_drained = true;
                        }
                    }
                }
            }
        }
        drop(guard);
        Ok(q)
    }

    fn compute_backoff_ms(&self, attempts: u32) -> u64 {
        let shift = attempts.saturating_sub(1).min(20);
        let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        self.config
            .base_backoff_ms
            .saturating_mul(factor)
            .min(self.config.max_backoff_ms)
    }

    fn lock_inner(&self) -> Result<std::sync::MutexGuard<'_, InnerState>, QueueError> {
        self.inner.lock().map_err(|_| QueueError::InvalidState {
            job_id: 0,
            expected: "unpoisoned mutex",
        })
    }

    fn persist_job(guard: &InnerState, job: &JobRecord) -> Result<(), QueueError> {
        if let Some(path) = &guard.log_path {
            append_event(path, &LogEvent::JobUpdated(job.clone()))?;
        }
        Ok(())
    }

    pub fn enqueue(
        &self,
        payload: impl Into<String>,
        idempotency_key: impl Into<String>,
    ) -> Result<EnqueueOutcome, QueueError> {
        let key = idempotency_key.into();
        if key.is_empty() {
            return Err(QueueError::InvalidInput("idempotency_key cannot be empty"));
        }
        let now = self.clock.now_ms();
        let mut guard = self.lock_inner()?;

        if let Some(&existing_id) = guard.idempotency_index.get(&key) {
            if let Some(existing) = guard.jobs.get(&existing_id) {
                return Ok(EnqueueOutcome::Duplicate {
                    job_id: existing.id,
                    state: existing.state.clone(),
                });
            }
        }

        let job_id = guard.next_job_id;
        guard.next_job_id += 1;

        let record = JobRecord {
            id: job_id,
            payload: payload.into(),
            idempotency_key: key.clone(),
            attempts: 0,
            state: JobState::Ready {
                available_at_ms: now,
            },
            dlq_drained: false,
        };
        Self::persist_job(&guard, &record)?;
        guard.idempotency_index.insert(key, job_id);
        guard.jobs.insert(job_id, record);
        Ok(EnqueueOutcome::Enqueued { job_id })
    }

    pub fn claim(&self, worker_id: impl Into<String>) -> Result<Option<ClaimedJob>, QueueError> {
        let worker = worker_id.into();
        if worker.is_empty() {
            return Err(QueueError::InvalidInput("worker_id cannot be empty"));
        }
        let now = self.clock.now_ms();
        let mut guard = self.lock_inner()?;

        let target_id = guard
            .jobs
            .iter()
            .find_map(|(&id, job)| match job.state {
                JobState::Ready { available_at_ms } if available_at_ms <= now => Some(id),
                _ => None,
            });

        let Some(job_id) = target_id else {
            return Ok(None);
        };

        let lease_token = guard.next_lease_token;
        guard.next_lease_token += 1;
        let deadline_ms = now.saturating_add(self.config.lease_duration_ms);

        let updated_clone = {
            let job = guard
                .jobs
                .get_mut(&job_id)
                .ok_or(QueueError::JobNotFound(job_id))?;
            job.state = JobState::InFlight {
                worker_id: worker,
                lease_token,
                deadline_ms,
            };
            job.clone()
        };

        Self::persist_job(&guard, &updated_clone)?;
        Ok(Some(ClaimedJob {
            job_id,
            payload: updated_clone.payload,
            lease_token,
            deadline_ms,
            attempts: updated_clone.attempts,
        }))
    }

    pub fn heartbeat(&self, job_id: u64, lease_token: u64) -> Result<u64, QueueError> {
        let now = self.clock.now_ms();
        let mut guard = self.lock_inner()?;
        let new_deadline = now.saturating_add(self.config.lease_duration_ms);

        let updated_clone = {
            let job = guard
                .jobs
                .get_mut(&job_id)
                .ok_or(QueueError::JobNotFound(job_id))?;
            match &mut job.state {
                JobState::InFlight {
                    lease_token: current_tok,
                    deadline_ms,
                    ..
                } => {
                    if *current_tok != lease_token {
                        return Err(QueueError::StaleLeaseToken {
                            job_id,
                            expected: *current_tok,
                            got: lease_token,
                        });
                    }
                    *deadline_ms = new_deadline;
                }
                _ => {
                    return Err(QueueError::InvalidState {
                        job_id,
                        expected: "InFlight",
                    });
                }
            }
            job.clone()
        };

        Self::persist_job(&guard, &updated_clone)?;
        Ok(new_deadline)
    }

    pub fn ack(&self, job_id: u64, lease_token: u64) -> Result<(), QueueError> {
        let now = self.clock.now_ms();
        let mut guard = self.lock_inner()?;

        let updated_clone = {
            let job = guard
                .jobs
                .get_mut(&job_id)
                .ok_or(QueueError::JobNotFound(job_id))?;
            match &job.state {
                JobState::InFlight {
                    lease_token: current_tok,
                    ..
                } => {
                    if *current_tok != lease_token {
                        return Err(QueueError::StaleLeaseToken {
                            job_id,
                            expected: *current_tok,
                            got: lease_token,
                        });
                    }
                }
                _ => {
                    return Err(QueueError::InvalidState {
                        job_id,
                        expected: "InFlight",
                    });
                }
            }
            job.state = JobState::Completed {
                completed_at_ms: now,
            };
            job.clone()
        };

        Self::persist_job(&guard, &updated_clone)?;
        Ok(())
    }

    pub fn nack(
        &self,
        job_id: u64,
        lease_token: u64,
        reason: impl Into<String>,
    ) -> Result<JobState, QueueError> {
        let now = self.clock.now_ms();
        let reason_str = reason.into();
        let mut guard = self.lock_inner()?;

        let existing_attempts = {
            let job = guard.jobs.get(&job_id).ok_or(QueueError::JobNotFound(job_id))?;
            match &job.state {
                JobState::InFlight {
                    lease_token: current_tok,
                    ..
                } => {
                    if *current_tok != lease_token {
                        return Err(QueueError::StaleLeaseToken {
                            job_id,
                            expected: *current_tok,
                            got: lease_token,
                        });
                    }
                }
                _ => {
                    return Err(QueueError::InvalidState {
                        job_id,
                        expected: "InFlight",
                    });
                }
            }
            job.attempts
        };

        let next_attempts = existing_attempts.saturating_add(1);
        let new_state = if next_attempts >= self.config.max_attempts {
            JobState::DeadLetter {
                reason: reason_str,
                dead_at_ms: now,
            }
        } else {
            let backoff = self.compute_backoff_ms(next_attempts);
            JobState::Ready {
                available_at_ms: now.saturating_add(backoff),
            }
        };

        let updated_clone = {
            let job = guard
                .jobs
                .get_mut(&job_id)
                .ok_or(QueueError::JobNotFound(job_id))?;
            job.attempts = next_attempts;
            job.state = new_state.clone();
            job.clone()
        };

        Self::persist_job(&guard, &updated_clone)?;
        Ok(new_state)
    }

    pub fn requeue_expired(&self) -> Result<usize, QueueError> {
        let now = self.clock.now_ms();
        let mut guard = self.lock_inner()?;

        let expired: Vec<(u64, u32)> = guard
            .jobs
            .iter()
            .filter_map(|(&id, job)| match job.state {
                JobState::InFlight { deadline_ms, .. } if now >= deadline_ms => {
                    Some((id, job.attempts))
                }
                _ => None,
            })
            .collect();

        let mut changed = 0usize;
        for (job_id, prev_attempts) in expired {
            let next_attempts = prev_attempts.saturating_add(1);
            let new_state = if next_attempts >= self.config.max_attempts {
                JobState::DeadLetter {
                    reason: "lease expired max_attempts".to_string(),
                    dead_at_ms: now,
                }
            } else {
                let backoff = self.compute_backoff_ms(next_attempts);
                JobState::Ready {
                    available_at_ms: now.saturating_add(backoff),
                }
            };

            let updated_clone = {
                let job = guard
                    .jobs
                    .get_mut(&job_id)
                    .ok_or(QueueError::JobNotFound(job_id))?;
                job.attempts = next_attempts;
                job.state = new_state;
                job.clone()
            };
            Self::persist_job(&guard, &updated_clone)?;
            changed += 1;
        }
        Ok(changed)
    }

    pub fn drain_dlq(&self) -> Result<Vec<JobRecord>, QueueError> {
        let mut guard = self.lock_inner()?;
        let mut drained = Vec::new();
        let mut drained_ids = Vec::new();

        for job in guard.jobs.values_mut() {
            if matches!(job.state, JobState::DeadLetter { .. }) && !job.dlq_drained {
                job.dlq_drained = true;
                drained_ids.push(job.id);
                drained.push(job.clone());
            }
        }

        if !drained_ids.is_empty() {
            if let Some(path) = &guard.log_path {
                append_event(path, &LogEvent::DlqDrained { job_ids: drained_ids })?;
            }
        }
        Ok(drained)
    }

    pub fn snapshot(&self, path: impl AsRef<Path>) -> Result<(), QueueError> {
        let guard = self.lock_inner()?;
        let jobs: Vec<JobRecord> = guard.jobs.values().cloned().collect();
        append_event(
            path.as_ref(),
            &LogEvent::Snapshot {
                next_job_id: guard.next_job_id,
                next_lease_token: guard.next_lease_token,
                jobs,
            },
        )
    }

    pub fn get_job(&self, job_id: u64) -> Result<Option<JobRecord>, QueueError> {
        let guard = self.lock_inner()?;
        Ok(guard.jobs.get(&job_id).cloned())
    }

    pub fn counts(&self) -> Result<QueueCounts, QueueError> {
        let guard = self.lock_inner()?;
        let mut c = QueueCounts {
            idempotency_keys: guard.idempotency_index.len(),
            ..QueueCounts::default()
        };
        for job in guard.jobs.values() {
            match job.state {
                JobState::Ready { .. } => c.ready += 1,
                JobState::InFlight { .. } => c.in_flight += 1,
                JobState::Completed { .. } => c.completed += 1,
                JobState::DeadLetter { .. } => c.dead_letter += 1,
            }
        }
        Ok(c)
    }
}
