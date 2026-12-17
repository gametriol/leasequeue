#![forbid(unsafe_code)]

use std::fmt;
use std::io;

#[derive(Debug)]
pub enum QueueError {
    InvalidConfig(&'static str),
    InvalidInput(&'static str),
    JobNotFound(u64),
    InvalidState { job_id: u64, expected: &'static str },
    StaleLeaseToken { job_id: u64, expected: u64, got: u64 },
    Io(io::Error),
    Serialization(serde_json::Error),
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid config: {msg}"),
            Self::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            Self::JobNotFound(id) => write!(f, "job {id} not found"),
            Self::InvalidState { job_id, expected } => {
                write!(f, "job {job_id} is not in expected state '{expected}'")
            }
            Self::StaleLeaseToken {
                job_id,
                expected,
                got,
            } => {
                write!(
                    f,
                    "stale lease token for job {job_id}: expected {expected}, got {got}"
                )
            }
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::Serialization(err) => write!(f, "serialization error: {err}"),
        }
    }
}

impl std::error::Error for QueueError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Serialization(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for QueueError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<serde_json::Error> for QueueError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialization(err)
    }
}
