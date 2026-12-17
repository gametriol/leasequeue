#![forbid(unsafe_code)]

pub mod clock;
pub mod error;
pub mod persistence;
pub mod queue;

pub use clock::{Clock, ManualClock, SystemClock};
pub use error::QueueError;
pub use queue::{
    ClaimedJob, EnqueueOutcome, JobRecord, JobState, LeaseQueue, QueueConfig, QueueCounts,
};
