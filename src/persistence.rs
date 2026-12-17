#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use crate::error::QueueError;
use crate::queue::JobRecord;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LogEvent {
    Snapshot {
        next_job_id: u64,
        next_lease_token: u64,
        jobs: Vec<JobRecord>,
    },
    JobUpdated(JobRecord),
    DlqDrained {
        job_ids: Vec<u64>,
    },
}

pub fn append_event(path: &Path, event: &LogEvent) -> Result<(), QueueError> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    let line = serde_json::to_string(event)?;
    writeln!(file, "{line}")?;
    file.sync_data()?;
    Ok(())
}

pub fn read_events(path: &Path) -> Result<Vec<LogEvent>, QueueError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut events = Vec::new();
    for line_res in reader.lines() {
        let line = line_res?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let ev: LogEvent = serde_json::from_str(trimmed)?;
        events.push(ev);
    }
    Ok(events)
}
