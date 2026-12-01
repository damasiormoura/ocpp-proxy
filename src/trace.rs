//! Full OCPP message trace, for debugging after the fact.
//!
//! Every frame that crosses the proxy is appended, verbatim, to a JSON Lines
//! file per UTC day under `trace.dir`: what the charger sent, what the
//! Central System sent, and what the proxy itself originated. That includes
//! frames the proxy consumes instead of forwarding (answers to its own Calls)
//! and frames it cannot parse. Files older than `trace.retention_days` are
//! deleted.
//!
//! Neither MQTT nor the journal is a record: per-message MQTT topics are not
//! retained, and the journal at `INFO` does not carry message content. When a
//! charger was reconfigured without anyone knowing who did it, there was
//! nothing to look at. This is that something.
//!
//! Writing happens on a dedicated OS thread fed by a bounded channel, so a
//! slow disk can never stall forwarding: if the channel is full the line is
//! dropped and counted, and the count is logged once the writer catches up.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, Utc};
use serde::Serialize;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

/// Lines in flight before new ones are dropped.
const CHANNEL_CAPACITY: usize = 4096;

/// Which party a frame came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    Charger,
    CentralSystem,
    Proxy,
}

/// Which party a frame was going to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Destination {
    Charger,
    CentralSystem,
    /// Received and consumed by the proxy: an answer to the proxy's own Call.
    Proxy,
}

#[derive(Debug, Serialize)]
struct Line<'a> {
    ts: String,
    charge_point_id: &'a str,
    from: Origin,
    to: Destination,
    /// The frame exactly as it was on the wire.
    raw: &'a str,
}

struct Entry {
    at: DateTime<Utc>,
    line: String,
}

/// Cheap, cloneable handle to the trace writer. A disabled handle does
/// nothing.
#[derive(Clone, Default)]
pub struct MessageTrace {
    tx: Option<mpsc::Sender<Entry>>,
    dropped: Arc<AtomicU64>,
}

impl std::fmt::Debug for MessageTrace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MessageTrace")
            .field("enabled", &self.tx.is_some())
            .finish()
    }
}

impl MessageTrace {
    /// A handle that records nothing.
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Start the writer thread. `dir` is created if missing.
    pub fn start(dir: PathBuf, retention_days: u32) -> std::io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let writer_dropped = dropped.clone();
        std::thread::Builder::new()
            .name("ocpp-trace".to_string())
            .spawn(move || writer(dir, retention_days, rx, writer_dropped))?;
        Ok(Self {
            tx: Some(tx),
            dropped,
        })
    }

    /// Record one frame. Never blocks.
    pub fn record(&self, charge_point_id: &str, from: Origin, to: Destination, raw: &str) {
        let Some(tx) = &self.tx else { return };
        let at = Utc::now();
        let line = match serde_json::to_string(&Line {
            ts: at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            charge_point_id,
            from,
            to,
            raw,
        }) {
            Ok(l) => l,
            Err(_) => return,
        };
        if tx.try_send(Entry { at, line }).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn file_for(dir: &Path, day: NaiveDate) -> PathBuf {
    dir.join(format!("ocpp-{}.jsonl", day.format("%Y-%m-%d")))
}

/// Delete trace files whose day is `retention_days` or more before `today`.
pub fn prune(dir: &Path, today: NaiveDate, retention_days: u32) -> usize {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let cutoff = today - chrono::Duration::days(i64::from(retention_days));
    let mut removed = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(day) = name
            .strip_prefix("ocpp-")
            .and_then(|n| n.strip_suffix(".jsonl"))
            .and_then(|d| NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
        else {
            continue;
        };
        if day < cutoff && fs::remove_file(entry.path()).is_ok() {
            removed += 1;
        }
    }
    removed
}

fn writer(
    dir: PathBuf,
    retention_days: u32,
    mut rx: mpsc::Receiver<Entry>,
    dropped: Arc<AtomicU64>,
) {
    let mut current: Option<(NaiveDate, File)> = None;
    while let Some(entry) = rx.blocking_recv() {
        let day = entry.at.date_naive();
        if current.as_ref().map(|(d, _)| *d) != Some(day) {
            let path = file_for(&dir, day);
            match OpenOptions::new().create(true).append(true).open(&path) {
                Ok(f) => {
                    info!(component = "trace", path = %path.display(), "Writing OCPP trace");
                    current = Some((day, f));
                    if retention_days > 0 {
                        let removed = prune(&dir, day, retention_days);
                        if removed > 0 {
                            info!(
                                component = "trace",
                                removed, retention_days, "Pruned old OCPP trace files"
                            );
                        }
                    }
                }
                Err(e) => {
                    error!(component = "trace", path = %path.display(), error = %e, "Cannot open OCPP trace file; frames are not being recorded");
                    current = None;
                    continue;
                }
            }
        }
        if let Some((_, f)) = current.as_mut() {
            if let Err(e) = writeln!(f, "{}", entry.line) {
                warn!(component = "trace", error = %e, "Failed writing an OCPP trace line");
            }
        }
        let lost = dropped.swap(0, Ordering::Relaxed);
        if lost > 0 {
            warn!(
                component = "trace",
                lost, "OCPP trace fell behind; frames were not recorded"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_removes_only_old_trace_files() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "ocpp-2026-08-01.jsonl",
            "ocpp-2026-11-30.jsonl",
            "ocpp-2026-12-01.jsonl",
            "unrelated.txt",
        ] {
            fs::write(dir.path().join(name), "x").unwrap();
        }
        let today = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
        assert_eq!(prune(dir.path(), today, 90), 1);
        assert!(!dir.path().join("ocpp-2026-08-01.jsonl").exists());
        assert!(dir.path().join("ocpp-2026-11-30.jsonl").exists());
        assert!(dir.path().join("unrelated.txt").exists());
    }

    #[test]
    fn records_frames_verbatim_as_json_lines() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let trace = MessageTrace::start(dir.path().to_path_buf(), 90).unwrap();
            let raw = r#"[2,"1","ChangeConfiguration",{"key":"K","value":"ws://x/"}]"#;
            trace.record("CP1", Origin::CentralSystem, Destination::Charger, raw);
            trace.record(
                "CP1",
                Origin::Proxy,
                Destination::CentralSystem,
                "[3,\"x\",{}]",
            );
            drop(trace);
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        });
        let file = file_for(dir.path(), Utc::now().date_naive());
        let text = fs::read_to_string(file).unwrap();
        let lines: Vec<serde_json::Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["from"], "central_system");
        assert_eq!(lines[0]["to"], "charger");
        assert_eq!(
            lines[0]["raw"],
            r#"[2,"1","ChangeConfiguration",{"key":"K","value":"ws://x/"}]"#
        );
        assert_eq!(lines[1]["from"], "proxy");
    }
}
