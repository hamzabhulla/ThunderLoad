//! Durable job database (Slice 5).
//!
//! Every download job — desktop or browser-started — is recorded in one
//! `jobs.json` file inside the desktop app-data directory (never next to the
//! downloads themselves). The file is the durable record; the per-job
//! checkpoint files (`.thunderload.part.meta.json`, HLS/DASH segment work
//! directories) stay the resume mechanism — the store only records where
//! they are.
//!
//! Storage choice: a single JSON file written atomically (write tmp file,
//! fsync, rename), not SQLite. Rationale: the repo has no database
//! dependency anywhere, the job count is small (tens of rows, not
//! thousands) so a full-file rewrite per mutation is sub-millisecond, and
//! the atomic tmp+rename pattern is already the established crash-safety
//! mechanism in this codebase (checkpoint sidecars, native-host state
//! files, `write_native_control_file`). Adding rusqlite would pull a C
//! SQLite build into every platform's CI for no measurable benefit at
//! this scale. If the job count ever grows into the thousands, the
//! `save`/`load` boundary is the only place that needs to change.
//!
//! Crash safety: a torn write can only ever leave the *previous* complete
//! `jobs.json` (rename is atomic) or a leftover `.tmp` file, which is
//! ignored on load. A corrupt `jobs.json` is moved aside to
//! `jobs.json.corrupt-<millis>` and the store starts empty instead of
//! crashing the app — the checkpoints on disk are untouched, so the
//! orphan import can re-discover those jobs.
//!
//! The store is synchronous (`std::fs`): the files are tiny, the
//! desktop already does synchronous file work in its commands, and a
//! sync API keeps the engine unit tests free of a Tokio runtime.

use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
// `File` is only used inside a #[cfg(unix)] block (dir fsync after rename);
// importing it unconditionally warns as unused on Windows.
#[cfg(unix)]
use std::fs::File;

use serde::{Deserialize, Serialize};

use crate::{
    download::direct_checkpoint_info, partial_download_metadata_path, partial_download_path,
    session::SessionHeaders, video::media_checkpoint_info,
};

/// Milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as u64)
        .unwrap_or(0)
}

/// File name of the job database inside the app-data directory.
pub fn store_file_name() -> &'static str {
    "jobs.json"
}

/// Decides whether a browser-started download may be handed over to the
/// desktop engine, from the `status` field of its companion state file
/// (`.native-jobs/{id}.json`), or `None` when that file is missing,
/// unparseable, or carries no usable status.
///
/// Only `Interrupted` may be handed over. That is the one status that
/// proves the companion no longer owns the job: the host itself writes
/// it when it exits mid-transfer (its disconnect path). The desktop
/// poll never writes it (M-24): a heartbeat stale for over 45 s is
/// only evidence of silence, so a merely-silent job stays live and is
/// refused here — taking one over needs the desktop's explicit silent
/// takeover, where the user decides the companion is gone. Every other
/// status is refused:
/// - `Downloading`, `Paused`, `Queued`, `Failed`, and any unknown status
///   mean the companion may still own the job. `Failed` in particular
///   is companion-retryable (the companion resumes it through its own
///   control channel and the frontend routes a `Failed` native row to
///   that resume, never to a handover); a `Failed` job whose companion
///   has died is recovered through the explicit silent takeover, so
///   refusing it here loses nothing.
/// - `Completed` has nothing to hand over, and `Cancelled` has had its
///   checkpoint deleted by the companion.
/// - `None` (or an empty status) means the download cannot be identified
///   at all — handing it over would delete the only copy of the browser
///   session handoff while reporting success.
///
/// This is a pure function so the rule is unit-testable without the
/// desktop app: the Tauri command enforces it before it touches the
/// store or any file, and the frontend gate (`Interrupted` rows only)
/// is only the first line of defence.
pub fn native_handover_decision(status: Option<&str>) -> Result<(), &'static str> {
    match status {
        Some("Interrupted") => Ok(()),
        Some("Completed") => Err(
            "The browser download is already completed, so there is nothing to hand over.",
        ),
        Some("Cancelled") => Err(
            "The browser download was cancelled in the browser, so there is nothing to hand over.",
        ),
        Some(status) if !status.is_empty() => Err(
            "The download is still active in the browser — hand it over only after the browser companion has stopped.",
        ),
        _ => Err(
            "The browser download is unknown — no browser state was found for this download.",
        ),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum JobKind {
    #[default]
    Direct,
    Hls,
    Dash,
    YtDlp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum JobState {
    #[default]
    Queued,
    Downloading,
    Paused,
    Completed,
    Failed,
    Interrupted,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum JobOrigin {
    #[default]
    Desktop,
    Native,
}

/// One row of the durable job database. Every field has a serde default so
/// a row written by an older build — or hand-edited — still parses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct JobRecord {
    pub id: String,
    pub name: String,
    pub url: String,
    pub kind: JobKind,
    /// A live HLS recording (Slice 6): the partial file IS the
    /// recording, there is no checkpoint and no resume — pause is
    /// terminal, cancel never deletes the target, and a restart never
    /// re-records over it. False for every other kind, and for rows
    /// written before this flag existed.
    pub live: bool,
    /// Parallel connections this job started with, for a direct
    /// download. Recorded at (re)start so a resume after an app
    /// restart keeps the original count instead of the live setting.
    /// None for rows written before this was recorded, and for kinds
    /// whose resumes intentionally use the current setting (HLS/DASH).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connections: Option<usize>,
    pub origin: JobOrigin,
    pub state: JobState,
    /// Bytes downloaded so far (0 when unknown).
    pub downloaded: u64,
    /// Total bytes when the server advertised a length.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    /// Last reported percent (0-100) when the engine reported one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percent: Option<f64>,
    /// Finished media segments, where the kind has segments (HLS/DASH).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segments_done: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segments_total: Option<u64>,
    /// Destination file. Cleared on Cancel (the file is deleted then).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_path: Option<String>,
    /// The resume checkpoint for this job (`.thunderload.part.meta.json`
    /// next to the target). The checkpoint itself is the resume
    /// mechanism; the store only records where it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub representation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio_representation_id: Option<String>,
    /// Scheduled start (ms since epoch) for a queued job, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_at_ms: Option<u64>,
    /// Browser session handed off with this job (cookies + referer +
    /// user-agent), if it was started from the browser. Stored only in
    /// this file on the user's own machine; never returned to the
    /// frontend (`get_jobs` strips it) and never logged. See
    /// `session.rs` for the threat model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionHeaders>,
    /// Human-readable status line shown in the queue.
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl Default for JobRecord {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            url: String::new(),
            kind: JobKind::Direct,
            live: false,
            connections: None,
            origin: JobOrigin::Desktop,
            state: JobState::Queued,
            downloaded: 0,
            total: None,
            percent: None,
            segments_done: None,
            segments_total: None,
            target_path: None,
            checkpoint_path: None,
            representation_id: None,
            audio_representation_id: None,
            scheduled_at_ms: None,
            session: None,
            detail: String::new(),
            error: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }
}

impl JobRecord {
    /// A fresh desktop row for a job that is about to start (or be queued).
    pub fn new_desktop(id: &str, name: &str, url: &str, kind: JobKind, target: Option<&Path>) -> Self {
        let now = now_ms();
        Self {
            id: id.to_string(),
            name: name.to_string(),
            url: url.to_string(),
            kind,
            origin: JobOrigin::Desktop,
            state: JobState::Downloading,
            target_path: target.map(|path| path.to_string_lossy().to_string()),
            checkpoint_path: target.map(|path| partial_download_metadata_path(path).to_string_lossy().to_string()),
            created_at_ms: now,
            updated_at_ms: now,
            ..Default::default()
        }
    }

    /// File-stem display name for a target path (`video.mp4` -> `video.mp4`).
    pub fn name_for_target(target: &Path) -> String {
        target
            .file_name()
            .map(|value| value.to_string_lossy().to_string())
            .unwrap_or_else(|| "download".to_string())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct JobStoreFile {
    #[serde(default = "default_store_version")]
    version: u32,
    #[serde(default)]
    jobs: Vec<JobRecord>,
}

fn default_store_version() -> u32 {
    1
}

/// The durable job database: one JSON file, written atomically.
///
/// Rows are kept in queue order, newest first — the same order the
/// frontend keeps its job list in — so a restart restores the queue as
/// it was.
pub struct JobStore {
    path: PathBuf,
    jobs: Vec<JobRecord>,
    /// Minimum time between progress-driven saves for one job. State
    /// transitions always save immediately; progress reports (which can
    /// arrive many times a second) only persist when this long has
    /// passed, so a busy download does not rewrite the file constantly.
    /// A crash loses at most this much progress detail — the row's state
    /// is what matters for resume, and the checkpoint is authoritative
    /// for how much is really on disk.
    progress_throttle: Duration,
    last_progress_save: HashMap<String, Instant>,
}

/// Test seam for the persist-failure log (M-22 fix-back): `persist`
/// logs through `log_persist_failure`, which always writes the message
/// to stderr and, in test builds only, also records it here so a test
/// can assert the log was emitted — stderr itself cannot be captured
/// from inside a unit test. Production behaviour is unchanged: the
/// same message still goes to stderr exactly once per failed persist.
#[cfg(test)]
static PERSIST_FAILURE_LOG: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

impl JobStore {
    /// Loads the store from `path`. A missing file starts empty; a
    /// corrupt file is moved aside (`jobs.json.corrupt-<millis>`) and the
    /// store starts empty, so a bad write can never wedge the app. The
    /// second return value carries the corruption note, if any, for the
    /// caller to log.
    pub fn load(path: &Path, progress_throttle: Duration) -> (Self, Option<String>) {
        let mut store = Self {
            path: path.to_path_buf(),
            jobs: Vec::new(),
            progress_throttle,
            last_progress_save: HashMap::new(),
        };
        let read_res = {
            let mut attempt_res = fs::read_to_string(path);
            for attempt in 0..5u64 {
                match &attempt_res {
                    Err(err) if err.kind() == io::ErrorKind::PermissionDenied || err.raw_os_error() == Some(32) => {
                        std::thread::sleep(std::time::Duration::from_millis(25 * (attempt + 1)));
                        attempt_res = fs::read_to_string(path);
                    }
                    _ => break,
                }
            }
            attempt_res
        };
        match read_res {
            Err(error) if error.kind() == io::ErrorKind::NotFound => (store, None),
            Err(error) => (
                store,
                Some(format!("Could not read job store {}: {error}", path.display())),
            ),
            Ok(text) => match serde_json::from_str::<JobStoreFile>(&text) {
                Ok(file) => {
                    store.jobs = file.jobs;
                    (store, None)
                }
                Err(error) => {
                    let backup = path.with_extension(format!("json.corrupt-{}", now_ms()));
                    let _ = fs::rename(path, &backup);
                    (
                        store,
                        Some(format!(
                            "Job store {} was corrupt ({error}); moved to {} and started empty",
                            path.display(),
                            backup.display()
                        )),
                    )
                }
            },
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// All rows in queue order (newest first).
    pub fn all(&self) -> &[JobRecord] {
        &self.jobs
    }

    pub fn get(&self, id: &str) -> Option<&JobRecord> {
        self.jobs.iter().find(|job| job.id == id)
    }

    /// Writes the whole store atomically: tmp file, fsync, rename.
    /// A crash mid-write leaves the previous complete file (or a stale
    /// `.tmp`, which load ignores).
    pub fn save(&self) -> io::Result<()> {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let file = JobStoreFile {
            version: 1,
            jobs: self.jobs.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&file)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let tmp_name = format!("jobs.{}.{}.tmp", std::process::id(), uuid::Uuid::new_v4());
        let temporary = match self.path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
            _ => PathBuf::from(tmp_name),
        };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let write_result = (|| -> io::Result<()> {
            use std::io::Write;
            let mut tmp_file = options.open(&temporary)?;
            tmp_file.write_all(&bytes)?;
            tmp_file.sync_all()?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        let rename_result = {
            #[cfg(target_os = "windows")]
            {
                let mut last_err = None;
                let mut ok = false;
                for delay in [0_u64, 20, 50, 100, 200] {
                    if delay > 0 { std::thread::sleep(std::time::Duration::from_millis(delay)); }
                    match fs::rename(&temporary, &self.path) {
                        Ok(()) => { ok = true; break; }
                        Err(e) if e.kind() == io::ErrorKind::PermissionDenied || matches!(e.raw_os_error(), Some(5) | Some(32)) => { last_err = Some(e); }
                        Err(e) => { last_err = Some(e); break; }
                    }
                }
                if ok { Ok(()) } else { Err(last_err.unwrap_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, "rename failed"))) }
            }
            #[cfg(not(target_os = "windows"))]
            {
                fs::rename(&temporary, &self.path)
            }
        };
        match rename_result {
            Ok(()) => {
                #[cfg(unix)]
                if let Some(parent) = self.path.parent() {
                    if let Ok(dir) = File::open(parent) {
                        let _ = dir.sync_all();
                    }
                }
                Ok(())
            }
            Err(error) => {
                let _ = fs::remove_file(&temporary);
                Err(error)
            }
        }
    }

    /// Persists the store after a mutation. A failed write still
    /// returns `Err` (and the caller restores its snapshot), but the
    /// failure is also logged: a persistently failing `jobs.json`
    /// (disk full, permissions, locked file) used to be completely
    /// silent — downloads kept working while every state flip was
    /// lost, and all history vanished on restart, with nothing in
    /// the log to explain it. Logging here, at the one funnel every
    /// mutating method goes through, makes the loss diagnosable
    /// without changing behaviour: the write still never breaks a
    /// download, callers keep dropping the `Err`, and no
    /// success-path behaviour changes. `save` itself stays silent
    /// so a failure is logged exactly once, with the operation, the
    /// path, and the OS error.
    fn persist(&self, op: &str) -> io::Result<()> {
        if let Err(error) = self.save() {
            self.log_persist_failure(op, &error);
            return Err(error);
        }
        Ok(())
    }

    /// Formats the persist-failure message once, writes it to stderr,
    /// and (test builds only) records it in `PERSIST_FAILURE_LOG` so
    /// tests can observe it. The message text is the M-22 format and
    /// must not change: other code and tests match on it.
    fn log_persist_failure(&self, op: &str, error: &io::Error) {
        let message = format!(
            "ThunderLoad job store: failed to persist {} after {op}: {error}",
            self.path.display()
        );
        #[cfg(test)]
        {
            if let Ok(mut log) = PERSIST_FAILURE_LOG.lock() {
                log.push(message.clone());
            }
        }
        eprintln!("{message}");
    }

    /// Inserts a new row at the front, or replaces the existing row with
    /// the same id in place (keeping its position and original creation
    /// time). Saves only when something actually changed — the
    /// `updated_at_ms` stamp itself does not count as a change, or every
    /// upsert would rewrite the file. Returns true when a row was
    /// inserted or changed.
    pub fn upsert(&mut self, mut record: JobRecord) -> io::Result<bool> {
        // A terminal job must not keep its bearer session in the store.
        // `update_state` clears it on the transition; a direct upsert
        // must not put it back. The native mirror upserts straight from
        // the state files, so without this every poll re-persisted the
        // cookies of every terminal browser job into jobs.json until the
        // user dismissed it. Stripping here also purges a session an
        // older build already persisted: the stripped row differs from
        // the stored one, so the save rewrites it without the session.
        // Live rows are untouched: Downloading/Paused/Queued/Interrupted
        // jobs keep their session, including authenticated resume.
        if matches!(
            record.state,
            JobState::Completed | JobState::Failed | JobState::Cancelled
        ) {
            record.session = None;
        }
        if let Some(index) = self.jobs.iter().position(|job| job.id == record.id) {
            record.created_at_ms = self.jobs[index].created_at_ms;
            record.updated_at_ms = self.jobs[index].updated_at_ms;
            if self.jobs[index] == record {
                return Ok(false);
            }
            record.updated_at_ms = now_ms();
            // Snapshot-and-restore: a failed save must not leave the
            // in-memory row diverged from disk.
            let snapshot = self.jobs[index].clone();
            self.jobs[index] = record;
            if let Err(error) = self.persist("upsert") {
                self.jobs[index] = snapshot;
                return Err(error);
            }
        } else {
            if record.created_at_ms == 0 {
                record.created_at_ms = now_ms();
            }
            record.updated_at_ms = now_ms();
            self.jobs.insert(0, record);
            if let Err(error) = self.persist("upsert") {
                self.jobs.remove(0);
                return Err(error);
            }
        }
        Ok(true)
    }

    /// Records a job (re)starting: like upsert, but when a row already
    /// exists its progress (bytes/percent/segments) carries over, so a
    /// resume does not reset the stored progress to zero before the
    /// first progress event arrives.
    pub fn start_job(&mut self, record: JobRecord) -> io::Result<bool> {
        let mut record = record;
        if let Some(existing) = self.get(&record.id) {
            record.downloaded = existing.downloaded;
            record.total = existing.total;
            record.percent = existing.percent;
            record.segments_done = existing.segments_done;
            record.segments_total = existing.segments_total;
            // A fresh record never carries a session (desktop-started
            // jobs have none; the stored one is loaded after start_job),
            // so a resume must not wipe the session a browser-started
            // job handed off earlier.
            if record.session.is_none() {
                record.session = existing.session.clone();
            }
        }
        self.upsert(record)
    }

    /// Changes one row's state (plus detail/error). Saves immediately.
    /// Returns false when the id is unknown or nothing changed.
    pub fn update_state(
        &mut self,
        id: &str,
        state: JobState,
        detail: Option<&str>,
        error: Option<&str>,
    ) -> io::Result<bool> {
        let Some(index) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok(false);
        };
        let job = &self.jobs[index];
        let changed = job.state != state
            || detail.is_some_and(|detail| detail != job.detail)
            || error != job.error.as_deref();
        if !changed {
            return Ok(false);
        }
        // Snapshot-and-restore: a failed save must not leave the
        // in-memory row diverged from disk.
        let snapshot = self.jobs[index].clone();
        {
            let job = &mut self.jobs[index];
            job.state = state;
            if let Some(detail) = detail {
                job.detail = detail.to_string();
            }
            job.error = error.map(str::to_string);
            job.updated_at_ms = now_ms();
            if state == JobState::Completed {
                if let Some(total) = job.total {
                    job.downloaded = total;
                }
                job.percent = Some(100.0);
                job.session = None;
            }
            if state == JobState::Cancelled {
                // Cancel deletes the files; the row stays (so the user still
                // sees the cancelled job until they clear it) but must not
                // point at a target that no longer exists — and a job that
                // can never resume must not keep its bearer credential or
                // its start time, or a later reader would put it back on
                // the Scheduler page.
                job.target_path = None;
                job.checkpoint_path = None;
                job.session = None;
                job.scheduled_at_ms = None;
            }
            if state == JobState::Failed {
                // A failed job can never resume from this row's session
                // either: the bearer credential must not sit in the
                // store once the job is terminal.
                job.session = None;
            }
        }
        if let Err(error) = self.persist("update_state") {
            self.jobs[index] = snapshot;
            return Err(error);
        }
        Ok(true)
    }

    /// Records live progress (bytes/percent). The in-memory row is always
    /// updated; the file is only rewritten when the per-job throttle has
    /// elapsed, so a busy download does not rewrite the store on every
    /// progress event. `segments_done`/`segments_total` (Slice 7b,
    /// Gemini claim 14) are stored only when both arrive — a None pair
    /// means the transfer does not report segments, and must not wipe
    /// the last known counts. Returns false when the id is unknown.
    pub fn note_progress(
        &mut self,
        id: &str,
        downloaded: u64,
        total: Option<u64>,
        percent: Option<f64>,
        segments_done: Option<u64>,
        segments_total: Option<u64>,
    ) -> io::Result<bool> {
        let Some(index) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok(false);
        };
        // Snapshot-and-restore: a failed save must not leave the
        // in-memory row diverged from disk.
        let snapshot = self.jobs[index].clone();
        {
            let job = &mut self.jobs[index];
            job.downloaded = downloaded;
            job.total = total;
            // NaN (or infinite) percent breaks PartialEq on the row and
            // can never be displayed — ingest it as "unknown".
            job.percent = percent.filter(|value| value.is_finite());
            if let (Some(done), Some(total_segments)) = (segments_done, segments_total) {
                job.segments_done = Some(done);
                job.segments_total = Some(total_segments);
            }
            job.updated_at_ms = now_ms();
        }
        let due = match self.last_progress_save.get(id) {
            None => true,
            Some(last) => last.elapsed() >= self.progress_throttle,
        };
        if due {
            if let Err(error) = self.persist("note_progress") {
                self.jobs[index] = snapshot;
                // Record the attempt even though the save failed: the
                // throttle bounds save attempts (and their failure
                // logs), not just successes. Without this, a
                // persistently failing store leaves `last_progress_save`
                // untouched, so `due` stays true forever and every
                // progress event (~every 160 ms) logs another failure
                // line for the same job, indefinitely.
                self.last_progress_save.insert(id.to_string(), Instant::now());
                return Err(error);
            }
            self.last_progress_save.insert(id.to_string(), Instant::now());
        }
        Ok(true)
    }

    /// Re-reads the segment counts from the row's checkpoint (HLS/DASH
    /// only) and persists them. Called when a media job pauses or fails,
    /// so a restarted app shows how far the segment download got.
    /// Returns false when the id is unknown or the job has no checkpoint
    /// with segment counts.
    pub fn refresh_segments(&mut self, id: &str) -> io::Result<bool> {
        let Some(job) = self.jobs.iter().find(|job| job.id == id) else {
            return Ok(false);
        };
        if !matches!(job.kind, JobKind::Hls | JobKind::Dash) {
            return Ok(false);
        }
        let Some(target) = job.target_path.clone() else {
            return Ok(false);
        };
        let Some((done, total)) = media_checkpoint_info(
            &partial_download_metadata_path(Path::new(&target)),
            Path::new(&target),
        )
        .and_then(|info| info.segments()) else {
            return Ok(false);
        };
        let job = self.jobs.iter_mut().find(|job| job.id == id).expect("row still present");
        if job.segments_done == Some(done) && job.segments_total == Some(total) {
            return Ok(false);
        }
        let prev = (job.segments_done, job.segments_total, job.updated_at_ms);
        job.segments_done = Some(done);
        job.segments_total = Some(total);
        job.updated_at_ms = now_ms();
        if let Err(err) = self.persist("refresh_segments") {
            if let Some(job) = self.jobs.iter_mut().find(|j| j.id == id) {
                job.segments_done = prev.0;
                job.segments_total = prev.1;
                job.updated_at_ms = prev.2;
            }
            return Err(err);
        }
        Ok(true)
    }

    /// Deletes a row. Returns false when the id was unknown.
    pub fn remove(&mut self, id: &str) -> io::Result<bool> {
        let Some(pos) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok(false);
        };
        let removed_job = self.jobs.remove(pos);
        let removed_ts = self.last_progress_save.remove(id);
        if let Err(err) = self.persist("remove") {
            self.jobs.insert(pos, removed_job);
            if let Some(ts) = removed_ts {
                self.last_progress_save.insert(id.to_string(), ts);
            }
            return Err(err);
        }
        Ok(true)
    }

    /// Startup recovery: a row still marked Downloading means the app
    /// died (or was killed) mid-transfer — nothing is running anymore,
    /// so the job becomes Interrupted and resumable from its checkpoint.
    /// Queued, Paused, Failed, Completed and Cancelled rows are
    /// untouched. Returns how many rows were flipped.
    pub fn mark_interrupted_on_startup(&mut self) -> io::Result<usize> {
        let snapshot = self.jobs.clone();
        let mut flipped = 0;
        for job in self.jobs.iter_mut() {
            if job.state == JobState::Downloading {
                job.state = JobState::Interrupted;
                job.detail = "App closed while downloading · resume from the saved checkpoint".to_string();
                job.updated_at_ms = now_ms();
                flipped += 1;
            }
        }
        if flipped > 0 {
            if let Err(err) = self.persist("mark_interrupted_on_startup") {
                self.jobs = snapshot;
                return Err(err);
            }
        }
        Ok(flipped)
    }

    /// First-run migration: discovers checkpoint files in the download
    /// directory that have no row in the store (jobs from before the
    /// store existed, or jobs whose row was lost) and imports them as
    /// Interrupted jobs, so the user can resume them instead of losing
    /// them. Never deletes or modifies anything on disk. Returns the
    /// imported rows.
    pub fn import_orphans(&mut self, download_dir: &Path) -> io::Result<Vec<JobRecord>> {
        let mut imported = Vec::new();
        let entries = match fs::read_dir(download_dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(imported),
            Err(error) => return Err(error),
        };
        // Only real checkpoints are imported: a checkpoint sidecar
        // carries the URL (and session) a resume needs. A bare
        // `.thunderload.part` file has no sidecar and therefore no URL
        // anywhere — importing it as an Interrupted job offered a Resume
        // button that could only fail with a confusing request error
        // (Slice 7a, Gemini 15d). The partial file itself is left on
        // disk untouched; it is simply not a resumable job.
        let mut metas: Vec<(PathBuf, String)> = Vec::new();
        for entry in entries.flatten() {
            // Only regular files are checkpoints; a directory that
            // happens to share the suffix is never a job.
            if !entry.file_type().map(|kind| kind.is_file()).unwrap_or(false) {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(target) = name.strip_suffix(".thunderload.part.meta.json") {
                // A target of "." / ".." (from
                // "..thunderload.part.meta.json") or one containing a
                // separator would escape the download dir when joined
                // below — never import it as a job.
                if !target.is_empty()
                    && target != "."
                    && target != ".."
                    && !target.contains('/')
                    && !target.contains('\\')
                {
                    metas.push((entry.path(), target.to_string()));
                }
            }
        }
        for (meta_path, target_name) in metas {
            let target = download_dir.join(&target_name);
            if self.has_target(&target) {
                continue;
            }
            let Some(record) = self.orphan_from_meta(&meta_path, &target) else {
                continue;
            };
            // A checkpoint that deserializes with an empty URL is the
            // same defect as a bare partial: nothing to resume from.
            if record.url.is_empty() {
                continue;
            }
            self.jobs.push(record.clone());
            imported.push(record);
        }
        if !imported.is_empty() {
            self.persist("import_orphans")?;
        }
        Ok(imported)
    }

    fn has_target(&self, target: &Path) -> bool {
        let wanted = target.to_string_lossy().to_string();
        #[cfg(target_os = "windows")]
        let norm_win = |raw: &str| -> String {
            let s = raw.replace('/', "\\");
            let stripped = if let Some(unc) = s.strip_prefix(r"\\?\UNC\") {
                format!(r"\\{unc}")
            } else {
                s.strip_prefix(r"\\?\").unwrap_or(&s).to_string()
            };
            stripped.trim_end_matches('\\').to_ascii_lowercase()
        };
        #[cfg(target_os = "windows")]
        let wanted_norm = norm_win(&wanted);
        self.jobs.iter().any(|job| {
            let Some(existing) = job.target_path.as_deref() else { return false; };
            #[cfg(target_os = "windows")]
            {
                norm_win(existing) == wanted_norm
            }
            #[cfg(not(target_os = "windows"))]
            {
                existing == wanted.as_str()
            }
        })
    }

    /// Builds an Interrupted row from one checkpoint sidecar. Returns
    /// None when the sidecar is not a checkpoint of any known kind.
    fn orphan_from_meta(&self, meta_path: &Path, target: &Path) -> Option<JobRecord> {
        let now = now_ms();
        let created = fs::metadata(meta_path)
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(now);
        let name = JobRecord::name_for_target(target);
        let target_string = target.to_string_lossy().to_string();
        let checkpoint_string = meta_path.to_string_lossy().to_string();
        if let Some(info) = media_checkpoint_info(meta_path, target) {
            let (segments_done, segments_total) = info.segments().unwrap_or((0, 0));
            let (kind, url) = match info.kind {
                crate::video::MediaKind::Hls => (JobKind::Hls, info.url.clone()),
                crate::video::MediaKind::Dash => (JobKind::Dash, info.url.clone()),
            };
            let detail = if info.segments().is_some() {
                format!(
                    "Found a saved {} checkpoint · {}/{} segments done",
                    if kind == JobKind::Hls { "HLS" } else { "DASH" },
                    segments_done,
                    segments_total
                )
            } else {
                format!(
                    "Found a saved {} checkpoint",
                    if kind == JobKind::Hls { "HLS" } else { "DASH" }
                )
            };
            return Some(JobRecord {
                id: uuid::Uuid::new_v4().to_string(),
                name,
                url,
                kind,
                live: false,
                connections: None,
                origin: JobOrigin::Desktop,
                state: JobState::Interrupted,
                downloaded: 0,
                total: None,
                percent: None,
                segments_done: info.segments().map(|(done, _)| done),
                segments_total: info.segments().map(|(_, total)| total),
                target_path: Some(target_string),
                checkpoint_path: Some(checkpoint_string),
                representation_id: info.representation_id,
                audio_representation_id: info.audio_representation_id,
                scheduled_at_ms: None,
                session: info.session,
                detail,
                error: None,
                created_at_ms: created,
                updated_at_ms: now,
            });
        }
        if let Some((url, total, session)) = direct_checkpoint_info(meta_path) {
            let downloaded = fs::metadata(partial_download_path(target))
                .map(|meta| meta.len())
                .unwrap_or(0);
            return Some(JobRecord {
                id: uuid::Uuid::new_v4().to_string(),
                name,
                url,
                kind: JobKind::Direct,
                live: false,
                connections: None,
                origin: JobOrigin::Desktop,
                state: JobState::Interrupted,
                downloaded,
                total,
                percent: None,
                segments_done: None,
                segments_total: None,
                target_path: Some(target_string),
                checkpoint_path: Some(checkpoint_string),
                representation_id: None,
                audio_representation_id: None,
                scheduled_at_ms: None,
                session,
                detail: "Found a saved direct-download checkpoint · resume continues from the partial file".to_string(),
                error: None,
                created_at_ms: created,
                updated_at_ms: now,
            });
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "thunderload-jobstore-test-{}-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, Ordering::SeqCst),
            name
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create test dir");
        dir
    }

    fn store_in(dir: &Path) -> (JobStore, PathBuf) {
        let path = dir.join("jobs.json");
        let (store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none(), "fresh load must not report corruption: {note:?}");
        (store, path)
    }

    /// Messages recorded by the persist-failure log seam (see
    /// `PERSIST_FAILURE_LOG`). Each message embeds the store path, so
    /// a test filters by its own temp dir: other tests failing
    /// persists in parallel must not affect the count. No clearing —
    /// clearing would race with parallel tests.
    fn persist_failure_log() -> Vec<String> {
        PERSIST_FAILURE_LOG
            .lock()
            .map(|log| log.clone())
            .unwrap_or_default()
    }

    /// The persist-failure messages logged for the store at `path`,
    /// in order.
    fn persist_failures_for(path: &Path) -> Vec<String> {
        let needle = path.to_string_lossy().to_string();
        persist_failure_log()
            .into_iter()
            .filter(|message| message.contains(&needle))
            .collect()
    }

    fn sample_record(id: &str) -> JobRecord {
        JobRecord {
            id: id.to_string(),
            name: "archive.zip".to_string(),
            url: "https://example.com/archive.zip".to_string(),
            kind: JobKind::Direct,
            live: false,
            connections: Some(16),
            origin: JobOrigin::Desktop,
            state: JobState::Downloading,
            downloaded: 1234,
            total: Some(10_000),
            percent: Some(12.3),
            segments_done: None,
            segments_total: None,
            target_path: Some("/tmp/archive.zip".to_string()),
            checkpoint_path: Some("/tmp/archive.zip.thunderload.part.meta.json".to_string()),
            representation_id: None,
            audio_representation_id: None,
            scheduled_at_ms: None,
            session: None,
            detail: "Downloading".to_string(),
            error: None,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn save_load_round_trip_preserves_every_field() {
        let dir = test_dir("round-trip");
        let (mut store, path) = store_in(&dir);
        let record = sample_record("job-1");
        assert!(store.upsert(record.clone()).unwrap());
        let (reloaded, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none());
        assert_eq!(reloaded.all().len(), 1);
        let row = &reloaded.all()[0];
        // upsert refreshes updated_at, so compare everything but that.
        let mut expected = record.clone();
        expected.updated_at_ms = row.updated_at_ms;
        assert_eq!(row, &expected);
        assert!(row.updated_at_ms >= record.updated_at_ms);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn live_flag_round_trips_and_old_rows_default_to_not_live() {
        // Slice 6 fix (MAJOR, fix 1): the `live` flag on the durable
        // job record must survive a load, and a row written by an older
        // build (no `live` field) must parse as not live. Written
        // through JSON so the test itself compiles before the field
        // exists: without the field the `live` key is dropped on parse
        // and the round-trip assertion fails.
        let dir = test_dir("live-flag");
        let path = dir.join("jobs.json");
        let text = r#"{"version":1,"jobs":[{"id":"live-1","name":"live.ts","url":"https://example.test/live.m3u8","kind":"hls","origin":"desktop","state":"Paused","downloaded":123,"detail":"Paused · partial recording kept","createdAtMs":1700000000000,"updatedAtMs":1700000000000,"live":true},{"id":"old-1","name":"archive.zip","url":"https://example.com/archive.zip","kind":"direct","origin":"desktop","state":"Paused","downloaded":5,"detail":"Paused","createdAtMs":1700000000000,"updatedAtMs":1700000000000}]}"#;
        fs::write(&path, text).unwrap();
        let (store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none(), "rows with and without live must both parse: {note:?}");
        let live_row = store.get("live-1").expect("live row must load");
        let live_json = serde_json::to_value(live_row).unwrap();
        assert_eq!(live_json.get("live"), Some(&serde_json::Value::Bool(true)), "a live row must keep its flag through load");
        let old_row = store.get("old-1").expect("old row must load");
        let old_json = serde_json::to_value(old_row).unwrap();
        assert_ne!(old_json.get("live"), Some(&serde_json::Value::Bool(true)), "a row written without live must not come back live");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn connections_round_trips_and_old_rows_default_to_unset() {
        // The recorded start-time connection count must survive a
        // save/load round-trip, and a row written by an older build
        // (no `connections` field) must parse as unset rather than
        // failing the load. Written through JSON so the test itself
        // compiles before the field exists: without the field the
        // `connections` key is dropped on parse and the round-trip
        // assertion fails.
        let dir = test_dir("connections");
        let path = dir.join("jobs.json");
        let text = r#"{"version":1,"jobs":[{"id":"new-1","name":"archive.zip","url":"https://example.com/archive.zip","kind":"direct","origin":"desktop","state":"Paused","downloaded":5,"detail":"Paused","createdAtMs":1700000000000,"updatedAtMs":1700000000000,"connections":16},{"id":"old-1","name":"old.zip","url":"https://example.com/old.zip","kind":"direct","origin":"desktop","state":"Paused","downloaded":5,"detail":"Paused","createdAtMs":1700000000000,"updatedAtMs":1700000000000}]}"#;
        fs::write(&path, text).unwrap();
        let (mut store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none(), "rows with and without connections must both parse: {note:?}");
        assert_eq!(store.get("new-1").expect("new row must load").connections, Some(16), "a row written with a count must keep it through load");
        assert_eq!(store.get("old-1").expect("old row must load").connections, None, "a row written without a count must come back unset");
        // ...and a recorded count survives a save/load round-trip.
        let mut record = sample_record("rt-1");
        record.connections = Some(4);
        assert!(store.upsert(record).unwrap());
        let (reloaded, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none());
        assert_eq!(reloaded.get("rt-1").expect("round-tripped row must load").connections, Some(4), "a recorded count must survive save/load");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn save_load_round_trip_preserves_optional_fields() {
        let dir = test_dir("optional-fields");
        let (mut store, path) = store_in(&dir);
        let mut record = sample_record("job-hls");
        record.kind = JobKind::Hls;
        record.origin = JobOrigin::Native;
        record.state = JobState::Paused;
        record.segments_done = Some(7);
        record.segments_total = Some(12);
        record.representation_id = Some("v-720p".to_string());
        record.audio_representation_id = Some("a-en".to_string());
        record.scheduled_at_ms = Some(1_700_000_100_000);
        record.error = Some("boom".to_string());
        record.total = None;
        record.percent = None;
        store.upsert(record).unwrap();
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let row = &reloaded.all()[0];
        assert_eq!(row.kind, JobKind::Hls);
        assert_eq!(row.origin, JobOrigin::Native);
        assert_eq!(row.state, JobState::Paused);
        assert_eq!(row.segments_done, Some(7));
        assert_eq!(row.segments_total, Some(12));
        assert_eq!(row.representation_id.as_deref(), Some("v-720p"));
        assert_eq!(row.audio_representation_id.as_deref(), Some("a-en"));
        assert_eq!(row.scheduled_at_ms, Some(1_700_000_100_000));
        assert_eq!(row.error.as_deref(), Some("boom"));
        assert_eq!(row.total, None);
        let _ = fs::remove_dir_all(&dir);
    }

    fn sample_session() -> SessionHeaders {
        SessionHeaders {
            cookies: Some("sessionid=abc123; token=xyz".to_string()),
            referer: Some("https://example.com/watch".to_string()),
            user_agent: Some("TestAgent/1.0".to_string()),
            origin: Some("https://example.com".to_string()),
        }
    }

    #[test]
    fn session_round_trips_through_save_and_load() {
        let dir = test_dir("session-round-trip");
        let (mut store, path) = store_in(&dir);
        let mut record = sample_record("job-native");
        record.origin = JobOrigin::Native;
        record.session = Some(sample_session());
        store.upsert(record).unwrap();
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let row = &reloaded.all()[0];
        let session = row.session.as_ref().expect("session must survive save/load");
        assert_eq!(session.cookies.as_deref(), Some("sessionid=abc123; token=xyz"));
        assert_eq!(session.referer.as_deref(), Some("https://example.com/watch"));
        assert_eq!(session.user_agent.as_deref(), Some("TestAgent/1.0"));
        assert_eq!(session.origin.as_deref(), Some("https://example.com"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn start_job_carries_session_over_on_resume() {
        let dir = test_dir("session-carry-over");
        let (mut store, _) = store_in(&dir);
        let mut record = sample_record("job-native");
        record.origin = JobOrigin::Native;
        record.session = Some(sample_session());
        store.upsert(record).unwrap();
        // A fresh (re)start record never carries a session; the stored
        // one must survive so a desktop resume reuses the handoff.
        let fresh = sample_record("job-native");
        assert!(fresh.session.is_none());
        store.start_job(fresh).unwrap();
        let row = store.get("job-native").expect("row must exist");
        assert_eq!(row.session.as_ref().map(|session| session.cookies.as_deref()), Some(Some("sessionid=abc123; token=xyz")));
        // A fresh record that DOES carry a session replaces the stored one.
        let mut replacement = sample_record("job-native");
        replacement.session = Some(SessionHeaders {
            cookies: Some("sessionid=new".to_string()),
            referer: None,
            user_agent: None,
            origin: Some("https://example.com".to_string()),
        });
        store.start_job(replacement).unwrap();
        let row = store.get("job-native").expect("row must exist");
        assert_eq!(row.session.as_ref().map(|session| session.cookies.as_deref()), Some(Some("sessionid=new")));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_file_loads_empty_without_a_note() {
        let dir = test_dir("missing");
        let path = dir.join("jobs.json");
        let (store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none());
        assert!(store.all().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_file_is_moved_aside_and_store_starts_empty() {
        let dir = test_dir("corrupt");
        let path = dir.join("jobs.json");
        fs::write(&path, "{ this is not json").unwrap();
        let (store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_some(), "corruption must be reported");
        assert!(store.all().is_empty());
        assert!(!path.exists(), "corrupt file must be moved away");
        let backup = fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().to_string())
            .find(|name| name.starts_with("jobs.json.corrupt-"))
            .expect("backup file must exist");
        assert!(fs::read_to_string(dir.join(backup)).unwrap().contains("not json"));
        // A second load now finds no file and starts empty, no note.
        let (store2, note2) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note2.is_none());
        assert!(store2.all().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn upsert_new_inserts_at_front_and_existing_replaces_in_place() {
        let dir = test_dir("upsert");
        let (mut store, path) = store_in(&dir);
        store.upsert(sample_record("a")).unwrap();
        store.upsert(sample_record("b")).unwrap();
        assert_eq!(store.all()[0].id, "b");
        assert_eq!(store.all()[1].id, "a");
        let created_a = store.all()[1].created_at_ms;
        let mut changed = sample_record("a");
        changed.state = JobState::Completed;
        changed.downloaded = 10_000;
        assert!(store.upsert(changed).unwrap());
        assert_eq!(store.all()[0].id, "b", "replacing must keep position");
        assert_eq!(store.all()[1].id, "a");
        assert_eq!(store.all()[1].state, JobState::Completed);
        assert_eq!(store.all()[1].created_at_ms, created_a, "creation time is preserved");
        // Upserting an identical record does not rewrite the file.
        let before = fs::read_to_string(&path).unwrap();
        assert!(!store.upsert(sample_record("b")).unwrap(), "identical upsert is a no-op");
        assert_eq!(fs::read_to_string(&path).unwrap(), before);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn start_job_carries_progress_over_on_resume() {
        let dir = test_dir("start-job");
        let (mut store, _) = store_in(&dir);
        let mut paused = sample_record("r");
        paused.state = JobState::Paused;
        paused.downloaded = 6000;
        paused.total = Some(10_000);
        paused.percent = Some(60.0);
        paused.segments_done = Some(6);
        paused.segments_total = Some(10);
        store.upsert(paused).unwrap();
        let fresh = JobRecord::new_desktop(
            "r",
            "archive.zip",
            "https://example.com/archive.zip",
            JobKind::Direct,
            Some(std::path::Path::new("/tmp/archive.zip")),
        );
        assert!(store.start_job(fresh).unwrap());
        let row = store.get("r").unwrap();
        assert_eq!(row.state, JobState::Downloading);
        assert_eq!(row.downloaded, 6000);
        assert_eq!(row.total, Some(10_000));
        assert_eq!(row.percent, Some(60.0));
        assert_eq!(row.segments_done, Some(6));
        assert_eq!(row.segments_total, Some(10));
        assert_eq!(row.created_at_ms, 1_700_000_000_000, "creation time is preserved");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn save_leaves_no_tmp_file_behind() {
        let dir = test_dir("no-tmp");
        let (mut store, _path) = store_in(&dir);
        store.upsert(sample_record("x")).unwrap();
        // The tmp name carries pid + uuid now (jobs.<pid>.<uuid>.tmp),
        // so assert no jobs.*.tmp file at all — not just the old fixed
        // `jobs.json.tmp` name.
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().to_string())
            .filter(|name| name.starts_with("jobs.") && name.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "tmp files left behind: {leftovers:?}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_persist_returns_the_error_instead_of_silently_succeeding() {
        // M-22: a persistently failing jobs.json used to be invisible —
        // every mutator returned its Err and every desktop caller dropped
        // it with `let _`, with nothing logged. The error must be
        // returned (as before) AND logged by `persist` to stderr with
        // the operation, the path, and the OS error — and this test
        // asserts the log itself, through the `PERSIST_FAILURE_LOG`
        // seam, so it fails on code where the log call is missing.
        // A path below a regular file can never be created, even as
        // root, so the save fails deterministically.
        let dir = test_dir("unwritable");
        let blocker = dir.join("blocker");
        fs::write(&blocker, b"not a directory").unwrap();
        let path = blocker.join("jobs.json");
        let (mut store, _) = JobStore::load(&path, Duration::from_secs(0));
        assert!(store.all().is_empty());
        let error = store
            .upsert(sample_record("job-unwritable"))
            .expect_err("upsert must fail when jobs.json cannot be written");
        // `create_dir_all` on the file standing where the parent
        // directory should be surfaces EEXIST, even as root.
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        // Snapshot-and-restore: the failed write must not leave the row
        // in memory either, or memory and disk would diverge silently.
        assert!(store.get("job-unwritable").is_none());
        // A direct save reports the same failure.
        assert!(store.save().is_err());
        // The failure must have been LOGGED, not just returned: the
        // log is the whole point of `persist`. Exactly one entry —
        // the upsert went through `persist`, while the direct
        // `save()` above stays silent by design.
        let failures = persist_failures_for(&path);
        assert_eq!(
            failures.len(),
            1,
            "one failed upsert must log exactly once: {failures:?}"
        );
        assert!(
            failures[0].contains("failed to persist"),
            "log must carry the failure: {}",
            failures[0]
        );
        assert!(
            failures[0].contains("after upsert"),
            "log must name the operation: {}",
            failures[0]
        );
        assert!(
            failures[0].contains(&path.display().to_string()),
            "log must name the store path: {}",
            failures[0]
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failing_note_progress_logs_at_most_once_per_throttle_window() {
        // M-22 fix-back defect 1: `last_progress_save` was only
        // updated after a SUCCESSFUL persist, so under persistent
        // failure `due` stayed true forever and every progress event
        // (~every 160 ms) logged another failure line for the same
        // job, indefinitely. Recording the attempt on failure too
        // bounds failure logs to one per throttle window per job —
        // and the log must still resume after the window, not be
        // suppressed forever.
        let dir = test_dir("throttle-failure");
        let path = dir.join("jobs.json");
        let (mut store, _) = JobStore::load(&path, Duration::from_millis(100));
        store.upsert(sample_record("t")).unwrap();
        // Break the store path AFTER seeding the row: move the
        // directory away and put a regular file where it was, so
        // every save fails deterministically even as root
        // (`create_dir_all` on a file yields AlreadyExists) while
        // the row stays in memory for `note_progress` to work on.
        let moved = std::env::temp_dir().join(format!(
            "thunderload-jobstore-test-{}-{}-throttle-failure-moved",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, Ordering::SeqCst),
        ));
        let _ = fs::remove_dir_all(&moved);
        fs::rename(&dir, &moved).unwrap();
        fs::write(&dir, b"not a directory").unwrap();
        // A burst of progress events inside one throttle window: the
        // first attempt fails, returns its error, and logs; the rest
        // must not log again.
        let first = store.note_progress("t", 100, Some(1000), Some(10.0), None, None);
        assert!(
            first.is_err(),
            "the first failing attempt must still return its error"
        );
        for i in 1..10u64 {
            let _ = store.note_progress("t", 100 + i, Some(1000), Some(10.0), None, None);
        }
        let failures = persist_failures_for(&path);
        assert_eq!(
            failures.len(),
            1,
            "10 failing progress events in one window must log once, not 10: {failures:?}"
        );
        assert!(
            failures[0].contains("after note_progress"),
            "log must name the operation: {}",
            failures[0]
        );
        // Throttling the log must not throttle the memory update.
        assert_eq!(
            store.get("t").unwrap().downloaded,
            109,
            "throttling the log must not throttle the memory update"
        );
        // After the window elapses, the next event tries again and
        // logs again: failures are throttled, not silenced.
        std::thread::sleep(Duration::from_millis(150));
        let next = store.note_progress("t", 200, Some(1000), Some(20.0), None, None);
        assert!(
            next.is_err(),
            "a failing attempt after the window must still return its error"
        );
        assert_eq!(
            persist_failures_for(&path).len(),
            2,
            "the failure must log again once the window has elapsed"
        );
        let _ = fs::remove_file(&dir);
        let _ = fs::remove_dir_all(&moved);
    }

    #[test]
    fn startup_marks_only_downloading_jobs_interrupted() {
        let dir = test_dir("startup");
        let (mut store, path) = store_in(&dir);
        for (id, state) in [
            ("d", JobState::Downloading),
            ("q", JobState::Queued),
            ("p", JobState::Paused),
            ("c", JobState::Completed),
            ("f", JobState::Failed),
            ("x", JobState::Cancelled),
        ] {
            let mut record = sample_record(id);
            record.state = state;
            store.upsert(record).unwrap();
        }
        assert_eq!(store.mark_interrupted_on_startup().unwrap(), 1);
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let state_of = |id: &str| reloaded.get(id).unwrap().state;
        assert_eq!(state_of("d"), JobState::Interrupted);
        assert_eq!(state_of("q"), JobState::Queued);
        assert_eq!(state_of("p"), JobState::Paused);
        assert_eq!(state_of("c"), JobState::Completed);
        assert_eq!(state_of("f"), JobState::Failed);
        assert_eq!(state_of("x"), JobState::Cancelled);
        assert!(reloaded
            .get("d")
            .unwrap()
            .detail
            .contains("resume from the saved checkpoint"));
        // Second call flips nothing.
        let (mut store2, _) = JobStore::load(&path, Duration::from_secs(0));
        assert_eq!(store2.mark_interrupted_on_startup().unwrap(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn progress_throttle_limits_file_rewrites_but_not_memory() {
        let dir = test_dir("throttle");
        let path = dir.join("jobs.json");
        let (mut store, _) = JobStore::load(&path, Duration::from_secs(3600));
        store.upsert(sample_record("t")).unwrap();
        // First progress report saves (no prior save for this job).
        assert!(store.note_progress("t", 100, Some(1000), Some(10.0), Some(2), Some(8)).unwrap());
        let saved_once = fs::read_to_string(&path).unwrap();
        assert!(saved_once.contains("\"downloaded\": 100"));
        assert!(saved_once.contains("\"segmentsDone\": 2"), "segments ride on the same save");
        // Second report inside the throttle updates memory only.
        assert!(store.note_progress("t", 200, Some(1000), Some(20.0), Some(3), Some(8)).unwrap());
        assert_eq!(store.get("t").unwrap().downloaded, 200, "memory is always current");
        assert_eq!(store.get("t").unwrap().segments_done, Some(3), "segments are memory-current too");
        assert_eq!(fs::read_to_string(&path).unwrap(), saved_once, "file is untouched inside the throttle");
        // A report with no segment counts leaves the last known counts alone.
        assert!(store.note_progress("t", 300, Some(1000), Some(30.0), None, None).unwrap());
        assert_eq!(store.get("t").unwrap().segments_done, Some(3), "None must not wipe known segments");
        // Unknown id is a no-op.
        assert!(!store.note_progress("missing", 1, None, None, None, None).unwrap());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn progress_with_zero_throttle_saves_every_report() {
        let dir = test_dir("throttle-zero");
        let (mut store, path) = store_in(&dir);
        store.upsert(sample_record("t")).unwrap();
        store.note_progress("t", 500, Some(1000), Some(50.0), None, None).unwrap();
        assert!(fs::read_to_string(&path).unwrap().contains("\"downloaded\": 500"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn update_state_and_remove_behave() {
        let dir = test_dir("update-remove");
        let (mut store, path) = store_in(&dir);
        let mut record = sample_record("u");
        record.session = Some(sample_session());
        record.scheduled_at_ms = Some(1_700_000_100_000);
        store.upsert(record).unwrap();
        assert!(store
            .update_state("u", JobState::Paused, Some("Paused by user"), None)
            .unwrap());
        let row = store.get("u").unwrap();
        assert_eq!(row.state, JobState::Paused);
        assert_eq!(row.detail, "Paused by user");
        // No-op when nothing changes.
        assert!(!store
            .update_state("u", JobState::Paused, Some("Paused by user"), None)
            .unwrap());
        assert!(!store.update_state("ghost", JobState::Paused, None, None).unwrap());
        // Completed fills downloaded/percent from the total.
        assert!(store
            .update_state("u", JobState::Completed, Some("Done"), None)
            .unwrap());
        let row = store.get("u").unwrap();
        assert_eq!(row.downloaded, 10_000);
        assert_eq!(row.percent, Some(100.0));
        // Cancelled clears the target/checkpoint links and the session:
        // a job that can never resume must not keep its bearer credential.
        assert!(store.update_state("u", JobState::Cancelled, None, None).unwrap());
        let row = store.get("u").unwrap();
        assert_eq!(row.target_path, None);
        assert_eq!(row.checkpoint_path, None);
        assert_eq!(row.session, None);
        // ... nor its start time, or a later reader would put it back
        // on the Scheduler page.
        assert_eq!(row.scheduled_at_ms, None);
        // Failed clears the session too: a terminal job must not keep
        // its bearer credential in the store.
        let mut failed = sample_record("f");
        failed.session = Some(sample_session());
        store.upsert(failed).unwrap();
        assert!(store
            .update_state("f", JobState::Failed, None, Some("boom"))
            .unwrap());
        assert_eq!(store.get("f").unwrap().session, None);
        assert!(store.remove("f").unwrap());
        assert!(store.remove("u").unwrap());
        assert!(!store.remove("u").unwrap());
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        assert!(reloaded.all().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    /// Seeds one Downloading direct job whose checkpoint sidecar and
    /// partial file really exist in `dir`, the way a live desktop
    /// download leaves them. Returns the store, its jobs.json path,
    /// and the job's target.
    fn seed_live_direct_job(dir: &Path, id: &str) -> (JobStore, PathBuf, PathBuf) {
        let (mut store, path) = store_in(dir);
        let target = dir.join("archive.zip");
        let meta = serde_json::json!({
            "url": "https://example.com/archive.zip",
            "etag": null,
            "last_modified": null,
            "total": 10_000,
        });
        fs::write(
            partial_download_metadata_path(&target),
            serde_json::to_string(&meta).unwrap(),
        )
        .unwrap();
        fs::write(partial_download_path(&target), vec![0u8; 1234]).unwrap();
        let mut record = sample_record(id);
        record.target_path = Some(target.to_string_lossy().to_string());
        record.checkpoint_path = Some(
            partial_download_metadata_path(&target)
                .to_string_lossy()
                .to_string(),
        );
        store.upsert(record).unwrap();
        (store, path, target)
    }

    /// What the fixed desktop cancel/remove paths delete for a direct
    /// job's stored target: the partial file and its checkpoint
    /// sidecar. (The target itself never exists yet for an unfinished
    /// job, and a direct job has no HLS/DASH work dirs or yt-dlp
    /// fragments — the desktop deleter covers those too.)
    fn delete_direct_resume_files(target: &Path) {
        let _ = fs::remove_file(partial_download_path(target));
        let _ = fs::remove_file(partial_download_metadata_path(target));
    }

    #[test]
    fn cancelled_job_with_files_left_behind_is_resurrected_as_new_interrupted_job() {
        // M-20 mechanism, pinned: a Cancelled row no longer points at
        // its target (update_state clears it), so has_target cannot
        // see the leftover checkpoint — import_orphans re-imports it
        // as a brand-new Interrupted row with a fresh id. This is the
        // hole the desktop cancel must close by deleting the resume
        // files; if this test ever stops resurrecting, the delete is
        // no longer load-bearing.
        let dir = test_dir("cancel-resurrect");
        let (mut store, path, _target) = seed_live_direct_job(&dir, "job-cancel");
        assert!(store
            .update_state("job-cancel", JobState::Cancelled, Some("Cancelled"), None)
            .unwrap());
        let row = store.get("job-cancel").unwrap();
        assert_eq!(row.state, JobState::Cancelled);
        assert!(
            row.target_path.is_none(),
            "a cancelled row clears its target"
        );
        // Simulate a restart: reload the store, then run the orphan import.
        let (mut reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let imported = reloaded.import_orphans(&dir).unwrap();
        assert_eq!(imported.len(), 1, "the leftover checkpoint is re-imported");
        assert_eq!(imported[0].state, JobState::Interrupted);
        assert_ne!(
            imported[0].id, "job-cancel",
            "resurrection mints a fresh id"
        );
        assert_eq!(imported[0].url, "https://example.com/archive.zip");
        assert_eq!(reloaded.all().len(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cancelled_job_whose_resume_files_were_deleted_is_not_resurrected() {
        // M-20 regression: the fixed cancel deletes the stored
        // target's resume files, so the next startup's orphan import
        // finds nothing to resurrect and the cancelled job stays gone.
        let dir = test_dir("cancel-no-resurrect");
        let (mut store, path, target) = seed_live_direct_job(&dir, "job-cancel");
        assert!(store
            .update_state("job-cancel", JobState::Cancelled, Some("Cancelled"), None)
            .unwrap());
        delete_direct_resume_files(&target);
        let (mut reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let imported = reloaded.import_orphans(&dir).unwrap();
        assert!(
            imported.is_empty(),
            "no checkpoint left, nothing to resurrect: {imported:?}"
        );
        assert_eq!(reloaded.all().len(), 1);
        assert_eq!(
            reloaded.get("job-cancel").unwrap().state,
            JobState::Cancelled
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn removed_job_with_files_left_behind_is_resurrected_as_new_interrupted_job() {
        // M-20 mechanism, remove_job half: dropping the row alone
        // leaves the checkpoint behind, and the next startup's orphan
        // import resurrects it as a brand-new Interrupted job — the
        // same hole as the cancel path, which is why remove_job must
        // delete the stored target's resume files too.
        let dir = test_dir("remove-resurrect");
        let (mut store, path, _target) = seed_live_direct_job(&dir, "job-remove");
        assert!(store.remove("job-remove").unwrap());
        assert!(store.get("job-remove").is_none());
        let (mut reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let imported = reloaded.import_orphans(&dir).unwrap();
        assert_eq!(imported.len(), 1, "the leftover checkpoint is re-imported");
        assert_eq!(imported[0].state, JobState::Interrupted);
        assert_ne!(
            imported[0].id, "job-remove",
            "resurrection mints a fresh id"
        );
        assert_eq!(reloaded.all().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn removed_job_whose_resume_files_were_deleted_is_not_resurrected() {
        // M-20 regression, remove_job half: the fixed remove deletes
        // the stored target's resume files together with the row, so
        // the next startup's orphan import finds nothing to resurrect.
        let dir = test_dir("remove-no-resurrect");
        let (mut store, path, target) = seed_live_direct_job(&dir, "job-remove");
        assert!(store.remove("job-remove").unwrap());
        delete_direct_resume_files(&target);
        let (mut reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let imported = reloaded.import_orphans(&dir).unwrap();
        assert!(
            imported.is_empty(),
            "no checkpoint left, nothing to resurrect: {imported:?}"
        );
        assert!(reloaded.all().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn upsert_never_stores_session_for_terminal_jobs() {
        let dir = test_dir("upsert-terminal-session");
        let (mut store, path) = store_in(&dir);
        // A terminal record upserted with a session — exactly what the
        // native mirror used to do on every poll — must not land the
        // session in the store, for any terminal state.
        for (id, state) in [
            ("t-completed", JobState::Completed),
            ("t-failed", JobState::Failed),
            ("t-cancelled", JobState::Cancelled),
        ] {
            let mut record = sample_record(id);
            record.state = state;
            record.session = Some(sample_session());
            store.upsert(record).unwrap();
            assert_eq!(
                store.get(id).unwrap().session,
                None,
                "a {state:?} row must not keep its bearer session"
            );
        }
        // Nothing was persisted either: the file must not contain the
        // cookie value anywhere.
        assert!(
            !fs::read_to_string(&path).unwrap().contains("sessionid=abc123"),
            "jobs.json must not hold a terminal job's cookies"
        );
        // Live rows are untouched: Downloading, Paused, Queued and
        // Interrupted all keep their session, including on reload.
        for (id, state) in [
            ("l-downloading", JobState::Downloading),
            ("l-paused", JobState::Paused),
            ("l-queued", JobState::Queued),
            ("l-interrupted", JobState::Interrupted),
        ] {
            let mut record = sample_record(id);
            record.state = state;
            record.session = Some(sample_session());
            store.upsert(record).unwrap();
            assert!(
                store.get(id).unwrap().session.is_some(),
                "a {state:?} row must keep its session"
            );
        }
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        assert!(
            reloaded.get("l-downloading").unwrap().session.is_some(),
            "a live session must survive save/load"
        );
        // Purge: a live row with a session, then a Failed mirror upsert
        // — with the session (host did not scrub it) or without (host
        // did) — drops the session an older build already persisted.
        let mut failed = sample_record("l-downloading");
        failed.state = JobState::Failed;
        failed.session = Some(sample_session());
        store.upsert(failed).unwrap();
        assert_eq!(store.get("l-downloading").unwrap().session, None);
        let mut live = sample_record("l-paused");
        live.state = JobState::Downloading;
        live.session = Some(sample_session());
        store.upsert(live).unwrap();
        let mut failed_nosession = sample_record("l-paused");
        failed_nosession.state = JobState::Failed;
        failed_nosession.session = None;
        store.upsert(failed_nosession).unwrap();
        assert_eq!(store.get("l-paused").unwrap().session, None);
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        assert_eq!(reloaded.get("l-downloading").unwrap().session, None);
        assert_eq!(reloaded.get("l-paused").unwrap().session, None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_direct_orphan_from_checkpoint() {
        let dir = test_dir("import-direct");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        // A direct checkpoint + partial file, as the engine writes them.
        fs::write(
            downloads.join("archive.zip.thunderload.part.meta.json"),
            r#"{"url":"https://example.com/archive.zip","etag":"abc","last_modified":null,"total":1000}"#,
        )
        .unwrap();
        fs::write(downloads.join("archive.zip.thunderload.part"), vec![0u8; 400]).unwrap();
        let (mut store, _) = store_in(&dir);
        let imported = store.import_orphans(&downloads).unwrap();
        assert_eq!(imported.len(), 1);
        let row = &imported[0];
        assert_eq!(row.kind, JobKind::Direct);
        assert_eq!(row.state, JobState::Interrupted);
        assert_eq!(row.url, "https://example.com/archive.zip");
        assert_eq!(row.total, Some(1000));
        assert_eq!(row.downloaded, 400);
        assert_eq!(row.name, "archive.zip");
        assert_eq!(
            row.target_path.as_deref(),
            Some(downloads.join("archive.zip").to_string_lossy().as_ref())
        );
        // Checkpoint files are never deleted by import.
        assert!(downloads.join("archive.zip.thunderload.part.meta.json").exists());
        assert!(downloads.join("archive.zip.thunderload.part").exists());
        // Re-import finds nothing new.
        assert!(store.import_orphans(&downloads).unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_hls_orphan_reads_segment_counts_from_checkpoint() {
        let dir = test_dir("import-hls");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        let work = downloads.join("video.mp4.thunderload.hls");
        fs::create_dir_all(&work).unwrap();
        fs::write(work.join("video-init"), b"init").unwrap();
        fs::write(work.join("video-000000"), b"s0").unwrap();
        fs::write(work.join("video-000001"), b"s1").unwrap();
        fs::write(
            downloads.join("video.mp4.thunderload.part.meta.json"),
            r#"{"version":1,"playlist_url":"https://cdn.example.com/master.m3u8","media_url":"https://cdn.example.com/media.m3u8","audio_playlist_url":null,"referer":null,"extension":"mp4","video_init":{"url":"https://cdn.example.com/init.mp4","range":null},"video_segments":[{"url":"https://cdn.example.com/s0.m4s","range":null},{"url":"https://cdn.example.com/s1.m4s","range":null},{"url":"https://cdn.example.com/s2.m4s","range":null}],"video_init_done":true,"video_done":[0,1],"audio_init":null,"audio_segments":[],"audio_init_done":false,"audio_done":[]}"#,
        )
        .unwrap();
        let (mut store, _) = store_in(&dir);
        let imported = store.import_orphans(&downloads).unwrap();
        assert_eq!(imported.len(), 1);
        let row = &imported[0];
        assert_eq!(row.kind, JobKind::Hls);
        assert_eq!(row.state, JobState::Interrupted);
        assert_eq!(row.url, "https://cdn.example.com/master.m3u8");
        assert_eq!(row.segments_done, Some(3), "init + 2 segments");
        assert_eq!(row.segments_total, Some(4), "init + 3 segments");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_dash_orphan_counts_segment_files_on_disk() {
        let dir = test_dir("import-dash");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        let work = downloads.join("video.mp4.thunderload.dash");
        fs::create_dir_all(&work).unwrap();
        fs::write(work.join("video-000000.segment"), b"init").unwrap();
        fs::write(work.join("video-000001.segment"), b"s0").unwrap();
        fs::write(work.join("video-000002.segment.tmp"), b"partial").unwrap();
        fs::write(
            downloads.join("video.mp4.thunderload.part.meta.json"),
            r#"{"version":1,"manifest_url":"https://cdn.example.com/manifest.mpd","representation_id":"v-720p","audio_representation_id":"a-en","referer":null,"video_tracks":[{"mime_type":"video/mp4","initialization_url":"https://cdn.example.com/init.mp4","initialization_range":null,"segment_urls":["https://cdn.example.com/s0.m4s","https://cdn.example.com/s1.m4s"],"segment_ranges":[null,null]}],"audio_tracks":[{"mime_type":"audio/mp4","initialization_url":"https://cdn.example.com/ainit.mp4","initialization_range":null,"segment_urls":["https://cdn.example.com/a0.m4s"],"segment_ranges":[null]}],"multi_period":false}"#,
        )
        .unwrap();
        let (mut store, _) = store_in(&dir);
        let imported = store.import_orphans(&downloads).unwrap();
        assert_eq!(imported.len(), 1);
        let row = &imported[0];
        assert_eq!(row.kind, JobKind::Dash);
        assert_eq!(row.url, "https://cdn.example.com/manifest.mpd");
        assert_eq!(row.representation_id.as_deref(), Some("v-720p"));
        assert_eq!(row.audio_representation_id.as_deref(), Some("a-en"));
        // Planned: video init + 2 media + audio init + 1 media = 5.
        assert_eq!(row.segments_total, Some(5));
        // On disk: 2 finished `.segment` files (the .tmp is in-progress, not done).
        assert_eq!(row.segments_done, Some(2));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_skips_targets_that_already_have_a_row() {
        let dir = test_dir("import-skip");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        fs::write(
            downloads.join("a.zip.thunderload.part.meta.json"),
            r#"{"url":"https://example.com/a.zip","total":10}"#,
        )
        .unwrap();
        let (mut store, _) = store_in(&dir);
        let mut existing = sample_record("existing");
        existing.target_path = Some(downloads.join("a.zip").to_string_lossy().to_string());
        store.upsert(existing).unwrap();
        assert!(store.import_orphans(&downloads).unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    /// A bare `.part` file has no checkpoint and therefore no URL
    /// anywhere, so it can never be resumed: it is not imported as a
    /// job (Slice 7a, Gemini 15d). The file itself is left on disk
    /// untouched. Before the fix this imported an Interrupted row with
    /// an empty URL whose Resume button could only fail.
    #[test]
    fn import_skips_partial_without_checkpoint() {
        let dir = test_dir("import-partial-only");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        fs::write(downloads.join("lonely.bin.thunderload.part"), vec![0u8; 77]).unwrap();
        let (mut store, _) = store_in(&dir);
        assert!(store.import_orphans(&downloads).unwrap().is_empty());
        assert!(store.all().is_empty());
        // The partial file is never deleted by import.
        assert!(downloads.join("lonely.bin.thunderload.part").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// A checkpoint sidecar that deserializes with an empty URL is the
    /// same defect as a bare partial: nothing to resume from.
    #[test]
    fn import_skips_checkpoint_with_empty_url() {
        let dir = test_dir("import-empty-url");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        fs::write(
            downloads.join("empty.bin.thunderload.part.meta.json"),
            r#"{"url":"","total":10}"#,
        )
        .unwrap();
        fs::write(downloads.join("empty.bin.thunderload.part"), vec![0u8; 10]).unwrap();
        let (mut store, _) = store_in(&dir);
        assert!(store.import_orphans(&downloads).unwrap().is_empty());
        assert!(store.all().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_ignores_unknown_checkpoint_formats_and_missing_dirs() {
        let dir = test_dir("import-unknown");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        fs::write(
            downloads.join("weird.bin.thunderload.part.meta.json"),
            r#"{"something_else": true}"#,
        )
        .unwrap();
        let (mut store, _) = store_in(&dir);
        assert!(store.import_orphans(&downloads).unwrap().is_empty());
        assert!(store.import_orphans(&dir.join("no-such-dir")).unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn refresh_segments_reads_the_checkpoint() {
        let dir = test_dir("refresh-segments");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        fs::write(
            downloads.join("v.mp4.thunderload.part.meta.json"),
            r#"{"version":1,"playlist_url":"https://cdn.example.com/m.m3u8","media_url":"https://cdn.example.com/m.m3u8","audio_playlist_url":null,"referer":null,"extension":"mp4","video_init":null,"video_segments":[{"url":"https://cdn.example.com/s0.ts","range":null},{"url":"https://cdn.example.com/s1.ts","range":null}],"video_init_done":false,"video_done":[0],"audio_init":null,"audio_segments":[],"audio_init_done":false,"audio_done":[]}"#,
        )
        .unwrap();
        let (mut store, _) = store_in(&dir);
        let mut record = sample_record("h");
        record.kind = JobKind::Hls;
        record.target_path = Some(downloads.join("v.mp4").to_string_lossy().to_string());
        store.upsert(record).unwrap();
        assert!(store.refresh_segments("h").unwrap());
        let row = store.get("h").unwrap();
        assert_eq!(row.segments_done, Some(1));
        assert_eq!(row.segments_total, Some(2));
        // Second call with no change does not rewrite.
        assert!(!store.refresh_segments("h").unwrap());
        // Direct rows have no segments.
        let mut direct = sample_record("d");
        direct.kind = JobKind::Direct;
        store.upsert(direct).unwrap();
        assert!(!store.refresh_segments("d").unwrap());
        assert!(!store.refresh_segments("ghost").unwrap());
        let _ = fs::remove_dir_all(&dir);
    }

    // B-01: the handover status guard, decided by `native_handover_decision`.
    #[test]
    fn native_handover_decision_allows_only_interrupted() {
        assert!(native_handover_decision(Some("Interrupted")).is_ok());
        // Live statuses: the companion may still own the job.
        for status in ["Downloading", "Paused", "Queued", "Failed", "Stalled"] {
            let error =
                native_handover_decision(Some(status)).expect_err("live status must refuse");
            assert!(
                error.contains("still active in the browser"),
                "{status}: {error}"
            );
        }
        // Finished statuses: nothing to hand over.
        for status in ["Completed", "Cancelled"] {
            let error =
                native_handover_decision(Some(status)).expect_err("finished status must refuse");
            assert!(
                !error.contains("still active in the browser"),
                "{status}: {error}"
            );
        }
        // No usable status at all: the download is unknown.
        for status in [None, Some("")] {
            let error = native_handover_decision(status).expect_err("unknown download must refuse");
            assert!(error.contains("is unknown"), "{status:?}: {error}");
        }
    }

    /// Writes a companion state file plus its control files, in the exact
    /// shape the native host writes (`.native-jobs/{id}.json`).
    fn write_native_fixture(directory: &Path, id: &str, status: &str) {
        fs::create_dir_all(directory).expect("create native-jobs dir");
        let state = serde_json::json!({
            "id": id,
            "status": status,
            "name": "archive.zip",
            "url": "https://example.com/archive.zip",
            "targetPath": "/tmp/archive.zip",
            "downloaded": 1234,
            "total": 10000,
            "session": {
                "cookies": "sessionid=abc123; token=xyz",
                "referer": "https://example.com/watch",
                "userAgent": "TestAgent/1.0",
                "origin": "https://example.com",
            },
        });
        fs::write(
            directory.join(format!("{id}.json")),
            serde_json::to_vec(&state).unwrap(),
        )
        .unwrap();
        fs::write(directory.join(format!("{id}.control")), b"").unwrap();
        fs::write(directory.join(format!("{id}.control.tmp")), b"").unwrap();
    }

    /// Replays the `handover_native_download` command's steps — read the
    /// state file, decide, flip the store row, delete the files, sweep a
    /// stale `Native` mirror row — using the production decision function
    /// and the real `JobStore`. The Tauri command itself cannot run on
    /// this machine (no GTK), so this pins the logic the command wires
    /// together; the wiring itself is verified by the Windows live
    /// re-test, not here.
    fn simulate_handover(
        store: &mut JobStore,
        directory: &Path,
        job_id: &str,
        plant_stale_mirror_row: bool,
    ) -> Result<(), String> {
        let bare_id = job_id.strip_prefix("native-").unwrap_or(job_id);
        let job_path = directory.join(format!("{bare_id}.json"));
        let status = fs::read(&job_path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .and_then(|job| {
                job.get("status")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
            });
        native_handover_decision(status.as_deref()).map_err(str::to_string)?;
        if let Some(mut record) = store.get(job_id).or_else(|| store.get(bare_id)).cloned() {
            let old_id = record.id.clone();
            record.id = job_id.to_string();
            record.origin = JobOrigin::Desktop;
            record.state = JobState::Queued;
            record.detail = "Recovering browser checkpoint in desktop engine".to_string();
            record.error = None;
            if store.upsert(record).is_ok() && old_id != job_id {
                let _ = store.remove(&old_id);
            }
        }
        if plant_stale_mirror_row {
            // A concurrent poll that read the state file before the
            // delete mirrors a fresh Native row under the bare id.
            let mut stale = sample_record(bare_id);
            stale.origin = JobOrigin::Native;
            stale.state = JobState::Interrupted;
            let _ = store.upsert(stale);
        }
        for path in [
            job_path.clone(),
            directory.join(format!("{bare_id}.control")),
            directory.join(format!("{bare_id}.control.tmp")),
        ] {
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        if !job_path.try_exists().unwrap_or(true) {
            if store
                .get(bare_id)
                .map(|record| record.origin == JobOrigin::Native)
                .unwrap_or(false)
            {
                let _ = store.remove(bare_id);
            }
        }
        Ok(())
    }

    #[test]
    fn native_handover_simulation_covers_live_unknown_and_interrupted() {
        let dir = test_dir("handover-simulation");
        let native_dir = dir.join(".native-jobs");
        let (mut store, _) = store_in(&dir);

        // (a) Live Downloading job: refused, files and row intact.
        let live_id = "9fa8dd1a-69a1-43d2-9fa4-10b4c2b0ad32";
        write_native_fixture(&native_dir, live_id, "Downloading");
        let mut live = sample_record(live_id);
        live.origin = JobOrigin::Native;
        live.state = JobState::Downloading;
        live.session = Some(sample_session());
        store.upsert(live).unwrap();
        let error = simulate_handover(&mut store, &native_dir, live_id, false)
            .expect_err("live handover must refuse");
        assert!(error.contains("still active in the browser"), "{error}");
        assert!(native_dir.join(format!("{live_id}.json")).exists());
        assert!(native_dir.join(format!("{live_id}.control")).exists());
        assert!(native_dir.join(format!("{live_id}.control.tmp")).exists());
        let row = store.get(live_id).expect("live row must survive");
        assert_eq!(row.origin, JobOrigin::Native);
        assert_eq!(row.state, JobState::Downloading);
        assert!(
            row.session.is_some(),
            "refused handover must keep the session"
        );

        // (b) Unknown id: refused, nothing created or deleted.
        let error = simulate_handover(&mut store, &native_dir, "no-such-download", false)
            .expect_err("unknown handover must refuse");
        assert!(error.contains("is unknown"), "{error}");
        assert_eq!(
            store.all().len(),
            1,
            "unknown handover must not touch the store"
        );

        // (c) Interrupted job, bare-id caller: succeeds exactly as before.
        let dead_id = "7b3e1f9a-2c4d-4a8b-9e0f-1a2b3c4d5e6f";
        write_native_fixture(&native_dir, dead_id, "Interrupted");
        let mut dead = sample_record(dead_id);
        dead.origin = JobOrigin::Native;
        dead.state = JobState::Interrupted;
        dead.session = Some(sample_session());
        store.upsert(dead).unwrap();
        simulate_handover(&mut store, &native_dir, dead_id, false)
            .expect("interrupted handover must succeed");
        assert!(!native_dir.join(format!("{dead_id}.json")).exists());
        assert!(!native_dir.join(format!("{dead_id}.control")).exists());
        assert!(!native_dir.join(format!("{dead_id}.control.tmp")).exists());
        let row = store.get(dead_id).expect("handed-over row must survive");
        assert_eq!(row.origin, JobOrigin::Desktop);
        assert_eq!(row.state, JobState::Queued);
        assert!(
            row.session.is_some(),
            "handover must preserve the browser session"
        );

        // (c2) Prefixed caller plus a concurrent poll: the stale mirror
        // row re-inserted under the bare id is swept; the desktop row
        // under the prefixed id is kept, session included.
        let race_id = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
        write_native_fixture(&native_dir, race_id, "Interrupted");
        let mut race = sample_record(race_id);
        race.origin = JobOrigin::Native;
        race.state = JobState::Interrupted;
        race.session = Some(sample_session());
        store.upsert(race).unwrap();
        simulate_handover(&mut store, &native_dir, &format!("native-{race_id}"), true)
            .expect("prefixed interrupted handover must succeed");
        let row = store
            .get(&format!("native-{race_id}"))
            .expect("desktop row must survive");
        assert_eq!(row.origin, JobOrigin::Desktop);
        assert_eq!(row.state, JobState::Queued);
        assert!(row.session.is_some(), "handover must preserve the session");
        assert!(
            store.get(race_id).is_none(),
            "stale Native mirror row must be swept"
        );
        assert!(!native_dir.join(format!("{race_id}.json")).exists());

        // Completed job: refused, files intact.
        let done_id = "f0e1d2c3-b4a5-4678-89ab-cdef01234567";
        write_native_fixture(&native_dir, done_id, "Completed");
        simulate_handover(&mut store, &native_dir, done_id, false)
            .expect_err("completed handover must refuse");
        assert!(native_dir.join(format!("{done_id}.json")).exists());

        let _ = fs::remove_dir_all(&dir);
    }
}
