//! Durable job database.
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
//! mechanism in this codebase (checkpoint sidecars). Adding
//! rusqlite would pull a C
//! SQLite build into every platform's CI for no measurable benefit at
//! this scale. If the job count ever grows into the thousands, the
//! `save`/`load` boundary is the only place that needs to change.
//!
//! Crash safety: a torn write can only ever leave the *previous* complete
//! `jobs.json` (rename is atomic) or a leftover `.tmp` file, which is
//! ignored on load. A corrupt `jobs.json` is moved aside to
//! `jobs.json.corrupt-<millis>` and the store starts empty instead of
//! crashing the app — the checkpoints on disk are untouched, so the
//! orphan import can re-discover those jobs. A `jobs.json` that
//! exists but cannot be read is never moved or overwritten: the
//! store starts empty in memory and refuses every save for the run,
//! so the intact file survives until a later run can read it.
//! Sessions an older build left on finished rows are stripped on
//! load and the file rewritten then, not left for a later mutation.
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
    /// Started from the browser extension over ThunderLink. Rows
    /// written by older builds carry "native" here; the alias
    /// keeps them loading.
    #[serde(alias = "native")]
    Browser,
}

/// How a scheduled download repeats. `None` on the row means
/// the existing one-shot behaviour: fire once at `scheduled_at_ms`
/// and never again. Serialized lowercase ("daily" / "weekly") so the
/// frontend passes the same words back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Recurrence {
    Daily,
    Weekly,
}

/// Milliseconds in one day. Recurrence math works in whole days
/// anchored to UTC: a daily series fires at the same UTC time of day,
/// a weekly series on the same UTC weekday. In a zone with daylight
/// saving the local fire time shifts by the DST offset on transition
/// days — the engine has no time-zone database (and no chrono
/// dependency), so this is the documented trade-off, not a silent
/// bug. Zones without DST (including the user's) are unaffected.
pub const MS_PER_DAY: u64 = 86_400_000;
const MS_PER_WEEK: u64 = MS_PER_DAY * 7;

/// Default cap on consecutive failed scheduled starts for a recurring
/// series: when the cap is hit the series stops instead of
/// retrying forever. `recurrence_max_retries: None` on the row means
/// this default.
pub const DEFAULT_RECURRENCE_MAX_RETRIES: u32 = 3;

/// Weekday (0 = Sunday .. 6 = Saturday) of a day count since the Unix
/// epoch. 1970-01-01 was a Thursday (4).
fn weekday_of_days(days_since_epoch: u64) -> u8 {
    ((days_since_epoch + 4) % 7) as u8
}

/// First occurrence strictly after `after_ms` on the series grid.
/// The grid is anchored at `anchor_ms` (the first scheduled start):
/// daily means every 24 h at the anchor's UTC time of day; weekly
/// means the stored weekday (falling back to the anchor's weekday
/// when it is missing or out of range) at the anchor's UTC time of
/// day. Occurrences the app was closed for are skipped, never fired
/// as a backlog — the result is always after `after_ms`. None only
/// when the arithmetic overflows (an anchor near u64::MAX).
pub fn next_occurrence(
    recurrence: Recurrence,
    weekday: Option<u8>,
    anchor_ms: u64,
    after_ms: u64,
) -> Option<u64> {
    let time_of_day = anchor_ms % MS_PER_DAY;
    match recurrence {
        Recurrence::Daily => {
            // Before the anchor the first grid point is the anchor
            // itself (it is the first scheduled start).
            if after_ms < anchor_ms {
                return Some(anchor_ms);
            }
            let elapsed = after_ms - anchor_ms;
            let days = elapsed / MS_PER_DAY + 1;
            anchor_ms.checked_add(days.checked_mul(MS_PER_DAY)?)
        }
        Recurrence::Weekly => {
            let target = weekday
                .filter(|day| *day <= 6)
                .unwrap_or_else(|| weekday_of_days(anchor_ms / MS_PER_DAY));
            let after_day = after_ms / MS_PER_DAY;
            let after_weekday = weekday_of_days(after_day);
            let delta_days = u64::from((target + 7 - after_weekday) % 7);
            let mut candidate = (after_day + delta_days) * MS_PER_DAY + time_of_day;
            if candidate <= after_ms {
                candidate = candidate.checked_add(MS_PER_WEEK)?;
            }
            Some(candidate)
        }
    }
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
    /// A live HLS recording: the partial file IS the
    /// recording, there is no checkpoint and no resume — pause is
    /// terminal, cancel never deletes the target, and a restart never
    /// re-records over it. False for every other kind, and for rows
    /// written before this flag existed.
    pub live: bool,
    /// Parallel connections this job started with. Recorded at
    /// (re)start so a resume after an app restart keeps the original
    /// count instead of the live setting. None for rows written
    /// before this was recorded, and for kinds with no connection
    /// count (live HLS, yt-dlp).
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
    /// For a recurring series this is always the NEXT occurrence —
    /// armed by `advance_schedule` when the previous one fires.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled_at_ms: Option<u64>,
    /// When this queued job became due now even though
    /// `scheduled_at_ms` still points at a future run: a resume the
    /// user asked for while every parallel slot was taken, or a
    /// recurring occurrence whose schedule already advanced to the
    /// next run before its start command ran. Presence is the due
    /// signal, the value only records when it was set. Cleared when
    /// the job leaves the queue, so a row waiting for its next
    /// scheduled run never carries one. Rows written before this
    /// field existed load without it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_due_at_ms: Option<u64>,
    /// Recurrence of a scheduled download: None is the
    /// existing one-shot behaviour. Old rows without these fields
    /// load as one-shot (the struct-level serde default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recurrence: Option<Recurrence>,
    /// Weekday of the series (0 = Sunday .. 6 = Saturday), only for
    /// a weekly recurrence. The frontend derives it from the first
    /// start time; the engine falls back to the anchor's weekday
    /// when it is missing or out of range.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recurrence_weekday: Option<u8>,
    /// Series end (ms since epoch): no occurrence at or after this
    /// instant fires. None means the series repeats indefinitely.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recurrence_end_ms: Option<u64>,
    /// Cap on consecutive failed scheduled starts for this series.
    /// None means the default (`DEFAULT_RECURRENCE_MAX_RETRIES`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recurrence_max_retries: Option<u32>,
    /// Consecutive failed scheduled starts so far. Reset to 0 by
    /// any start that gets as far as `start_job`.
    pub recurrence_retries: u32,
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
            queued_due_at_ms: None,
            recurrence: None,
            recurrence_weekday: None,
            recurrence_end_ms: None,
            recurrence_max_retries: None,
            recurrence_retries: 0,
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

    /// True when this row carries a recurring schedule.
    pub fn is_recurring(&self) -> bool {
        self.recurrence.is_some()
    }

    /// True when the dispatcher should start this row as soon as a
    /// parallel slot frees: it is queued and either due now by
    /// `queued_due_at_ms` or its scheduled time has come (or it has
    /// no schedule at all). A queued row waiting for a future
    /// scheduled run is not due and holds no slot.
    pub fn is_due_queued(&self, now_ms: u64) -> bool {
        self.state == JobState::Queued
            && (self.queued_due_at_ms.is_some()
                || self.scheduled_at_ms.map_or(true, |at| at <= now_ms))
    }

    /// The retry cap for this series: the stored value, or the
    /// default when the row carries none.
    pub fn recurrence_retry_cap(&self) -> u32 {
        self.recurrence_max_retries
            .unwrap_or(DEFAULT_RECURRENCE_MAX_RETRIES)
    }

    /// The next run this series will fire, or None when it will not
    /// fire again: one-shot, no armed time, or the next grid point
    /// is at or past the series end. A stale armed time is
    /// recomputed from the grid, so a missed occurrence never arms
    /// a time in the past.
    fn next_recurring_run(&self, now: u64) -> Option<u64> {
        let recurrence = self.recurrence?;
        let armed = self.scheduled_at_ms?;
        let next = if armed > now {
            armed
        } else {
            next_occurrence(recurrence, self.recurrence_weekday, armed, now)?
        };
        if self.recurrence_end_ms.is_some_and(|end| next >= end) {
            return None;
        }
        Some(next)
    }

    /// True when this row is finished for good: cancelled, or a
    /// completed or failed occurrence with no next run left. Such a
    /// row must not keep its browser session, in memory or on disk.
    /// A finished recurring occurrence with a next run is not
    /// finished for good: that run needs the session.
    fn finished_without_next_run(&self, now: u64) -> bool {
        match self.state {
            JobState::Completed | JobState::Failed => self.next_recurring_run(now).is_none(),
            JobState::Cancelled => true,
            _ => false,
        }
    }

    /// Drops every recurrence field and the armed start time: the
    /// series is over (ended, cancelled, or failed too often).
    fn clear_schedule(&mut self) {
        self.recurrence = None;
        self.recurrence_weekday = None;
        self.recurrence_end_ms = None;
        self.recurrence_max_retries = None;
        self.recurrence_retries = 0;
        self.scheduled_at_ms = None;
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
    /// Why saving is blocked for this run, set only when load found
    /// an existing file it could not read. The in-memory store is
    /// empty then, so any save would replace the intact file with
    /// just this run's rows and destroy every stored job, live
    /// sessions included. Blocking every save keeps the file
    /// untouched until a later run can read it again.
    load_read_error: Option<String>,
}

/// Test seam for the persist-failure log: `persist`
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
    /// store starts empty, so a bad write can never wedge the app. A
    /// file that exists but cannot be read (locked, permissions)
    /// also starts empty in memory, but saving stays blocked for
    /// the run: the file is intact, and the next save would
    /// otherwise overwrite every stored row with this run's rows
    /// alone. Sessions an older build left on finished rows are
    /// stripped and the file rewritten during load, so the cookies
    /// do not sit on disk waiting for a mutation that may never
    /// come. The second return value carries the note, if any, for
    /// the caller to log and show.
    pub fn load(path: &Path, progress_throttle: Duration) -> (Self, Option<String>) {
        let mut store = Self {
            path: path.to_path_buf(),
            jobs: Vec::new(),
            progress_throttle,
            last_progress_save: HashMap::new(),
            load_read_error: None,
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
            // NotADirectory means a path component is a plain file,
            // so no jobs.json exists there to protect; saving then
            // fails on its own if the path is still blocked.
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                (store, None)
            }
            Err(error) => {
                let note = format!(
                    "Could not read job store {}: {error}; job history will not be saved this run, so the existing file is left untouched",
                    path.display()
                );
                store.load_read_error = Some(note.clone());
                (store, Some(note))
            }
            Ok(text) => match serde_json::from_str::<JobStoreFile>(&text) {
                Ok(file) => {
                    store.jobs = file.jobs;
                    // An older build could leave a session on a
                    // finished row, and nothing would ever rewrite
                    // the file to remove it: a no-change state
                    // update saves nothing. Strip it here and
                    // rewrite at once. A finished recurring row
                    // with a next run keeps its session, exactly
                    // as the finish itself left it.
                    let now = now_ms();
                    let mut purged = false;
                    for job in store.jobs.iter_mut() {
                        if job.session.is_some() && job.finished_without_next_run(now) {
                            job.session = None;
                            purged = true;
                        }
                    }
                    if !purged {
                        return (store, None);
                    }
                    match store.save() {
                        Ok(()) => (store, None),
                        Err(error) => (
                            store,
                            Some(format!(
                                "Could not remove finished jobs' browser sessions from {}: {error}",
                                path.display()
                            )),
                        ),
                    }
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
    /// `.tmp`, which load ignores). Refused outright when load
    /// could not read the existing file: this store started empty,
    /// so writing would destroy the rows still in that file. The
    /// refusal is an ordinary save error, so every mutator rolls
    /// back and the desktop records it for its warning banner the
    /// same way it records any failed save.
    pub fn save(&self) -> io::Result<()> {
        if let Some(error) = &self.load_read_error {
            return Err(io::Error::other(error.clone()));
        }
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
    /// tests can observe it. The message text is the log format and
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
        // must not put it back: without this, a re-upsert of a
        // terminal browser job would re-persist its cookies into
        // jobs.json until the user dismissed it. Stripping here
        // also purges a session an
        // older build already persisted: the stripped row differs from
        // the stored one, so the save rewrites it without the session.
        // Live rows are untouched: Downloading/Paused/Queued/Interrupted
        // jobs keep their session, including authenticated resume.
        // A finished recurring occurrence is the exception: the same
        // row re-queues for its next run, so it keeps the session
        // that run needs, but only while a next run exists.
        if record.finished_without_next_run(now_ms()) {
            record.session = None;
        }
        // The due-now marker only means anything on a queued row: a
        // row written in any other state must not keep one, or a
        // later reader would dispatch a job that already left the
        // queue.
        if record.state != JobState::Queued {
            record.queued_due_at_ms = None;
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
        // Starting is what the due-now marker was waiting for.
        record.queued_due_at_ms = None;
        if let Some(existing) = self.get(&record.id) {
            record.downloaded = existing.downloaded;
            record.total = existing.total;
            record.percent = existing.percent;
            record.segments_done = existing.segments_done;
            record.segments_total = existing.segments_total;
            // A recurring series keeps its schedule across a (re)start
            // the next occurrence was armed by
            // `advance_schedule` before this start, and the fresh
            // record carries no schedule (the frontend passes none) —
            // without this the start would wipe the armed next run
            // and the series would silently die after its first fire.
            // A start that gets this far also breaks the failure
            // streak, so the retry count resets.
            if existing.recurrence.is_some() {
                record.recurrence = existing.recurrence;
                record.recurrence_weekday = existing.recurrence_weekday;
                record.recurrence_end_ms = existing.recurrence_end_ms;
                record.recurrence_max_retries = existing.recurrence_max_retries;
                record.recurrence_retries = 0;
                record.scheduled_at_ms = existing.scheduled_at_ms;
            }
            // A fresh record never carries a session (desktop-started
            // jobs have none; the stored one is loaded after start_job),
            // so a resume must not wipe the session a browser-started
            // job handed off earlier.
            if record.session.is_none() {
                record.session = existing.session.clone();
            }
            // Where a job came from does not change when it
            // (re)starts: a browser job queued by the parallel
            // limit and later started by the desktop dispatcher
            // stays a browser job, not a desktop one.
            record.origin = existing.origin;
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
            || error != job.error.as_deref()
            || (state != JobState::Queued && job.queued_due_at_ms.is_some());
        if !changed {
            return Ok(false);
        }
        // Snapshot-and-restore: a failed save must not leave the
        // in-memory row diverged from disk.
        let snapshot = self.jobs[index].clone();
        {
            let job = &mut self.jobs[index];
            job.state = state;
            if state != JobState::Queued {
                job.queued_due_at_ms = None;
            }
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
                // A recurring row re-queues for its next run, which
                // needs the session this occurrence used. Once no
                // next run exists the credential goes.
                if job.next_recurring_run(now_ms()).is_none() {
                    job.session = None;
                }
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
                // A cancelled series is over: its recurrence must not
                // keep re-arming it.
                job.clear_schedule();
            }
            if state == JobState::Failed {
                // A failed job can never resume from this row's session
                // either: the bearer credential must not sit in the
                // store once the job is terminal. A recurring row is
                // not done, though: its next run resumes the partial
                // this occurrence left, so it keeps the session
                // while a next run exists.
                if job.next_recurring_run(now_ms()).is_none() {
                    job.session = None;
                }
            }
        }
        if let Err(error) = self.persist("update_state") {
            self.jobs[index] = snapshot;
            return Err(error);
        }
        Ok(true)
    }

    /// Queues a resume the user asked for now: the row goes back to
    /// Queued with the due-now marker set, so the dispatcher starts
    /// it when a parallel slot frees and the slot gate counts it
    /// while it waits. Everything a resume needs is preserved,
    /// including `scheduled_at_ms`: for a recurring series that is
    /// the armed next run, which a resume of the current occurrence
    /// must not advance or lose. Returns false when the id is
    /// unknown or the row cannot resume (already downloading, or
    /// finished).
    pub fn queue_resume(&mut self, id: &str, detail: &str) -> io::Result<bool> {
        let Some(index) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok(false);
        };
        if !matches!(
            self.jobs[index].state,
            JobState::Queued | JobState::Paused | JobState::Failed | JobState::Interrupted
        ) {
            return Ok(false);
        }
        let snapshot = self.jobs[index].clone();
        {
            let job = &mut self.jobs[index];
            job.state = JobState::Queued;
            job.queued_due_at_ms = Some(now_ms());
            job.detail = detail.to_string();
            job.error = None;
            job.updated_at_ms = now_ms();
        }
        if let Err(error) = self.persist("queue_resume") {
            self.jobs[index] = snapshot;
            return Err(error);
        }
        Ok(true)
    }

    /// Records that a due-now queued job could not start: the
    /// marker clears so the row is not dispatched again on the next
    /// startup, and a row still Queued flips to Failed with the
    /// error, the same resting state a failed start leaves a
    /// one-shot job in. A recurring series keeps its armed next run
    /// either way. Returns false when the id is unknown or the row
    /// carries no marker (its start already recorded the outcome).
    pub fn fail_queued_due(&mut self, id: &str, error: &str) -> io::Result<bool> {
        let Some(index) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok(false);
        };
        if self.jobs[index].queued_due_at_ms.is_none() {
            return Ok(false);
        }
        let snapshot = self.jobs[index].clone();
        {
            let job = &mut self.jobs[index];
            job.queued_due_at_ms = None;
            if job.state == JobState::Queued {
                job.state = JobState::Failed;
                job.detail = "Could not start".to_string();
                job.error = Some(error.to_string());
                if job.next_recurring_run(now_ms()).is_none() {
                    job.session = None;
                }
            }
            job.updated_at_ms = now_ms();
        }
        if let Err(error) = self.persist("fail_queued_due") {
            self.jobs[index] = snapshot;
            return Err(error);
        }
        Ok(true)
    }

    /// Records live progress (bytes/percent). The in-memory row is always
    /// updated; the file is only rewritten when the per-job throttle has
    /// elapsed, so a busy download does not rewrite the store on every
    /// progress event. `segments_done`/`segments_total` are stored
    /// only when both arrive; a None pair
    /// means the transfer does not report segments, and must not wipe
    /// the last known counts. Returns true only when this call
    /// actually saved: a report inside the throttle window updates
    /// memory alone and returns false, as does an unknown id, so
    /// true always means a write reached disk.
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
            return Ok(true);
        }
        Ok(false)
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
    ///
    /// A recurring row is the exception: its occurrence died
    /// with the app, but the series must not die with it — it goes
    /// back to the queue for the armed next run (already the row's
    /// `scheduled_at_ms`), and the partial file stays, so the next
    /// run resumes it. A stale armed time (the app was closed past
    /// it) fires once on the next dispatcher pass — the same
    /// start-when-available the OS wake tasks use — and the advance
    /// then puts the series back on its grid.
    pub fn mark_interrupted_on_startup(&mut self) -> io::Result<usize> {
        let snapshot = self.jobs.clone();
        let mut flipped = 0;
        for job in self.jobs.iter_mut() {
            if job.state == JobState::Downloading {
                if job.recurrence.is_some() {
                    job.state = JobState::Queued;
                    job.detail = "App closed while downloading · next scheduled run resumes the partial file"
                        .to_string();
                } else {
                    job.state = JobState::Interrupted;
                    job.detail = "App closed while downloading · resume from the saved checkpoint".to_string();
                }
                job.queued_due_at_ms = None;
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

    /// Next run for the recurring row at `index`, or None when the
    /// row is not recurring or the series is over (the next grid
    /// point is at or past its end time — no occurrence fires at or
    /// after the end instant). A stale armed time (the app was
    /// closed past it) is recomputed from the series grid, so a
    /// missed occurrence never arms a time in the past. Pure: the
    /// caller clears the schedule when this returns None for an
    /// over series.
    fn recurring_next_run(&self, index: usize) -> Option<u64> {
        self.jobs[index].next_recurring_run(now_ms())
    }

    /// Flips the recurring row at `index` back to the queue for its
    /// next run. A completed occurrence starts fresh — progress and
    /// target are reset, each occurrence a fresh download, never a
    /// resume of the last one's finished file (the finished file
    /// itself stays on disk). A failed occurrence keeps its target
    /// and checkpoint instead: the engine preserved the partial so
    /// the next run resumes it, and clearing the reference here
    /// would orphan the checkpoint — the next startup would import
    /// it as a brand-new Interrupted row. The caller saves.
    fn requeue_row(&mut self, index: usize, next: u64) {
        let job = &mut self.jobs[index];
        // Read the state before overwriting it: only a failed
        // occurrence resumes its partial.
        let failed = job.state == JobState::Failed;
        job.state = JobState::Queued;
        job.downloaded = 0;
        job.percent = None;
        job.segments_done = None;
        job.segments_total = None;
        if !failed {
            job.target_path = None;
            job.checkpoint_path = None;
        }
        job.scheduled_at_ms = Some(next);
        job.queued_due_at_ms = None;
        job.detail = "Waiting for next scheduled run".to_string();
        job.error = None;
        job.updated_at_ms = now_ms();
    }

    /// Re-arms a recurring series after one occurrence fired.
    /// The next occurrence is computed from the fired time and
    /// stored as the row's `scheduled_at_ms`, so a crash after this
    /// call cannot lose the series — the next run is already armed.
    /// Idempotent: a second call for the same occurrence (the row
    /// already points past it) returns the armed time without
    /// advancing again, so a series never fires twice for one
    /// occurrence. A stale fired time (the app was closed past it)
    /// jumps straight to the next future grid point instead of
    /// arming a past time the dispatcher would fire at once.
    /// A queued row also gains the due-now marker: advancing moves
    /// `scheduled_at_ms` to the future next run before the start
    /// command runs, and without the marker that window would read
    /// as waiting for the next run instead of starting now, both
    /// to the parallel-slot gate and after a restart in between.
    /// Returns the next fire time, or None when there is none
    /// (one-shot job, unknown id, or the series reached its end —
    /// the schedule fields are cleared then). The second value is
    /// true only when this call's save reached disk: an unknown or
    /// one-shot row and an idempotent re-advance that changes
    /// nothing save nothing and return false, so a caller tracking
    /// store health never mistakes a no-op for a recovery.
    pub fn advance_schedule(
        &mut self,
        id: &str,
        fired_at_ms: u64,
    ) -> io::Result<(Option<u64>, bool)> {
        let Some(index) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok((None, false));
        };
        let job = &self.jobs[index];
        let Some(recurrence) = job.recurrence else {
            return Ok((None, false));
        };
        if let Some(armed) = job.scheduled_at_ms {
            if armed > fired_at_ms {
                // Already armed for this occurrence. A queued row
                // being dispatched still needs its due-now marker,
                // or the future armed time hides it from the gate.
                if job.state == JobState::Queued && job.queued_due_at_ms.is_none() {
                    let snapshot = self.jobs[index].clone();
                    self.jobs[index].queued_due_at_ms = Some(now_ms());
                    if let Err(error) = self.persist("advance_schedule") {
                        self.jobs[index] = snapshot;
                        return Err(error);
                    }
                    return Ok((Some(armed), true));
                }
                return Ok((Some(armed), false));
            }
        }
        let after = fired_at_ms.max(now_ms());
        let next = next_occurrence(recurrence, job.recurrence_weekday, fired_at_ms, after);
        let over = match next {
            None => true,
            Some(next) => job.recurrence_end_ms.is_some_and(|end| next >= end),
        };
        let snapshot = self.jobs[index].clone();
        if over {
            self.jobs[index].clear_schedule();
            // A finished row has no occurrence left to spend the
            // session on. A queued or running one is the last
            // occurrence and still needs it; its finish strips it.
            if matches!(
                self.jobs[index].state,
                JobState::Completed | JobState::Failed | JobState::Cancelled
            ) {
                self.jobs[index].session = None;
            }
        } else {
            self.jobs[index].scheduled_at_ms = next;
        }
        if self.jobs[index].state == JobState::Queued {
            self.jobs[index].queued_due_at_ms = Some(now_ms());
        }
        if let Err(error) = self.persist("advance_schedule") {
            self.jobs[index] = snapshot;
            return Err(error);
        }
        Ok((if over { None } else { next }, true))
    }

    /// Records a failed scheduled start for a recurring series.
    /// Each failure consumes one retry; the series stays
    /// armed for its next occurrence (already armed by
    /// `advance_schedule` at fire time) until the cap is hit, then
    /// the schedule is cleared and the row stays Failed so the user
    /// sees the stopped series. The returned time is the armed time
    /// while it is still future, otherwise the next grid point after
    /// now — a stale armed time (the advance at fire time failed, so
    /// the row still carries the fired past time) is recomputed,
    /// never returned verbatim, so the dispatcher waits for the real
    /// next run instead of firing at once. Returns the next fire
    /// time while the series continues, or None when it stopped (or
    /// the job is not a recurring series). The second value is true
    /// only when this call's save reached disk: an unknown or
    /// one-shot row saves nothing and returns false, while a series
    /// that stops here still saved its stopped state.
    pub fn note_schedule_failure(&mut self, id: &str) -> io::Result<(Option<u64>, bool)> {
        let Some(index) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok((None, false));
        };
        if self.jobs[index].recurrence.is_none() {
            return Ok((None, false));
        }
        let snapshot = self.jobs[index].clone();
        let cap = self.jobs[index].recurrence_retry_cap();
        self.jobs[index].recurrence_retries += 1;
        if self.jobs[index].recurrence_retries >= cap {
            self.jobs[index].clear_schedule();
            self.jobs[index].queued_due_at_ms = None;
            self.jobs[index].session = None;
            // The stopped series is a failed job, not a queued one
            // that will never fire: earlier failures already flipped
            // the row back to Queued, so say Failed here.
            self.jobs[index].state = JobState::Failed;
            self.jobs[index].detail = format!("Series stopped after {cap} failed starts");
            self.jobs[index].updated_at_ms = now_ms();
            if let Err(error) = self.persist("note_schedule_failure") {
                self.jobs[index] = snapshot;
                return Err(error);
            }
            return Ok((None, true));
        }
        // The armed time may be stale (the advance at fire time
        // failed, so the row still carries the fired past time):
        // return the armed time only while it is still future,
        // otherwise the next grid point after now — the same rule
        // `recurring_next_run` applies. Returning the stored past
        // time verbatim would have the dispatcher fire the series
        // at once instead of waiting for its next run.
        let next = match self.recurring_next_run(index) {
            Some(next) => next,
            None => {
                // No future grid point exists: the series ended
                // while the armed time went stale. Clear the
                // schedule and leave the row Failed, like the
                // cap-hit branch above.
                self.jobs[index].clear_schedule();
                self.jobs[index].queued_due_at_ms = None;
                self.jobs[index].session = None;
                self.jobs[index].state = JobState::Failed;
                self.jobs[index].detail = "Series ended".to_string();
                self.jobs[index].updated_at_ms = now_ms();
                if let Err(error) = self.persist("note_schedule_failure") {
                    self.jobs[index] = snapshot;
                    return Err(error);
                }
                return Ok((None, true));
            }
        };
        {
            let job = &mut self.jobs[index];
            // Only a row no live task owns goes back to the queue:
            // a rejection from the start command means no task
            // spawned, so Failed (or Queued) is the only state that
            // can reach here — a Downloading row is left alone.
            if matches!(job.state, JobState::Failed | JobState::Queued) {
                job.state = JobState::Queued;
            }
            job.scheduled_at_ms = Some(next);
            job.queued_due_at_ms = None;
            job.detail = "Start failed · retrying at next scheduled run".to_string();
            job.updated_at_ms = now_ms();
        }
        if let Err(error) = self.persist("note_schedule_failure") {
            self.jobs[index] = snapshot;
            return Err(error);
        }
        Ok((Some(next), true))
    }

    /// Re-queues a recurring row whose occurrence finished
    /// (Completed or Failed) for its next run. Returns the
    /// next fire time, or None when the row is not a finished
    /// recurring series or the series has ended (the schedule
    /// fields are cleared then, the terminal state kept). The
    /// second value is true only when this call's save reached
    /// disk: a row that is not a finished series saves nothing and
    /// returns false, while an ended series still saved its
    /// cleared schedule.
    pub fn requeue_recurring(&mut self, id: &str) -> io::Result<(Option<u64>, bool)> {
        let Some(index) = self.jobs.iter().position(|job| job.id == id) else {
            return Ok((None, false));
        };
        if self.jobs[index].recurrence.is_none()
            || !matches!(
                self.jobs[index].state,
                JobState::Completed | JobState::Failed
            )
        {
            return Ok((None, false));
        }
        let snapshot = self.jobs[index].clone();
        match self.recurring_next_run(index) {
            Some(next) => {
                self.requeue_row(index, next);
                if let Err(error) = self.persist("requeue_recurring") {
                    self.jobs[index] = snapshot;
                    return Err(error);
                }
                Ok((Some(next), true))
            }
            None => {
                self.jobs[index].clear_schedule();
                self.jobs[index].queued_due_at_ms = None;
                self.jobs[index].session = None;
                if let Err(error) = self.persist("requeue_recurring") {
                    self.jobs[index] = snapshot;
                    return Err(error);
                }
                Ok((None, true))
            }
        }
    }

    /// Startup recovery for recurring series: rows that
    /// finished (Completed/Failed) while still carrying an armed
    /// next run go back to the queue, and rows whose series ended
    /// while the app was closed lose their schedule. Heals the gap
    /// where the app closed between an occurrence finishing and the
    /// frontend re-queueing it. Returns how many rows were
    /// re-queued and whether this call's save reached disk. The
    /// count alone cannot say that: a pass that only clears ended
    /// series re-queues nothing but still saves, and that save is
    /// the proof a caller tracking store health needs.
    pub fn requeue_finished_recurring(&mut self) -> io::Result<(usize, bool)> {
        let mut requeued = 0;
        let mut changed = false;
        let snapshot = self.jobs.clone();
        for index in 0..self.jobs.len() {
            let job = &self.jobs[index];
            if job.recurrence.is_none()
                || !matches!(job.state, JobState::Completed | JobState::Failed)
            {
                continue;
            }
            match self.recurring_next_run(index) {
                Some(next) => {
                    self.requeue_row(index, next);
                    requeued += 1;
                    changed = true;
                }
                None => {
                    self.jobs[index].clear_schedule();
                    self.jobs[index].queued_due_at_ms = None;
                    self.jobs[index].session = None;
                    changed = true;
                }
            }
        }
        if changed {
            if let Err(error) = self.persist("requeue_finished_recurring") {
                self.jobs = snapshot;
                return Err(error);
            }
        }
        Ok((requeued, changed))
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
        // The partial file itself is left on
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
        let rows_before = self.jobs.len();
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
            // Snapshot-and-restore like every other mutator: a
            // failed save must not leave rows in memory that disk
            // does not have, above all when saving is blocked
            // because the existing file could not be read.
            if let Err(error) = self.persist("import_orphans") {
                self.jobs.truncate(rows_before);
                return Err(error);
            }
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
                queued_due_at_ms: None,
                recurrence: None,
                recurrence_weekday: None,
                recurrence_end_ms: None,
                recurrence_max_retries: None,
                recurrence_retries: 0,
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
                queued_due_at_ms: None,
                recurrence: None,
                recurrence_weekday: None,
                recurrence_end_ms: None,
                recurrence_max_retries: None,
                recurrence_retries: 0,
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
            queued_due_at_ms: None,
            recurrence: None,
            recurrence_weekday: None,
            recurrence_end_ms: None,
            recurrence_max_retries: None,
            recurrence_retries: 0,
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
        // The `live` flag on the durable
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
        record.origin = JobOrigin::Browser;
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
        assert_eq!(row.origin, JobOrigin::Browser);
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
        let mut record = sample_record("job-browser");
        record.origin = JobOrigin::Browser;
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
        let mut record = sample_record("job-browser");
        record.origin = JobOrigin::Browser;
        record.session = Some(sample_session());
        store.upsert(record).unwrap();
        // A fresh (re)start record never carries a session; the stored
        // one must survive so a desktop resume reuses the handoff.
        let fresh = sample_record("job-browser");
        assert!(fresh.session.is_none());
        store.start_job(fresh).unwrap();
        let row = store.get("job-browser").expect("row must exist");
        assert_eq!(row.session.as_ref().map(|session| session.cookies.as_deref()), Some(Some("sessionid=abc123; token=xyz")));
        assert_eq!(row.origin, JobOrigin::Browser, "a restart keeps the job origin");
        // A fresh record that DOES carry a session replaces the stored one.
        let mut replacement = sample_record("job-browser");
        replacement.session = Some(SessionHeaders {
            cookies: Some("sessionid=new".to_string()),
            referer: None,
            user_agent: None,
            origin: Some("https://example.com".to_string()),
        });
        store.start_job(replacement).unwrap();
        let row = store.get("job-browser").expect("row must exist");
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
        let (mut store2, note2) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note2.is_none());
        assert!(store2.all().is_empty());
        // The corrupt file was moved aside, so saving is safe again:
        // unlike a file that could not be read at all, nothing
        // intact is being overwritten.
        assert!(store2.upsert(sample_record("after-corrupt")).unwrap());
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
        // A persistently failing jobs.json used to be invisible,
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
        // `last_progress_save` was only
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
            // Inside the throttle window no save is attempted, and
            // the result must say so: Ok(false) is not proof the
            // store recovered, only a save that reached disk is.
            assert!(
                !store.note_progress("t", 100 + i, Some(1000), Some(10.0), None, None).unwrap(),
                "a throttled report must not claim it saved"
            );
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
        // Recovery is a save that reaches disk again: put the
        // directory back and the next due report saves, which is
        // the signal the desktop uses to clear its warning.
        fs::remove_file(&dir).unwrap();
        fs::rename(&moved, &dir).unwrap();
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            store.note_progress("t", 300, Some(1000), Some(30.0), None, None).unwrap(),
            "a due report after the store recovers must save and say so"
        );
        let _ = fs::remove_dir_all(&dir);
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
        // Second report inside the throttle updates memory only,
        // and returns false because nothing reached disk.
        assert!(!store.note_progress("t", 200, Some(1000), Some(20.0), Some(3), Some(8)).unwrap());
        assert_eq!(store.get("t").unwrap().downloaded, 200, "memory is always current");
        assert_eq!(store.get("t").unwrap().segments_done, Some(3), "segments are memory-current too");
        assert_eq!(fs::read_to_string(&path).unwrap(), saved_once, "file is untouched inside the throttle");
        // A report with no segment counts leaves the last known counts alone.
        assert!(!store.note_progress("t", 300, Some(1000), Some(30.0), None, None).unwrap());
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
        // A Cancelled row no longer points at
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
        // Cancel deletes the stored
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
        // Dropping the row alone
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
        // Remove deletes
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
        // A terminal record upserted with a session must not land
        // the session in the store, for any terminal state.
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
    /// job. The file itself is left on disk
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

    // Recurring scheduler tests. Day 20_000 since the epoch is
    // 2024-10-04, a Friday (weekday 5); 09:00 UTC is 32_400_000 ms
    // into the day. Pure next-occurrence tests use that fixed
    // anchor; store tests use a future anchor (tomorrow 09:00 UTC)
    // so the "next grid point after now" rule does not move them.
    const NINE_AM_MS: u64 = 9 * 3_600_000;

    fn fixed_anchor() -> u64 {
        20_000 * MS_PER_DAY + NINE_AM_MS
    }

    fn future_anchor() -> u64 {
        (now_ms() / MS_PER_DAY + 1) * MS_PER_DAY + NINE_AM_MS
    }

    fn recurring_record(id: &str, recurrence: Recurrence, first_ms: u64) -> JobRecord {
        let mut record = sample_record(id);
        record.state = JobState::Queued;
        record.scheduled_at_ms = Some(first_ms);
        record.recurrence = Some(recurrence);
        record.recurrence_weekday = if recurrence == Recurrence::Weekly {
            Some(weekday_of_days(first_ms / MS_PER_DAY))
        } else {
            None
        };
        record
    }

    #[test]
    fn daily_next_occurrence_steps_one_day_and_skips_missed() {
        let anchor = fixed_anchor();
        assert_eq!(
            next_occurrence(Recurrence::Daily, None, anchor, anchor),
            Some(anchor + MS_PER_DAY),
            "the next daily occurrence after the anchor is one day later, same time"
        );
        assert_eq!(
            next_occurrence(Recurrence::Daily, None, anchor, anchor + 3 * MS_PER_DAY + 3_600_000),
            Some(anchor + 4 * MS_PER_DAY),
            "occurrences missed while the app was closed are skipped, never backfilled"
        );
        assert_eq!(
            next_occurrence(Recurrence::Daily, None, anchor, anchor - 1),
            Some(anchor),
            "asking before the anchor yields the anchor itself"
        );
    }

    #[test]
    fn weekly_next_occurrence_lands_on_the_stored_weekday() {
        // Anchor is a Friday 09:00; the series repeats on Mondays.
        let anchor = fixed_anchor();
        assert_eq!(weekday_of_days(anchor / MS_PER_DAY), 5, "test anchor must be a Friday");
        let monday = anchor + 3 * MS_PER_DAY;
        assert_eq!(
            next_occurrence(Recurrence::Weekly, Some(1), anchor, anchor),
            Some(monday),
            "first weekly repeat after a Friday start is the following Monday"
        );
        assert_eq!(
            next_occurrence(Recurrence::Weekly, Some(1), anchor, monday),
            Some(monday + MS_PER_WEEK),
            "asking at the Monday occurrence yields the next Monday, never the same one"
        );
        assert_eq!(
            next_occurrence(Recurrence::Weekly, Some(1), anchor, monday + 3_600_000),
            Some(monday + MS_PER_WEEK),
            "asking an hour after the Monday occurrence yields the next Monday"
        );
        assert_eq!(
            next_occurrence(Recurrence::Weekly, None, anchor, anchor),
            Some(anchor + MS_PER_WEEK),
            "a missing weekday falls back to the anchor's weekday"
        );
        assert_eq!(
            next_occurrence(Recurrence::Weekly, Some(9), anchor, anchor),
            Some(anchor + MS_PER_WEEK),
            "an out-of-range weekday falls back to the anchor's weekday"
        );
    }

    #[test]
    fn advance_schedule_arms_next_run_and_is_idempotent() {
        let dir = test_dir("advance");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        store.upsert(recurring_record("daily-1", Recurrence::Daily, anchor)).unwrap();
        assert_eq!(
            store.advance_schedule("daily-1", anchor).unwrap(),
            (Some(anchor + MS_PER_DAY), true),
            "firing arms tomorrow, same time, and the save reached disk"
        );
        assert_eq!(store.get("daily-1").unwrap().scheduled_at_ms, Some(anchor + MS_PER_DAY));
        assert_eq!(
            store.advance_schedule("daily-1", anchor).unwrap(),
            (Some(anchor + MS_PER_DAY), false),
            "a second advance for the same occurrence must not advance twice or claim a save it never made"
        );
        assert_eq!(
            store.advance_schedule("daily-1", anchor + MS_PER_DAY).unwrap().0,
            Some(anchor + 2 * MS_PER_DAY)
        );
        // A stale fired time (the app was closed past it) jumps to
        // the next future grid point, never arms a past time.
        let stale = store.advance_schedule("daily-1", anchor - 30 * MS_PER_DAY).unwrap().0.unwrap();
        assert!(stale > now_ms(), "a stale advance must land in the future");
        assert_eq!(
            stale % MS_PER_DAY,
            anchor % MS_PER_DAY,
            "the jump stays on the daily grid"
        );
        // The armed time itself genuinely past (not just a stale
        // fired time against a future armed time): the jump still
        // lands on the next future grid point.
        let mut row = store.get("daily-1").unwrap().clone();
        row.scheduled_at_ms = Some(anchor - 30 * MS_PER_DAY);
        store.upsert(row).unwrap();
        let jumped = store.advance_schedule("daily-1", anchor - 30 * MS_PER_DAY).unwrap().0.unwrap();
        assert!(jumped > now_ms(), "a past armed time must jump to the future");
        // Grid membership is a time-of-day check, not a distance
        // from the anchor: before 09:00 UTC the first future grid
        // point is today 09:00, one day BEFORE the anchor (which is
        // tomorrow 09:00), so `jumped - anchor` would underflow.
        assert_eq!(
            jumped % MS_PER_DAY,
            anchor % MS_PER_DAY,
            "the jump stays on the daily grid"
        );
        assert!(
            jumped <= now_ms() + MS_PER_DAY,
            "the jump lands on the first future grid point, not a later one"
        );
        // One-shot and unknown jobs have no next run.
        assert_eq!(store.advance_schedule("missing", anchor).unwrap(), (None, false), "an unknown row saves nothing");
        let mut one_shot = sample_record("once");
        one_shot.state = JobState::Queued;
        one_shot.scheduled_at_ms = Some(anchor);
        store.upsert(one_shot).unwrap();
        assert_eq!(store.advance_schedule("once", anchor).unwrap(), (None, false), "a one-shot row saves nothing");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn advance_schedule_stops_series_at_end_time() {
        let dir = test_dir("advance-end");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        let mut record = recurring_record("daily-end", Recurrence::Daily, anchor);
        record.recurrence_end_ms = Some(anchor + 2 * MS_PER_DAY);
        store.upsert(record).unwrap();
        assert_eq!(store.advance_schedule("daily-end", anchor).unwrap().0, Some(anchor + MS_PER_DAY));
        // The next grid point is exactly the end instant: no
        // occurrence fires at or after the end, so the series ends.
        assert_eq!(store.advance_schedule("daily-end", anchor + MS_PER_DAY).unwrap(), (None, true), "an ended series still saved its cleared schedule");
        let row = store.get("daily-end").unwrap();
        assert!(row.recurrence.is_none(), "an ended series loses its recurrence");
        assert!(row.scheduled_at_ms.is_none(), "an ended series loses its armed time");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn queued_resume_is_due_now_and_keeps_the_armed_run() {
        let dir = test_dir("queue-resume");
        let (mut store, path) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        // A paused recurring occurrence: the armed next run is in
        // the future, so the row alone does not read as due.
        let mut record = recurring_record("daily-resume", Recurrence::Daily, anchor);
        record.state = JobState::Paused;
        record.scheduled_at_ms = Some(next);
        store.upsert(record).unwrap();
        assert!(!store.get("daily-resume").unwrap().is_due_queued(now_ms()));
        assert!(store.queue_resume("daily-resume", "Waiting for a free slot").unwrap());
        let row = store.get("daily-resume").unwrap();
        assert_eq!(row.state, JobState::Queued);
        assert!(row.queued_due_at_ms.is_some(), "the resume is due now, durably");
        assert_eq!(row.scheduled_at_ms, Some(next), "the armed next run is untouched");
        assert!(row.is_due_queued(now_ms()), "a queued resume holds a slot claim");
        // The marker survives a reload, so a restart still
        // dispatches the resume instead of waiting for the next run.
        let (reloaded, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none());
        let row = reloaded.get("daily-resume").unwrap();
        assert!(row.is_due_queued(now_ms()));
        assert_eq!(row.scheduled_at_ms, Some(next));
        // Starting consumes the marker and keeps the armed run.
        let mut store = reloaded;
        let fresh = JobRecord::new_desktop(
            "daily-resume",
            "archive.zip",
            "https://example.com/archive.zip",
            JobKind::Direct,
            Some(std::path::Path::new("/tmp/archive.zip")),
        );
        store.start_job(fresh).unwrap();
        let row = store.get("daily-resume").unwrap();
        assert!(row.queued_due_at_ms.is_none(), "a started job carries no due marker");
        assert_eq!(row.scheduled_at_ms, Some(next));
        // Finished and unknown rows cannot queue a resume.
        assert!(!store.queue_resume("missing", "Waiting").unwrap());
        store.update_state("daily-resume", JobState::Completed, Some("Saved"), None).unwrap();
        assert!(!store.queue_resume("daily-resume", "Waiting").unwrap());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn advance_marks_the_fired_occurrence_due_until_it_starts() {
        let dir = test_dir("advance-due");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        store.upsert(recurring_record("daily-due", Recurrence::Daily, anchor)).unwrap();
        assert_eq!(store.advance_schedule("daily-due", anchor).unwrap().0, Some(anchor + MS_PER_DAY));
        let row = store.get("daily-due").unwrap();
        assert_eq!(row.scheduled_at_ms, Some(anchor + MS_PER_DAY));
        assert!(row.is_due_queued(now_ms()), "the fired occurrence stays due while its start is in flight");
        // A second advance for the same occurrence returns the
        // armed time and does not advance again.
        assert_eq!(store.advance_schedule("daily-due", anchor).unwrap().0, Some(anchor + MS_PER_DAY));
        assert_eq!(store.get("daily-due").unwrap().scheduled_at_ms, Some(anchor + MS_PER_DAY));
        // A failed start hands the row back to the next run: the
        // marker clears and the armed time stands.
        assert_eq!(store.note_schedule_failure("daily-due").unwrap().0, Some(anchor + MS_PER_DAY));
        let row = store.get("daily-due").unwrap();
        assert!(row.queued_due_at_ms.is_none());
        assert!(!row.is_due_queued(now_ms()), "waiting for the next run holds no slot");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_queued_start_clears_the_marker_and_keeps_the_series() {
        let dir = test_dir("queue-resume-fail");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let mut record = recurring_record("daily-resume-fail", Recurrence::Daily, anchor);
        record.state = JobState::Paused;
        record.scheduled_at_ms = Some(next);
        store.upsert(record).unwrap();
        assert!(store.queue_resume("daily-resume-fail", "Waiting for a free slot").unwrap());
        assert!(store.fail_queued_due("daily-resume-fail", "probe failed").unwrap());
        let row = store.get("daily-resume-fail").unwrap();
        assert_eq!(row.state, JobState::Failed);
        assert!(row.queued_due_at_ms.is_none(), "a failed resume is not redispatched on restart");
        assert_eq!(row.scheduled_at_ms, Some(next), "the series keeps its armed run");
        assert_eq!(row.recurrence, Some(Recurrence::Daily));
        assert!(!store.fail_queued_due("daily-resume-fail", "again").unwrap());
        // The dispatcher re-queues the series right after recording
        // the failure, so the next run still fires this session
        // instead of the row resting Failed until a restart. The
        // checkpoint survives for that run to resume, and with the
        // marker gone the row holds no slot while it waits, so the
        // failed start is not retried at once.
        assert_eq!(store.requeue_recurring("daily-resume-fail").unwrap().0, Some(next));
        let row = store.get("daily-resume-fail").unwrap();
        assert_eq!(row.state, JobState::Queued);
        assert_eq!(row.scheduled_at_ms, Some(next));
        assert!(row.queued_due_at_ms.is_none(), "waiting for the next run carries no due marker");
        assert!(!row.is_due_queued(now_ms()), "waiting for the next run holds no slot");
        assert_eq!(row.target_path.as_deref(), Some("/tmp/archive.zip"));
        assert!(row.checkpoint_path.is_some(), "the next run resumes the kept checkpoint");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_queued_start_with_stale_armed_run_requeues_to_the_future() {
        let dir = test_dir("queue-resume-fail-stale");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        // The armed run is genuinely past: the resume waited in the
        // queue past it. Re-queueing must land on the next future
        // grid point, never the past time, or the dispatcher would
        // retry the failed start at once.
        let past = anchor - 2 * MS_PER_DAY;
        assert!(past < now_ms(), "test setup: the armed time must be past");
        let mut record = recurring_record("daily-resume-stale", Recurrence::Daily, anchor);
        record.state = JobState::Paused;
        record.scheduled_at_ms = Some(past);
        store.upsert(record).unwrap();
        assert!(store.queue_resume("daily-resume-stale", "Waiting for a free slot").unwrap());
        assert!(store.fail_queued_due("daily-resume-stale", "probe failed").unwrap());
        let next = store.requeue_recurring("daily-resume-stale").unwrap().0.unwrap();
        assert!(next > now_ms(), "a stale armed time must recompute to a future grid point");
        assert_eq!(next % MS_PER_DAY, anchor % MS_PER_DAY, "the recomputed time stays on the daily grid");
        let row = store.get("daily-resume-stale").unwrap();
        assert_eq!(row.state, JobState::Queued);
        assert_eq!(row.scheduled_at_ms, Some(next));
        assert!(!row.is_due_queued(now_ms()), "the recomputed run does not dispatch at once");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_queued_start_without_a_next_run_rests_failed() {
        let dir = test_dir("queue-resume-fail-rest");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        // One-shot queued resume: no series to re-queue, the row
        // rests Failed with its marker cleared.
        let mut one_shot = sample_record("once-resume-fail");
        one_shot.state = JobState::Paused;
        store.upsert(one_shot).unwrap();
        assert!(store.queue_resume("once-resume-fail", "Waiting for a free slot").unwrap());
        assert!(store.fail_queued_due("once-resume-fail", "probe failed").unwrap());
        assert_eq!(store.requeue_recurring("once-resume-fail").unwrap(), (None, false), "a one-shot row saves nothing");
        let row = store.get("once-resume-fail").unwrap();
        assert_eq!(row.state, JobState::Failed);
        assert!(row.queued_due_at_ms.is_none());
        // A series whose end has arrived rests Failed too, and its
        // schedule is cleared so no later run can fire.
        let mut ended = recurring_record("daily-resume-ended", Recurrence::Daily, anchor);
        ended.state = JobState::Paused;
        ended.scheduled_at_ms = Some(next);
        ended.recurrence_end_ms = Some(next);
        store.upsert(ended).unwrap();
        assert!(store.queue_resume("daily-resume-ended", "Waiting for a free slot").unwrap());
        assert!(store.fail_queued_due("daily-resume-ended", "probe failed").unwrap());
        assert_eq!(store.requeue_recurring("daily-resume-ended").unwrap(), (None, true), "an ended series still saved its cleared schedule");
        let row = store.get("daily-resume-ended").unwrap();
        assert_eq!(row.state, JobState::Failed, "the ended series rests Failed, visible to the user");
        assert!(row.queued_due_at_ms.is_none());
        assert!(row.recurrence.is_none(), "an ended series loses its recurrence");
        assert!(row.scheduled_at_ms.is_none(), "an ended series loses its armed time");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn schedule_failure_counts_retries_and_stops_at_cap() {
        let dir = test_dir("retry-cap");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let mut record = recurring_record("daily-retry", Recurrence::Daily, anchor);
        record.state = JobState::Failed;
        record.scheduled_at_ms = Some(next);
        store.upsert(record).unwrap();
        // Default cap is 3: two failures keep the series armed.
        assert_eq!(store.note_schedule_failure("daily-retry").unwrap().0, Some(next));
        assert_eq!(store.get("daily-retry").unwrap().recurrence_retries, 1);
        assert_eq!(store.get("daily-retry").unwrap().state, JobState::Queued);
        assert_eq!(store.note_schedule_failure("daily-retry").unwrap().0, Some(next));
        assert_eq!(store.get("daily-retry").unwrap().recurrence_retries, 2);
        // The third failure hits the cap: the series stops.
        assert_eq!(store.note_schedule_failure("daily-retry").unwrap(), (None, true), "a stopped series still saved its stopped state");
        let row = store.get("daily-retry").unwrap();
        assert!(row.recurrence.is_none(), "a capped-out series loses its recurrence");
        assert!(row.scheduled_at_ms.is_none());
        assert_eq!(row.state, JobState::Failed, "the stopped series stays Failed, visible to the user");
        assert!(row.detail.contains("3 failed starts"));
        // A stored cap of 1 stops the series on the first failure.
        let mut strict = recurring_record("daily-strict", Recurrence::Daily, anchor);
        strict.recurrence_max_retries = Some(1);
        strict.state = JobState::Failed;
        strict.scheduled_at_ms = Some(next);
        store.upsert(strict).unwrap();
        assert_eq!(store.note_schedule_failure("daily-strict").unwrap().0, None);
        assert!(store.get("daily-strict").unwrap().recurrence.is_none());
        // One-shot jobs have no series to count against.
        assert_eq!(store.note_schedule_failure("missing").unwrap(), (None, false), "an unknown row saves nothing");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn note_schedule_failure_recomputes_stale_armed_time() {
        let dir = test_dir("retry-stale");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        // The armed time is genuinely past: the advance at fire time
        // failed, so the row still carries the fired time.
        let past = anchor - 2 * MS_PER_DAY;
        assert!(past < now_ms(), "test setup: the armed time must be past");
        let mut record = recurring_record("daily-stale", Recurrence::Daily, anchor);
        record.state = JobState::Failed;
        record.scheduled_at_ms = Some(past);
        store.upsert(record).unwrap();
        let next = store.note_schedule_failure("daily-stale").unwrap().0.unwrap();
        assert!(next > now_ms(), "a stale armed time must recompute to a future grid point");
        // Same time-of-day grid check as the advance test: before
        // 09:00 UTC the recomputed point is today 09:00, one day
        // before the anchor, so `next - anchor` would underflow.
        assert_eq!(
            next % MS_PER_DAY,
            anchor % MS_PER_DAY,
            "the recomputed time stays on the daily grid"
        );
        assert!(
            next <= now_ms() + MS_PER_DAY,
            "the recomputed time is the first future grid point, not a later one"
        );
        let row = store.get("daily-stale").unwrap();
        assert_eq!(row.scheduled_at_ms, Some(next), "the recomputed time is stored, not just returned");
        assert_eq!(row.state, JobState::Queued);
        // A stale armed time past the series end stops the series
        // instead of returning the past time: the next grid point
        // after now is at or past the end (the end is one day after
        // the stale armed time, and the grid steps a day at a time).
        let mut ended = recurring_record("daily-stale-end", Recurrence::Daily, anchor);
        ended.state = JobState::Failed;
        ended.scheduled_at_ms = Some(past);
        ended.recurrence_end_ms = Some(past + MS_PER_DAY);
        store.upsert(ended).unwrap();
        assert_eq!(store.note_schedule_failure("daily-stale-end").unwrap().0, None);
        let row = store.get("daily-stale-end").unwrap();
        assert!(row.recurrence.is_none(), "an ended series loses its recurrence");
        assert!(row.scheduled_at_ms.is_none());
        assert_eq!(row.state, JobState::Failed);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn start_job_carries_recurrence_and_resets_retries() {
        let dir = test_dir("start-carry");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let mut record = recurring_record("daily-start", Recurrence::Daily, anchor);
        record.recurrence_retries = 2;
        record.scheduled_at_ms = Some(next);
        store.upsert(record).unwrap();
        // A fresh start record carries no schedule — the armed next
        // run must survive the start, or the series would die after
        // its first fire.
        let fresh = JobRecord::new_desktop(
            "daily-start",
            "archive.zip",
            "https://example.com/archive.zip",
            JobKind::Direct,
            Some(std::path::Path::new("/tmp/archive.zip")),
        );
        assert!(fresh.recurrence.is_none());
        assert!(fresh.scheduled_at_ms.is_none());
        store.start_job(fresh).unwrap();
        let row = store.get("daily-start").unwrap();
        assert_eq!(row.recurrence, Some(Recurrence::Daily));
        assert_eq!(row.scheduled_at_ms, Some(next), "the armed next run survives the start");
        assert_eq!(row.recurrence_retries, 0, "a start that registers breaks the failure streak");
        // One-shot behaviour is unchanged: a start clears the stale
        // one-shot time instead of carrying it over.
        let mut one_shot = sample_record("once-start");
        one_shot.state = JobState::Queued;
        one_shot.scheduled_at_ms = Some(anchor);
        store.upsert(one_shot).unwrap();
        let fresh_once = JobRecord::new_desktop(
            "once-start",
            "archive.zip",
            "https://example.com/archive.zip",
            JobKind::Direct,
            Some(std::path::Path::new("/tmp/archive.zip")),
        );
        store.start_job(fresh_once).unwrap();
        assert_eq!(store.get("once-start").unwrap().scheduled_at_ms, None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn requeue_recurring_returns_row_to_queue_for_next_run() {
        let dir = test_dir("requeue");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let mut record = recurring_record("daily-done", Recurrence::Daily, anchor);
        record.state = JobState::Completed;
        record.scheduled_at_ms = Some(next);
        record.downloaded = 5000;
        record.percent = Some(100.0);
        record.target_path = Some("/tmp/archive.zip".to_string());
        record.checkpoint_path = Some("/tmp/archive.zip.thunderload.part.meta.json".to_string());
        record.error = Some("old".to_string());
        store.upsert(record).unwrap();
        assert_eq!(store.requeue_recurring("daily-done").unwrap().0, Some(next));
        let row = store.get("daily-done").unwrap();
        assert_eq!(row.state, JobState::Queued);
        assert_eq!(row.scheduled_at_ms, Some(next));
        assert_eq!(row.downloaded, 0, "each occurrence is a fresh download");
        assert_eq!(row.percent, None);
        assert!(row.target_path.is_none(), "the finished file is not reused as the next target");
        assert!(row.error.is_none());
        // A series whose end has passed does not re-queue.
        let mut ended = recurring_record("daily-ended", Recurrence::Daily, anchor);
        ended.state = JobState::Completed;
        ended.scheduled_at_ms = Some(next);
        ended.recurrence_end_ms = Some(next);
        store.upsert(ended).unwrap();
        assert_eq!(store.requeue_recurring("daily-ended").unwrap().0, None);
        let row = store.get("daily-ended").unwrap();
        assert!(row.recurrence.is_none());
        assert_eq!(row.state, JobState::Completed, "the ended series keeps its terminal state");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_recurring_requeue_keeps_checkpoint_and_imports_no_ghost() {
        let dir = test_dir("requeue-failed");
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        // A failed occurrence's partial + checkpoint, as the engine
        // leaves them on disk.
        fs::write(
            downloads.join("archive.zip.thunderload.part.meta.json"),
            r#"{"url":"https://example.com/archive.zip","etag":"abc","last_modified":null,"total":1000}"#,
        )
        .unwrap();
        fs::write(downloads.join("archive.zip.thunderload.part"), vec![0u8; 400]).unwrap();
        let (mut store, path) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let mut record = recurring_record("daily-failed", Recurrence::Daily, anchor);
        record.state = JobState::Failed;
        record.scheduled_at_ms = Some(next);
        record.downloaded = 400;
        record.percent = Some(40.0);
        record.target_path = Some(downloads.join("archive.zip").to_string_lossy().to_string());
        record.checkpoint_path = Some(
            downloads.join("archive.zip.thunderload.part.meta.json").to_string_lossy().to_string(),
        );
        store.upsert(record).unwrap();
        assert_eq!(store.requeue_recurring("daily-failed").unwrap().0, Some(next));
        let row = store.get("daily-failed").unwrap();
        assert_eq!(row.state, JobState::Queued);
        assert_eq!(row.scheduled_at_ms, Some(next));
        assert_eq!(
            row.target_path.as_deref(),
            Some(downloads.join("archive.zip").to_string_lossy().as_ref()),
            "the failed occurrence keeps its target so the next run resumes the partial"
        );
        assert!(
            row.checkpoint_path.is_some(),
            "the checkpoint reference is kept with the target"
        );
        // Restart simulation: reload the store from disk, then run
        // the startup orphan import — the checkpoint is still owned
        // by the re-queued row, so no ghost Interrupted row appears.
        drop(store);
        let (mut reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        assert_eq!(reloaded.all().len(), 1);
        assert!(
            reloaded.import_orphans(&downloads).unwrap().is_empty(),
            "no ghost row for an owned checkpoint"
        );
        assert_eq!(reloaded.all().len(), 1);
        assert_eq!(reloaded.get("daily-failed").unwrap().state, JobState::Queued);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn old_rows_without_recurrence_fields_load_as_one_shot() {
        // A row written by an older build has no recurrence keys at
        // all: it must parse as a plain one-shot job, never as a
        // series, and advancing it must be a no-op.
        let dir = test_dir("old-rows");
        let path = dir.join("jobs.json");
        let text = r#"{"version":1,"jobs":[{"id":"old-1","name":"archive.zip","url":"https://example.com/archive.zip","kind":"direct","origin":"desktop","state":"Queued","downloaded":0,"detail":"Waiting in queue","createdAtMs":1700000000000,"updatedAtMs":1700000000000,"scheduledAtMs":1700000001000}]}"#;
        fs::write(&path, text).unwrap();
        let (mut store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none());
        let row = store.get("old-1").expect("old row must load");
        assert!(row.recurrence.is_none());
        assert_eq!(row.recurrence_retries, 0);
        assert_eq!(store.advance_schedule("old-1", 1_700_000_001_000).unwrap().0, None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recurring_fields_round_trip_through_save_and_load() {
        let dir = test_dir("recur-round-trip");
        let (mut store, path) = store_in(&dir);
        let anchor = future_anchor();
        let mut record = recurring_record("weekly-1", Recurrence::Weekly, anchor);
        record.recurrence_end_ms = Some(anchor + 21 * MS_PER_DAY);
        record.recurrence_max_retries = Some(5);
        record.recurrence_retries = 2;
        store.upsert(record).unwrap();
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        let row = &reloaded.all()[0];
        assert_eq!(row.recurrence, Some(Recurrence::Weekly));
        assert_eq!(row.recurrence_weekday, Some(weekday_of_days(anchor / MS_PER_DAY)));
        assert_eq!(row.recurrence_end_ms, Some(anchor + 21 * MS_PER_DAY));
        assert_eq!(row.recurrence_max_retries, Some(5));
        assert_eq!(row.recurrence_retries, 2);
        assert_eq!(row.scheduled_at_ms, Some(anchor));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn startup_recovery_requeues_recurring_downloading_rows() {
        let dir = test_dir("startup-recur");
        let (mut store, path) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let mut recurring = recurring_record("daily-crash", Recurrence::Daily, anchor);
        recurring.state = JobState::Downloading;
        recurring.scheduled_at_ms = Some(next);
        store.upsert(recurring).unwrap();
        let mut one_shot = sample_record("once-crash");
        one_shot.state = JobState::Downloading;
        store.upsert(one_shot).unwrap();
        assert_eq!(store.mark_interrupted_on_startup().unwrap(), 2);
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        assert_eq!(
            reloaded.get("daily-crash").unwrap().state,
            JobState::Queued,
            "a recurring row goes back to the queue for its armed next run, not Interrupted"
        );
        assert_eq!(reloaded.get("daily-crash").unwrap().scheduled_at_ms, Some(next));
        assert_eq!(
            reloaded.get("once-crash").unwrap().state,
            JobState::Interrupted,
            "a one-shot row still becomes Interrupted"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cancel_clears_a_recurring_series() {
        let dir = test_dir("cancel-recur");
        let (mut store, _) = store_in(&dir);
        let anchor = future_anchor();
        store.upsert(recurring_record("daily-cancel", Recurrence::Daily, anchor)).unwrap();
        assert!(store.update_state("daily-cancel", JobState::Cancelled, Some("Cancelled"), None).unwrap());
        let row = store.get("daily-cancel").unwrap();
        assert!(row.recurrence.is_none(), "a cancelled series must not keep re-arming");
        assert!(row.scheduled_at_ms.is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn requeue_finished_recurring_heals_completed_rows_at_startup() {
        let dir = test_dir("startup-heal");
        let (mut store, path) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let mut alive = recurring_record("daily-heal", Recurrence::Daily, anchor);
        alive.state = JobState::Completed;
        alive.scheduled_at_ms = Some(next);
        store.upsert(alive).unwrap();
        let mut ended = recurring_record("daily-heal-end", Recurrence::Daily, anchor);
        ended.state = JobState::Failed;
        ended.scheduled_at_ms = Some(next);
        ended.recurrence_end_ms = Some(next);
        store.upsert(ended).unwrap();
        assert_eq!(store.requeue_finished_recurring().unwrap(), (1, true), "the startup heal saved");
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        assert_eq!(reloaded.get("daily-heal").unwrap().state, JobState::Queued);
        assert_eq!(reloaded.get("daily-heal").unwrap().scheduled_at_ms, Some(next));
        let ended_row = reloaded.get("daily-heal-end").unwrap();
        assert!(ended_row.recurrence.is_none(), "an ended series loses its schedule at startup");
        assert_eq!(ended_row.state, JobState::Failed);
        // Nothing left to heal: no re-queue and no save claimed.
        assert_eq!(store.requeue_finished_recurring().unwrap(), (0, false));
        // A pass that only clears an ended series re-queues
        // nothing, but its save still reached disk and must say so:
        // the count alone would hide that proof from the desktop.
        let mut ended_only = recurring_record("daily-heal-ended-only", Recurrence::Daily, anchor);
        ended_only.state = JobState::Completed;
        ended_only.scheduled_at_ms = Some(next);
        ended_only.recurrence_end_ms = Some(next);
        store.upsert(ended_only).unwrap();
        assert_eq!(
            store.requeue_finished_recurring().unwrap(),
            (0, true),
            "clearing an ended series saved even though nothing re-queued"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recurring_session_survives_a_finished_occurrence_until_requeue() {
        let dir = test_dir("recur-session");
        let (mut store, path) = store_in(&dir);
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        // A browser-started series whose next run is already armed,
        // the state advance_schedule and start_job leave it in.
        for (id, finished) in [
            ("daily-session-done", JobState::Completed),
            ("daily-session-failed", JobState::Failed),
        ] {
            let mut record = recurring_record(id, Recurrence::Daily, anchor);
            record.state = JobState::Downloading;
            record.scheduled_at_ms = Some(next);
            record.origin = JobOrigin::Browser;
            record.session = Some(sample_session());
            store.upsert(record).unwrap();
            assert!(store.update_state(id, finished, Some("Done"), None).unwrap());
            assert_eq!(
                store.get(id).unwrap().session.as_ref().map(|session| session.cookies.as_deref()),
                Some(Some("sessionid=abc123; token=xyz")),
                "a {finished:?} occurrence with a next run must keep its session for that run"
            );
            // A mirror upsert of the finished row, as the desktop
            // writes when it corrects a row after the finish, must
            // not strip the session either.
            let mirror = store.get(id).unwrap().clone();
            store.upsert(mirror).unwrap();
            assert!(
                store.get(id).unwrap().session.is_some(),
                "upserting the finished {finished:?} row must keep its session"
            );
            assert_eq!(store.requeue_recurring(id).unwrap().0, Some(next));
            let row = store.get(id).unwrap();
            assert_eq!(row.state, JobState::Queued);
            assert!(
                row.session.is_some(),
                "the re-queued {finished:?} series must still carry its session"
            );
        }
        // The kept session is durable, not just in memory.
        let (reloaded, _) = JobStore::load(&path, Duration::from_secs(0));
        assert!(reloaded.get("daily-session-done").unwrap().session.is_some());
        assert!(reloaded.get("daily-session-failed").unwrap().session.is_some());
        // No next run, no session: a series ending at its armed
        // time strips on the finish, and a cancel ends the series
        // outright even with a next run armed.
        let mut ended = recurring_record("daily-session-ended", Recurrence::Daily, anchor);
        ended.state = JobState::Downloading;
        ended.scheduled_at_ms = Some(next);
        ended.recurrence_end_ms = Some(next);
        ended.session = Some(sample_session());
        store.upsert(ended).unwrap();
        assert!(store
            .update_state("daily-session-ended", JobState::Completed, Some("Done"), None)
            .unwrap());
        assert_eq!(
            store.get("daily-session-ended").unwrap().session,
            None,
            "the last occurrence must not keep its session"
        );
        let mut cancelled = recurring_record("daily-session-cancel", Recurrence::Daily, anchor);
        cancelled.state = JobState::Downloading;
        cancelled.scheduled_at_ms = Some(next);
        cancelled.session = Some(sample_session());
        store.upsert(cancelled).unwrap();
        assert!(store
            .update_state("daily-session-cancel", JobState::Cancelled, Some("Cancelled"), None)
            .unwrap());
        assert_eq!(
            store.get("daily-session-cancel").unwrap().session,
            None,
            "a cancelled series must not keep its session"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn session_is_stripped_when_the_series_ends() {
        let dir = test_dir("recur-session-end");
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        // Rows an older build persisted: finished, series already
        // over, session still on the row. Both requeue paths clear
        // the schedule, so both must clear the session with it.
        let path = dir.join("jobs.json");
        let row = |id: &str, state: &str| {
            format!(
                r#"{{"id":"{id}","name":"archive.zip","url":"https://example.com/archive.zip","kind":"direct","origin":"browser","state":"{state}","downloaded":0,"detail":"Done","createdAtMs":1700000000000,"updatedAtMs":1700000000000,"scheduledAtMs":{next},"recurrence":"daily","recurrenceEndMs":{next},"session":{{"cookies":"sessionid=abc123","origin":"https://example.com"}}}}"#
            )
        };
        fs::write(
            &path,
            format!(
                r#"{{"version":1,"jobs":[{},{ }]}}"#,
                row("daily-legacy-done", "Completed"),
                row("daily-legacy-failed", "Failed")
            ),
        )
        .unwrap();
        let (mut store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none());
        assert_eq!(store.requeue_recurring("daily-legacy-done").unwrap(), (None, true));
        assert_eq!(
            store.get("daily-legacy-done").unwrap().session,
            None,
            "an ended series must not keep its session after requeue"
        );
        assert_eq!(store.requeue_finished_recurring().unwrap(), (0, true));
        assert_eq!(
            store.get("daily-legacy-failed").unwrap().session,
            None,
            "the startup heal must strip an ended series session too"
        );
        assert!(
            !fs::read_to_string(&path).unwrap().contains("sessionid=abc123"),
            "jobs.json must not hold an ended series cookies"
        );
        // A series stopped by the retry cap rests Failed with no
        // next run, so its session goes with the schedule.
        let mut capped = recurring_record("daily-session-capped", Recurrence::Daily, anchor);
        capped.state = JobState::Failed;
        capped.scheduled_at_ms = Some(next);
        capped.recurrence_max_retries = Some(1);
        capped.session = Some(sample_session());
        store.upsert(capped).unwrap();
        assert_eq!(store.note_schedule_failure("daily-session-capped").unwrap(), (None, true));
        assert_eq!(
            store.get("daily-session-capped").unwrap().session,
            None,
            "a capped-out series must not keep its session"
        );
        // A queued start that fails with no next run left rests
        // Failed the same way.
        let mut queued = recurring_record("daily-session-queued-fail", Recurrence::Daily, anchor);
        queued.state = JobState::Paused;
        queued.scheduled_at_ms = Some(next);
        queued.recurrence_end_ms = Some(next);
        queued.session = Some(sample_session());
        store.upsert(queued).unwrap();
        assert!(store.queue_resume("daily-session-queued-fail", "Waiting").unwrap());
        assert!(store.fail_queued_due("daily-session-queued-fail", "probe failed").unwrap());
        assert_eq!(
            store.get("daily-session-queued-fail").unwrap().session,
            None,
            "a failed start with no next run must not keep its session"
        );
        // The last occurrence still needs its session while it
        // runs: advancing past the end clears the schedule, not
        // the credential the due occurrence is about to use. The
        // finish then strips it as a one-shot.
        let mut last = recurring_record("daily-session-last", Recurrence::Daily, anchor);
        last.recurrence_end_ms = Some(anchor + MS_PER_DAY);
        last.session = Some(sample_session());
        store.upsert(last).unwrap();
        assert_eq!(store.advance_schedule("daily-session-last", anchor).unwrap().0, None);
        assert!(
            store.get("daily-session-last").unwrap().session.is_some(),
            "the due last occurrence keeps its session until it finishes"
        );
        assert!(store
            .update_state("daily-session-last", JobState::Completed, Some("Done"), None)
            .unwrap());
        assert_eq!(store.get("daily-session-last").unwrap().session, None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_purges_sessions_an_older_build_left_on_finished_rows() {
        // Rows written before terminal rows stripped their session
        // still carry cookies in jobs.json. Load accepted them as
        // they were, and a no-change update_state never rewrote the
        // file, so the cookies stayed on disk until the row was
        // dismissed. Load must strip them and rewrite the file at
        // once, while a finished recurring row keeps the session
        // its next run needs.
        let dir = test_dir("load-purge-session");
        let path = dir.join("jobs.json");
        let anchor = future_anchor();
        let next = anchor + MS_PER_DAY;
        let row = |id: &str, state: JobState| {
            let mut record = sample_record(id);
            record.state = state;
            record.origin = JobOrigin::Browser;
            record.session = Some(SessionHeaders {
                cookies: Some(format!("sessionid={id}-cookie")),
                referer: None,
                user_agent: None,
                origin: Some("https://example.com".to_string()),
            });
            record
        };
        let mut cancelled_series = row("cancelled-series", JobState::Cancelled);
        cancelled_series.recurrence = Some(Recurrence::Daily);
        cancelled_series.scheduled_at_ms = Some(next);
        let mut ended_series = row("ended-series", JobState::Completed);
        ended_series.recurrence = Some(Recurrence::Daily);
        ended_series.scheduled_at_ms = Some(next);
        ended_series.recurrence_end_ms = Some(next);
        let mut unarmed_series = row("unarmed-series", JobState::Failed);
        unarmed_series.recurrence = Some(Recurrence::Daily);
        let mut done_series = row("done-series", JobState::Completed);
        done_series.recurrence = Some(Recurrence::Daily);
        done_series.scheduled_at_ms = Some(next);
        let mut failed_series = row("failed-series", JobState::Failed);
        failed_series.recurrence = Some(Recurrence::Daily);
        failed_series.scheduled_at_ms = Some(next);
        // The app was closed past the armed run: the series still
        // has a next grid point, so its session is still needed.
        let mut stale_series = row("stale-series", JobState::Failed);
        stale_series.recurrence = Some(Recurrence::Daily);
        stale_series.scheduled_at_ms = Some(anchor - 2 * MS_PER_DAY);
        let jobs = vec![
            row("done", JobState::Completed),
            row("failed", JobState::Failed),
            row("cancelled", JobState::Cancelled),
            cancelled_series,
            ended_series,
            unarmed_series,
            done_series,
            failed_series,
            stale_series,
            row("paused", JobState::Paused),
        ];
        fs::write(
            &path,
            serde_json::to_string(&JobStoreFile { version: 1, jobs }).unwrap(),
        )
        .unwrap();

        let (store, note) = JobStore::load(&path, Duration::from_secs(0));
        assert!(note.is_none(), "a routine purge is not an error: {note:?}");
        for id in ["done", "failed", "cancelled", "cancelled-series", "ended-series", "unarmed-series"] {
            assert_eq!(
                store.get(id).unwrap().session,
                None,
                "a finished {id} row must not keep its session after load"
            );
        }
        for id in ["done-series", "failed-series", "stale-series", "paused"] {
            assert!(
                store.get(id).unwrap().session.is_some(),
                "a {id} row still needs its session after load"
            );
        }
        // The purge reaches disk during load itself: no mutation is
        // needed to get the cookies out of jobs.json.
        let on_disk = fs::read_to_string(&path).unwrap();
        for id in ["done", "failed", "cancelled", "cancelled-series", "ended-series", "unarmed-series"] {
            assert!(
                !on_disk.contains(&format!("sessionid={id}-cookie")),
                "jobs.json must not hold the {id} cookies after load"
            );
        }
        for id in ["done-series", "failed-series", "stale-series", "paused"] {
            assert!(
                on_disk.contains(&format!("sessionid={id}-cookie")),
                "jobs.json must keep the {id} session for its next run"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn unreadable_store_file_is_never_overwritten_by_the_next_mutation() {
        // A read failure that is not "file missing" (locked file,
        // permissions) used to return an empty but writable store:
        // the next mutation then atomically replaced the intact
        // jobs.json with just the new rows, destroying every stored
        // job and live session. The store must refuse to save for
        // the rest of the run instead, and say so. Invalid UTF-8
        // stands in for the locked or unreadable file here: it hits
        // the same read-error branch, and unlike chmod it also
        // fails when the tests run as root.
        let dir = test_dir("unreadable");
        let path = dir.join("jobs.json");
        let original: &[u8] = b"{\"version\":1,\"jobs\":[{\"id\":\"kept\"}]}\xff";
        fs::write(&path, original).unwrap();

        let (mut store, note) = JobStore::load(&path, Duration::from_secs(0));
        let note = note.expect("a read failure must be reported, not silent");
        assert!(store.all().is_empty());

        let error = store
            .upsert(sample_record("job-new"))
            .expect_err("a store that could not read its file must not save over it");
        assert!(
            note.contains("will not be saved"),
            "the note must say history will not be saved this run: {note}"
        );
        assert!(
            error.to_string().contains("will not be saved"),
            "the save error must explain the block: {error}"
        );
        assert!(
            store.get("job-new").is_none(),
            "the refused write must roll back in memory too"
        );
        assert!(store.save().is_err(), "a direct save is refused as well");

        // Startup orphan import is a mutation too: it must not add
        // rows the store cannot persist.
        let downloads = dir.join("downloads");
        fs::create_dir_all(&downloads).unwrap();
        fs::write(
            downloads.join("archive.zip.thunderload.part.meta.json"),
            r#"{"url":"https://example.com/archive.zip","etag":null,"last_modified":null,"total":1000}"#,
        )
        .unwrap();
        fs::write(downloads.join("archive.zip.thunderload.part"), vec![0u8; 10]).unwrap();
        assert!(
            store.import_orphans(&downloads).is_err(),
            "orphan import must fail while saving is blocked"
        );
        assert!(store.all().is_empty(), "a failed import leaves no rows behind");

        assert_eq!(
            fs::read(&path).unwrap(),
            original,
            "the unread file must be byte for byte untouched"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
