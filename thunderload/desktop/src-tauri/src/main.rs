#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
// Release builds on Windows must not show a console window: without this
// attribute the desktop binary is built with the console subsystem, so
// Windows opens a black console titled with the exe path next to the app
// window — and closing that console kills the app process. Debug builds
// keep the console so eprintln! logs stay visible during development.
use std::{collections::{HashMap, HashSet}, path::{Path, PathBuf}, process::Command, sync::{atomic::{AtomicBool, AtomicU64, Ordering}, Arc, Mutex, OnceLock}, time::{Duration, Instant}};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tauri::{Emitter, Manager};
use thunderload_engine::{check_ytdlp_update as engine_check_ytdlp_update, finish_action, FinishAction, JobControls, PauseOutcome, crawl_site_media as engine_crawl_site_media, dash_output_extension, dash_work_dir, default_download_dir, download_dash_resumable, download_hls_live, download_hls_resumable, download_hls_subtitles, download_page, download_url_resumable_with_connections, ensure_tool_report, error_text, grab_page_media as engine_grab_page_media, hls_output_extension, hls_work_dir, inspect_page, inspect_video, partial_download_metadata_path, partial_download_path, reserve_download_path, safe_filename, store_file_name, tool_status, tools_dir, update_deno as engine_update_deno, verify_tool, with_extension, CrawlOptions, DownloadControl, DownloadOutcome, DownloadProgress, GlobalRateLimiter, HlsSelection, JobKind, JobOrigin, JobRecord, JobState, JobStore, PageMediaList, Recurrence, SessionHeaders, ToolDownloadProgress, ToolStatus, ToolsMissing, YtDlpTool, inspect_page_with, start_link_server, DownloadRequest, InspectRequest, JobAction, LinkError, LinkFuture, LinkHandle, LinkHost, LinkServerConfig, PairedBrowserView, PairingRequest, SubtitlesRequest, ToolRequest, LINK_PORT, DEFAULT_RESUMABLE_CONNECTIONS};
use tokio::{process::Command as TokioCommand, sync::{mpsc, oneshot, watch}};
use uuid::Uuid;

/// Build a child-process command that never shows a console window on
/// Windows. The app is windowless since Fix 5, so a console-subsystem
/// child (powershell.exe, ffmpeg, explorer) would otherwise get
/// its own visible black window on every spawn — notably `reg query`,
/// which runs on every startup for each saved browser ID. On other
/// platforms this is just `Command::new`.
fn hidden_command<S: AsRef<std::ffi::OsStr>>(program: S) -> Command {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        let mut command = Command::new(program);
        command.creation_flags(0x08000000); // CREATE_NO_WINDOW
        command
    }
    #[cfg(not(target_os = "windows"))]
    {
        Command::new(program)
    }
}

/// Same as `hidden_command`, for async spawns: tokio's Command exposes
/// no creation flag, so the flag is set on a std command and converted
/// (From<std::process::Command> for tokio::process::Command).
fn hidden_tokio_command<S: AsRef<std::ffi::OsStr>>(program: S) -> TokioCommand {
    TokioCommand::from(hidden_command(program))
}

#[tauri::command]
async fn inspect_video_url(url: String, referer: Option<String>) -> Result<Vec<thunderload_engine::VideoVariant>, String> {
    let session = SessionHeaders::with_referer(referer.as_deref());
    inspect_video(&url, session.as_ref(), &rate_limiter()).await.map_err(|error| error_text(&error))
}

/// Site grabber: fetch one page and list its media links.
/// Best effort only — the desktop has no browser session, so pages that
/// need a login or load media with JavaScript may come back empty. The
/// extension's live-DOM scan is the full path for those pages.
#[tauri::command]
async fn grab_page_media(page_url: String) -> Result<PageMediaList, String> {
    if !(page_url.starts_with("http://") || page_url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS page URLs are supported".into());
    }
    engine_grab_page_media(&page_url).await.map_err(|error| error_text(&error))
}

/// Site crawl (B-4): follow same-origin links from the start page and
/// collect media from every page visited, up to the limits in `options`
/// (defaults: 20 pages, depth 2, 100 items, same origin only). The
/// single-page `grab_page_media` command above is untouched — the
/// dialog calls this one only when the user turns crawling on.
#[tauri::command]
async fn crawl_site_media(page_url: String, options: Option<CrawlOptions>) -> Result<PageMediaList, String> {
    if !(page_url.starts_with("http://") || page_url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS page URLs are supported".into());
    }
    let options = options.unwrap_or_default();
    engine_crawl_site_media(&page_url, options).await.map_err(|error| error_text(&error))
}


/// The job control registry: live control channels, starts in
/// flight, queued pause and cancel intent, and removed job ids,
/// all behind one lock (engine jobcontrols.rs). Every decision
/// that depends on more than one of those, or on the durable row
/// beside them, is made while holding this lock, reading or
/// writing the job store inside it. The lock order is always
/// registry first, store second; nothing takes them the other
/// way round.
static JOB_CONTROLS: OnceLock<Mutex<JobControls>> = OnceLock::new();
static RATE_LIMITER: OnceLock<Arc<GlobalRateLimiter>> = OnceLock::new();

fn lock_job_controls() -> std::sync::MutexGuard<'static, JobControls> {
    // The lock guards maps, not the downloads themselves; recovering
    // a poisoned guard keeps pause and cancel working instead of
    // stranding the UI on Pausing or Cancelling.
    match JOB_CONTROLS.get_or_init(|| Mutex::new(JobControls::default())).lock() {
        Ok(controls) => controls,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn clear_pending_cancel(job_id: &str) {
    lock_job_controls().clear_pending_cancel(job_id);
}

fn job_has_pending_cancel(job_id: &str) -> bool {
    lock_job_controls().has_pending_cancel(job_id)
}

/// The simultaneous-download limit from Settings. The frontend owns
/// the setting (localStorage) and syncs it here on load and on every
/// change; the value is also persisted next to the speed limit so a
/// browser start that lands before the webview loads still sees the
/// user's choice. None means not known yet (first run after an
/// upgrade, before the frontend syncs): browser jobs queue instead
/// of guessing a limit the user may not have chosen, and the
/// frontend dispatcher starts them once it knows the setting. The
/// starts counted against the limit live in the registry, so a
/// slot claim and a remove or pause decision cannot overtake each
/// other.
static PARALLEL_LIMIT: OnceLock<Mutex<Option<usize>>> = OnceLock::new();

fn lock_parallel_limit() -> std::sync::MutexGuard<'static, Option<usize>> {
    match PARALLEL_LIMIT.get_or_init(|| Mutex::new(None)).lock() {
        Ok(limit) => limit,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Ends one holder of a start when its command returns, however it
/// returns. By then a spawned task holds a live control channel
/// and counts through that instead; a failed start frees the slot
/// it was on its way into, and a pause still queued for that start
/// expires with it instead of pausing a later start.
struct StartingSlot {
    job_id: String,
    generation: u64,
}

impl Drop for StartingSlot {
    fn drop(&mut self) {
        lock_job_controls().end_starting(&self.job_id, self.generation);
    }
}

/// The refusal a start command returns once a close has been
/// decided. The frontend dispatcher matches this exact text and
/// leaves the durable row Queued for the next launch instead of
/// flipping it to Failed: the start was refused before anything
/// was recorded, so the queue entry is still the truth.
const CLOSING_START_ERROR: &str =
    "ThunderLoad is closing, so this download was not started.";

/// Marks a start command in flight. Every start command calls this
/// first, desktop and browser alike; only browser starts are gated
/// on the limit, desktop starts just become visible to the gate. A
/// browser start that already claimed its slot nests inside that
/// claim and holds the same registry entry. None once a close has
/// been decided: the registry refuses a new start under the same
/// lock the close decision snapshot under, and the caller returns
/// CLOSING_START_ERROR instead of starting a transfer the exit
/// would kill unwarned.
fn note_starting(job_id: &str) -> Option<StartingSlot> {
    let generation = lock_job_controls().note_starting(job_id)?;
    Some(StartingSlot { job_id: job_id.to_string(), generation })
}

/// Ends one task's ownership of a job when the task drops it,
/// after the finish report. The finish path clears the registry
/// entry itself under the lock it flips with; this guard is the
/// backstop for a task that ends without reporting, and its
/// generation keeps a late drop from clearing a later task.
struct FinishingSlot {
    job_id: String,
    generation: u64,
}

impl Drop for FinishingSlot {
    fn drop(&mut self) {
        lock_job_controls().end_finishing(&self.job_id, self.generation);
    }
}

/// Marks a job owned by its transfer task until the outcome is
/// reported. Every start command calls this just before spawning,
/// while its starting entry still holds, and moves the guard into
/// the task beside a cloned control receiver: the engine receiver
/// drops when the transfer returns, before the finish path takes
/// the registry lock, and either hold alone keeps a cancel, claim,
/// remove or resume in that window from treating the job as done.
fn note_finishing(job_id: &str) -> FinishingSlot {
    let generation = lock_job_controls().note_finishing(job_id);
    FinishingSlot { job_id: job_id.to_string(), generation }
}

/// Queued rows due to start as soon as a slot frees: the jobs the
/// frontend dispatcher will start into free slots. A future
/// schedule is not waiting for a slot and does not count, unless
/// the row carries the due-now marker (a queued resume, or an
/// occurrence whose schedule already advanced), which is exactly
/// the case the future armed time would otherwise hide.
fn due_queued_job_ids() -> HashSet<String> {
    let Some(store) = JOB_STORE.get().and_then(lock_job_store) else {
        return HashSet::new();
    };
    let now = thunderload_engine::now_ms();
    store
        .all()
        .iter()
        .filter(|record| record.is_due_queued(now))
        .map(|record| record.id.clone())
        .collect()
}

/// Claims a parallel slot for a browser start or resume, or None
/// when every slot is taken (or the limit is not known yet, or a
/// close has been decided): the caller queues the job instead of
/// starting it, so a browser job arriving while the app closes
/// waits for the next launch rather than being killed
/// unwarned. The due queued snapshot is read under the
/// registry lock, not before it: a
/// queue_resume flips its row due under that lock, so a snapshot
/// taken first could miss a job that queued while this claim
/// waited for the lock and hand its slot to the browser start,
/// over the limit once the dispatcher starts the queued job too.
/// The lock order is limit first, registry second, store third,
/// and nothing takes them the other way round. A resume clears a
/// pause queued while the job waited, inside the claim itself.
fn claim_browser_slot(job_id: &str, clear_pending_pause: bool) -> Option<StartingSlot> {
    let limit = lock_parallel_limit();
    let mut controls = lock_job_controls();
    let due_queued = due_queued_job_ids();
    let generation =
        controls.claim_browser_slot(job_id, *limit, &due_queued, clear_pending_pause)?;
    Some(StartingSlot { job_id: job_id.to_string(), generation })
}

fn job_is_starting_or_live(job_id: &str) -> bool {
    lock_job_controls().starting_or_live(job_id)
}

/// Jobs that already finished successfully, with the time they completed.
/// `cancel_download` consults this before deleting anything: a cancel that
/// arrives after the download completed (a UI row that has not refreshed
/// yet) must not delete the finished file. Entries are kept for the
/// whole app session — a time-based expiry would re-open the hole for a
/// late cancel — and the map is capped at 4096 entries (oldest evicted),
/// so memory stays bounded no matter how many downloads complete.
static COMPLETED_JOBS: OnceLock<Mutex<HashMap<String, (PathBuf, Instant)>>> = OnceLock::new();

fn completed_jobs() -> &'static Mutex<HashMap<String, (PathBuf, Instant)>> {
    COMPLETED_JOBS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn mark_job_completed(job_id: &str, target: &Path) {
    if let Ok(mut jobs) = completed_jobs().lock() {
        if jobs.len() >= 4096 {
            if let Some(oldest) = jobs.iter().min_by_key(|(_, (_, at))| *at).map(|(id, _)| id.clone()) {
                jobs.remove(&oldest);
            }
        }
        jobs.insert(job_id.to_string(), (target.to_path_buf(), Instant::now()));
    }
}

fn job_completed(job_id: &str) -> bool {
    completed_jobs().lock().map(|jobs| jobs.contains_key(job_id)).unwrap_or(false)
}

/// Whether the DURABLE row for this job is Completed. The
/// in-memory `COMPLETED_JOBS` map only covers this app session — a
/// restart (or a completion recorded by another path) leaves the row
/// Completed in the store while the map is empty, so `cancel_download`
/// must consult the store too before deleting anything.
fn job_store_completed(job_id: &str) -> bool {
    let Some(store) = JOB_STORE.get().and_then(lock_job_store) else { return false };
    store.get(job_id).map(|record| matches!(record.state, JobState::Completed)).unwrap_or(false)
}

/// Durable job database: one `jobs.json` in the app-data
/// directory, holding every job, desktop-started and browser-started
/// alike. Initialized in `setup`; if the app-data directory is
/// unavailable the store stays unset and every helper below becomes a
/// no-op — downloads still work in memory and the frontend's local
/// history still covers the UI, just without backend durability.
static JOB_STORE: OnceLock<Mutex<JobStore>> = OnceLock::new();

/// Runs `f` with the job store when it exists. A failed write must
/// never break a download, so errors stay non-fatal, but they are no
/// longer silent: every store call reports its result through
/// `note_job_store` or `note_job_store_saved`, and a missing store
/// or a poisoned lock is logged once and recorded for the frontend.
/// The checkpoint files on disk remain the resume mechanism either
/// way.
fn with_job_store<F: FnOnce(&mut JobStore)>(f: F) {
    let Some(store) = JOB_STORE.get() else {
        if !JOB_STORE_UNAVAILABLE_LOGGED.swap(true, Ordering::Relaxed) {
            eprintln!("ThunderLoad job store: unavailable (app data directory could not be opened); downloads continue without backend durability");
        }
        return;
    };
    let Some(mut store) = lock_job_store(store) else { return };
    f(&mut store);
}

/// Locks the job store, recording a poisoned lock for the frontend
/// instead of letting the caller fail silently. Every direct store
/// lock goes through here: a poisoned lock means history will not
/// be saved for this run, and that must reach the banner whichever
/// command or read path trips over it first, not only the writes
/// that happen to run through `with_job_store`.
fn lock_job_store(store: &Mutex<JobStore>) -> Option<std::sync::MutexGuard<'_, JobStore>> {
    match store.lock() {
        Ok(store) => Some(store),
        Err(_) => {
            if !JOB_STORE_LOCK_LOGGED.swap(true, Ordering::Relaxed) {
                eprintln!("ThunderLoad job store: lock poisoned; job history will not be saved for this run");
            }
            record_job_store_error(
                "lock",
                "the job history lock is poisoned, so history will not be saved for this run",
            );
            None
        }
    }
}

/// The current job-store failure, if any. A failed write never
/// breaks a download, but it must not be silent either: the note
/// helpers record it here so the frontend can surface it (see
/// `get_job_store_error`), and a later save that reaches disk
/// clears it, so the warning tracks the store's health instead of
/// latching on the first failure. `recovered` marks a failure a
/// proven save already fixed before the frontend's first poll, the
/// startup load failure above all: it is still shown on that first
/// poll, worded as recovered, and clears right after, so the user
/// learns history was lost at startup without the banner claiming
/// saves are still failing or staying up for the whole session
/// when the first sync writes nothing. The stderr line for the
/// same failure comes from the engine's `persist` funnel (one line
/// per failed persist), not from here, so a single failed write is
/// logged exactly once.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct JobStoreError {
    operation: String,
    message: String,
    at_ms: u64,
    recovered: bool,
}

/// The recorded failure plus the first-poll bookkeeping: `polled`
/// turns true on the frontend's first `get_job_store_error`, and
/// `clear_after_poll` holds a recovered failure for that one poll
/// before it clears.
#[derive(Default)]
struct JobStoreErrorState {
    current: Option<JobStoreError>,
    polled: bool,
    clear_after_poll: bool,
}

static JOB_STORE_ERROR: OnceLock<Mutex<JobStoreErrorState>> = OnceLock::new();

fn job_store_error() -> &'static Mutex<JobStoreErrorState> {
    JOB_STORE_ERROR.get_or_init(|| Mutex::new(JobStoreErrorState::default()))
}

/// Records one job-store failure for the frontend. The same
/// operation failing with the same message again keeps the first
/// record, timestamp included: a persistently broken store fails
/// on every progress save, and each repeat must not look like a
/// new problem. A different failure replaces the record, so a new
/// problem is never hidden behind the old one, and so does the
/// same failure landing again after a recovery: that is a new
/// problem, not a repeat of the recovered one.
fn record_job_store_error(operation: &str, message: &str) {
    if let Ok(mut state) = job_store_error().lock() {
        let repeat = state.current.as_ref().is_some_and(|error| {
            !error.recovered && error.operation == operation && error.message == message
        });
        if !repeat {
            state.current = Some(JobStoreError {
                operation: operation.to_string(),
                message: message.to_string(),
                at_ms: thunderload_engine::now_ms(),
                recovered: false,
            });
            state.clear_after_poll = false;
        }
    }
}

/// Clears the recorded failure after a save reached disk. Before
/// the frontend's first poll the failure is only marked recovered
/// and held for that poll: a startup load failure fixed by a
/// startup recovery write must still be seen once, then go. After
/// the first poll it clears at once, as the banner has had its
/// chance to show it.
fn clear_job_store_error_on_save() {
    if let Ok(mut state) = job_store_error().lock() {
        if state.current.is_some() {
            if state.polled {
                state.current = None;
                state.clear_after_poll = false;
            } else {
                if let Some(error) = state.current.as_mut() {
                    error.recovered = true;
                }
                state.clear_after_poll = true;
            }
        }
    }
}

/// The recorded failure for one frontend poll. The first poll
/// returns a recovered startup failure and clears it behind the
/// return, so the next poll reads clean even when nothing has
/// written since, the sync that skips every known row included.
fn take_job_store_error_for_poll() -> Option<JobStoreError> {
    let mut state = job_store_error().lock().ok()?;
    state.polled = true;
    let current = state.current.clone();
    if state.clear_after_poll {
        state.current = None;
        state.clear_after_poll = false;
    }
    current
}

// One line per failure mode, not one per call: a persistently broken
// store would otherwise spam the log on every progress tick.
static JOB_STORE_UNAVAILABLE_LOGGED: AtomicBool = AtomicBool::new(false);
static JOB_STORE_LOCK_LOGGED: AtomicBool = AtomicBool::new(false);

/// Records the result of one job-store call, given how its value
/// proves a save reached disk. The three outcomes are exact: an
/// error records the failure for `get_job_store_error`, a value
/// `saved` accepts clears any recorded failure (the store just
/// proved it can save again), and a value it rejects, a call that
/// changed nothing, proves nothing either way and leaves the
/// record alone. The schedule and startup calls need this form:
/// their next run time or count alone cannot tell a save from a
/// no-op, so the engine returns the saved flag beside it, and the
/// startup counts and imported rows only count as proof when they
/// are non-empty, which is exactly when those calls persist. It
/// deliberately does NOT log: the engine's `persist` funnel
/// already writes the one stderr line for the failed write, and a
/// second line here would log every failure twice. The result is
/// returned unchanged, so call sites keep their existing control
/// flow and a failed write still never breaks a download.
fn note_job_store_saved<T>(
    operation: &str,
    result: std::io::Result<T>,
    saved: impl FnOnce(&T) -> bool,
) -> std::io::Result<T> {
    match result {
        Ok(value) => {
            if saved(&value) {
                clear_job_store_error_on_save();
            }
            Ok(value)
        }
        Err(error) => {
            record_job_store_error(operation, &error.to_string());
            Err(error)
        }
    }
}

/// `note_job_store_saved` for the mutating store methods that
/// return true only when their save reached disk: a throttled
/// progress report or an unchanged row returns false and leaves
/// the record alone.
fn note_job_store(operation: &str, result: std::io::Result<bool>) -> std::io::Result<bool> {
    note_job_store_saved(operation, result, |saved| *saved)
}

/// The stored browser session for one job, if it handed one off.
/// Desktop-started jobs have none; a resume of a browser-started
/// job reuses the stored handoff. The session never leaves the
/// Rust side: `get_jobs` strips it before returning rows to the
/// frontend, and it is never logged.
fn job_session(job_id: &str) -> Option<SessionHeaders> {
    let store = JOB_STORE.get().and_then(lock_job_store)?;
    store.get(job_id).and_then(|record| record.session.clone())
}

/// Whether the durable row for this job is a live recording, if the
/// store knows it. A live recording's partial file IS the recording:
/// it is never deleted by a cancel and never re-recorded over. Unknown
/// jobs (no row yet) report false, which is the safe VOD behaviour.
fn job_is_live(job_id: &str) -> bool {
    let Some(store) = JOB_STORE.get().and_then(lock_job_store) else { return false };
    store.get(job_id).map(|record| record.live).unwrap_or(false)
}

/// Whether a cancel that finds no live task may delete the target's
/// files. A live recording's partial file is never deleted, and a
/// finished file is never deleted, only a paused/failed VOD
/// job's checkpoint goes.
fn cancel_may_delete_target(is_live: bool, completed: bool) -> bool {
    !is_live && !completed
}

/// The durable row's stored target for one job, if the store knows
/// it, so a frontend-supplied path can be checked against the
/// target the backend itself reserved: the frontend must never be
/// able to point a delete at an arbitrary path.
fn job_target_path(job_id: &str) -> Option<PathBuf> {
    let store = JOB_STORE.get().and_then(lock_job_store)?;
    store.get(job_id).and_then(|record| record.target_path.clone()).map(PathBuf::from)
}

/// Whether a finish path that found a cancel waiting may delete the
/// task's own reserved target. The target here is the task's, not a
/// frontend-supplied path, but the same guards apply: never a live
/// recording, never a finished file, and never a path that escaped the
/// download directory. "Finished" is consulted in both the
/// in-memory map and the durable store, mirroring `cancel_download` —
/// the map only covers this app session, so a store row already
/// Completed (restart, a second writer) while
/// the map is empty must still protect the file.
fn finish_may_delete_target(job_id: &str, target: &Path) -> bool {
    cancel_may_delete_target(
        job_is_live(job_id),
        job_completed(job_id) || job_store_completed(job_id),
    ) && is_within_download_dir(target)
}

/// Deletes every resume file a desktop download can leave behind: the
/// partial file, the checkpoint sidecar, the HLS/DASH segment work
/// directories, and the target itself. Paths that do not exist are
/// no-ops, so this is safe to call without knowing the job kind.
async fn delete_desktop_resume_files(target: &Path) {
    let _ = tokio::fs::remove_file(partial_download_path(target)).await;
    let _ = tokio::fs::remove_file(partial_download_metadata_path(target)).await;
    let _ = tokio::fs::remove_dir_all(hls_work_dir(target)).await;
    let _ = tokio::fs::remove_dir_all(dash_work_dir(target)).await;
    let _ = tokio::fs::remove_file(target).await;
    // yt-dlp partials: <stem>.part and <stem>.<format>.<ext>.part
    // siblings of the reserved target. A paused yt-dlp job cancelled
    // from the UI has no engine checkpoint — without this its .part
    // files would survive the cancel. Harmless for other kinds: they
    // never create such files. Scoped to THIS job's fragments: the
    // name minus ".part" must end with this target's own extension,
    // so a sibling job sharing the stem ("video.webm" next to this
    // "video.mp4" — reserve uniquifies the full name, not the stem)
    // never loses its fragments to this job's cancel. The same scope
    // applies to yt-dlp's per-fragment files (<target>.part-FragN):
    // the part before ".part-Frag" must end with this target's own
    // extension, and the match is case-insensitive because yt-dlp
    // writes ".part-FragN" (capital F) on non-Windows too.
    if let (Some(parent), Some(stem)) = (target.parent(), target.file_stem().and_then(|stem| stem.to_str())) {
        let prefix = format!("{stem}.");
        let target_ext = target.extension().and_then(|ext| ext.to_str()).unwrap_or("");
        if let Ok(mut entries) = tokio::fs::read_dir(parent).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let name = entry.file_name().to_string_lossy().to_string();
                let own_fragment = if target_ext.is_empty() {
                    name == format!("{stem}.part")
                        || name
                            .to_ascii_lowercase()
                            .starts_with(&format!("{}.part-frag", stem.to_ascii_lowercase()))
                } else {
                    let frag_base = name
                        .to_ascii_lowercase()
                        .find(".part-frag")
                        .map(|idx| &name[..idx]);
                    name.starts_with(&prefix)
                        && (name.ends_with(&format!(".{target_ext}.part"))
                            || frag_base.is_some_and(|base| base.ends_with(&format!(".{target_ext}"))))
                };
                if own_fragment {
                    let _ = tokio::fs::remove_file(entry.path()).await;
                }
            }
        }
    }
}

/// The exact start-abort errors the frontend dispatcher matches on:
/// the backend already flipped the row and emitted the event, so the
/// dispatcher must not mark the row Failed for either one.
const CANCELLED_BEFORE_START: &str = "Download cancelled before it started.";
const PAUSED_BEFORE_START: &str = "Download paused before it started.";

fn job_store_record(job_id: &str) -> Option<JobRecord> {
    let store = JOB_STORE.get().and_then(lock_job_store)?;
    store.get(job_id).cloned()
}

fn job_store_state(job_id: &str) -> Option<JobState> {
    job_store_record(job_id).map(|record| record.state)
}

/// Removes a reserved target that is still empty. Only yt-dlp
/// starts ask for this: their engine removes the empty reservation
/// before spawning, so a pause or failure before the spawn must
/// not leave it behind either. A target with bytes in it is a
/// real file and is never deleted here.
async fn remove_empty_reserved_target(target: &Path) {
    if let Ok(metadata) = tokio::fs::metadata(target).await {
        if metadata.len() == 0 {
            let _ = tokio::fs::remove_file(target).await;
        }
    }
}

/// Aborts a start whose cancel landed before anything spawned. The
/// checkpoint goes now, while no transfer can be reusing it, under
/// the same guards as every other delete: never a live recording,
/// never a finished file, never outside the download directory. The
/// channel is marked Cancelled before the delete and the sender is
/// dropped only after the row flips, both under the registry lock,
/// so a pause during the delete is refused as already cancelling
/// and a second cancel routes here instead of taking the cleanup
/// branch that would delete the same files a second time.
async fn abort_cancelled_start(
    app: &tauri::AppHandle,
    job_id: &str,
    target: Option<&Path>,
    live: bool,
) -> String {
    lock_job_controls().mark_cancelled(job_id);
    if let Some(target) = target {
        if !live && finish_may_delete_target(job_id, target) {
            delete_desktop_resume_files(target).await;
        }
    }
    let detail = if live || job_is_live(job_id) {
        "Recording stopped · partial file kept"
    } else {
        "Cancelled"
    };
    let mut controls = lock_job_controls();
    with_job_store(|store| {
        let _ = note_job_store("update_state", store.update_state(job_id, JobState::Cancelled, Some(detail), None));
    });
    emit_job_event(app, "download-cancelled", json!({ "jobId": job_id }));
    // The delete is done and the row has flipped under this lock,
    // so a pending cancel recorded while the channel was closed
    // has no work left and must not block a later start.
    controls.clear_pending_cancel(job_id);
    controls.remove(job_id);
    CANCELLED_BEFORE_START.to_string()
}

/// Aborts a start whose pause landed before anything spawned. The
/// checkpoint and target stay exactly as they are, so the resume
/// reuses them; no bytes were written by this start. The channel
/// is re-read under the registry lock and the row flips under the
/// same lock, so a cancel landing while the pause abort was on its
/// way here wins instead of being overwritten by the Paused flip:
/// a cancel either lands before the lock and is seen, or after the
/// sender is dropped and takes the cleanup branch itself.
async fn abort_paused_start(
    app: &tauri::AppHandle,
    job_id: &str,
    target: &Path,
    live: bool,
    remove_empty_target: bool,
) -> String {
    if remove_empty_target
        && lock_job_controls().control_value(job_id) != Some(DownloadControl::Cancelled)
    {
        // Outside the lock, then the flip below re-reads the
        // channel under it, so a cancel landing during the delete
        // still wins.
        remove_empty_reserved_target(target).await;
    }
    {
        let mut controls = lock_job_controls();
        if controls.control_value(job_id) != Some(DownloadControl::Cancelled) {
            let detail = if live {
                "Paused · partial recording kept"
            } else {
                "Paused · partial file saved"
            };
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(job_id, JobState::Paused, Some(detail), None));
                if !live {
                    let _ = note_job_store("refresh_segments", store.refresh_segments(job_id));
                }
            });
            emit_job_event(app, "download-paused", json!({ "jobId": job_id, "targetPath": target.to_string_lossy() }));
            controls.remove(job_id);
            return PAUSED_BEFORE_START.to_string();
        }
    }
    abort_cancelled_start(app, job_id, Some(target), live).await
}

/// The stop check every start runs after its probe or reservation,
/// before spawning. The durable row is consulted beside the control
/// channel: a cancel that landed before the start command ran
/// flipped the row to Cancelled without ever seeing a sender, and
/// that flip must not be overwritten by this start.
async fn abort_start_if_stopped(
    app: &tauri::AppHandle,
    job_id: &str,
    target: &Path,
    live: bool,
    remove_empty_target: bool,
    control_rx: &watch::Receiver<DownloadControl>,
) -> Option<String> {
    if *control_rx.borrow() == DownloadControl::Cancelled
        || job_store_state(job_id) == Some(JobState::Cancelled)
    {
        Some(abort_cancelled_start(app, job_id, Some(target), live).await)
    } else if *control_rx.borrow() == DownloadControl::Paused {
        Some(abort_paused_start(app, job_id, target, live, remove_empty_target).await)
    } else {
        None
    }
}

/// Reports a start that failed before spawning. A cancel that landed
/// during the failed probe or reservation still wins: the row ends
/// Cancelled with its checkpoint deleted, not Failed with the probe
/// error. A pause does not hide a real start failure; the row ends
/// Failed with the error named and its checkpoint kept. The channel
/// and the row are re-read under the registry lock and the Failed
/// flip happens under the same lock, so a cancel arriving while
/// the failure was being reported is either seen here or lands
/// after the sender is dropped and takes the cleanup branch.
async fn fail_start(
    app: &tauri::AppHandle,
    job_id: &str,
    target: Option<&Path>,
    live: bool,
    remove_empty_target: bool,
    error: String,
) -> String {
    if remove_empty_target {
        if let Some(target) = target {
            // Outside the lock; the flip below re-reads the
            // channel and the row under it, so a cancel landing
            // during the delete still wins.
            remove_empty_reserved_target(target).await;
        }
    }
    {
        let mut controls = lock_job_controls();
        let cancelled = controls.control_value(job_id)
            == Some(DownloadControl::Cancelled)
            || job_store_state(job_id) == Some(JobState::Cancelled);
        if !cancelled {
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(job_id, JobState::Failed, Some("Could not start"), Some(&error)));
            });
            controls.remove(job_id);
            return error;
        }
        controls.mark_cancelled(job_id);
    }
    abort_cancelled_start(app, job_id, target, live).await
}

/// Claims one start before its first await, atomically against a
/// queued cancel and a remove: the control channel is registered
/// (applying any queued pause or cancel) and the durable record
/// is written, all under the registry lock, unless a cancel or a
/// removal already landed, in which case no record is written and
/// the start aborts. A cancel of the queued job decided under the
/// same lock either lands before this claim, and is honoured
/// here, or after it, when the row already reads Downloading and
/// the queued cancel is refused. Every start command runs this
/// first, desktop, browser and queued dispatcher starts alike,
/// because they all funnel through them.
async fn claim_start(
    app: &tauri::AppHandle,
    job_id: &str,
    record: JobRecord,
    target_hint: Option<PathBuf>,
    live: bool,
) -> Result<watch::Receiver<DownloadControl>, String> {
    let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
    let cancelled_target = {
        let mut controls = lock_job_controls();
        controls.claim(job_id, control_tx)?;
        if *control_rx.borrow() == DownloadControl::Cancelled
            || job_store_state(job_id) == Some(JobState::Cancelled)
        {
            controls.mark_cancelled(job_id);
            Some(job_target_path(job_id).or(target_hint))
        } else {
            with_job_store(|store| {
                let _ = note_job_store("start_job", store.start_job(record));
            });
            None
        }
    };
    if let Some(target) = cancelled_target {
        return Err(abort_cancelled_start(app, job_id, target.as_deref(), live).await);
    }
    Ok(control_rx)
}

/// Corrects the record a start wrote before its target was reserved
/// or probed, so a resume finds the checkpoint under the real
/// target. Runs before the stop check: a pause abort then leaves a
/// Paused row pointing at the target it will resume from.
fn correct_start_record(job_id: &str, target: &Path, name: Option<&str>) {
    with_job_store(|store| {
        if let Some(mut stored) = store.get(job_id).cloned() {
            stored.target_path = Some(target.to_string_lossy().to_string());
            stored.checkpoint_path = Some(
                partial_download_metadata_path(target).to_string_lossy().to_string(),
            );
            if let Some(name) = name {
                stored.name = name.to_string();
            }
            let _ = note_job_store("upsert", store.upsert(stored));
        }
    });
}

/// Reports the final outcome of a download task. The channel is
/// re-read under the registry lock and every arm that does not
/// delete files flips the row, emits and drops the sender under
/// the same lock, so a cancel arriving while the finish was being
/// reported is either seen here or lands after the sender is
/// dropped and takes the cleanup branch itself. The deleting arm
/// marks the channel Cancelled before releasing the lock for the
/// delete, so a pause during the delete is refused and a second
/// cancel is satisfied by the flip that follows. Every arm ends
/// the task's registry ownership in the same critical section,
/// clearing a pending cancel the finish honoured or superseded.
/// Completed always wins over a racing cancel: the file is whole, so the completion
/// event is what the UI sees. A live recording keeps its partial
/// file on every arm.
async fn finish_desktop_download(
    app: &tauri::AppHandle,
    job_id: &str,
    target: &Path,
    result: Result<DownloadOutcome, String>,
    live: bool,
) {
    let deleting = {
        let mut controls = lock_job_controls();
        // A cancel that landed after the transfer returned may
        // only exist as the pending cancel: every receiver can
        // have dropped before this lock was taken.
        let cancelled = controls.control_value(job_id)
            == Some(DownloadControl::Cancelled)
            || controls.has_pending_cancel(job_id);
        match finish_action(result.as_ref().ok().copied(), cancelled, live) {
            FinishAction::Completed => {
                mark_job_completed(job_id, target);
                let final_path = target.to_string_lossy().to_string();
                with_job_store(|store| {
                    if let Some(mut record) = store.get(job_id).cloned() {
                        if record.target_path.as_deref() != Some(final_path.as_str()) {
                            record.target_path = Some(final_path.clone());
                            let _ = note_job_store("upsert", store.upsert(record));
                        }
                    }
                    let _ = note_job_store("update_state", store.update_state(
                        job_id,
                        JobState::Completed,
                        Some(&format!("Saved · {final_path}")),
                        None,
                    ));
                });
                emit_job_event(app, "download-complete", json!({ "jobId": job_id, "path": final_path }));
                controls.finish_task(job_id);
                false
            }
            FinishAction::Paused => {
                let detail = if live {
                    "Paused · partial recording kept"
                } else {
                    "Paused · partial file saved"
                };
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(job_id, JobState::Paused, Some(detail), None));
                    if !live {
                        let _ = note_job_store("refresh_segments", store.refresh_segments(job_id));
                    }
                });
                emit_job_event(app, "download-paused", json!({ "jobId": job_id, "targetPath": target.to_string_lossy() }));
                controls.finish_task(job_id);
                false
            }
            FinishAction::Cancelled => {
                let detail = if live {
                    "Recording stopped · partial file kept"
                } else {
                    "Cancelled"
                };
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(job_id, JobState::Cancelled, Some(detail), None));
                });
                emit_job_event(app, "download-cancelled", json!({ "jobId": job_id }));
                controls.finish_task(job_id);
                false
            }
            FinishAction::Failed => {
                let error = result.err().unwrap_or_default();
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(
                        job_id,
                        JobState::Failed,
                        Some("Transfer interrupted · partial data kept"),
                        Some(&error),
                    ));
                    if !live {
                        let _ = note_job_store("refresh_segments", store.refresh_segments(job_id));
                    }
                });
                emit_job_event(app, "download-error", json!({ "jobId": job_id, "error": error, "targetPath": target.to_string_lossy() }));
                controls.finish_task(job_id);
                false
            }
            FinishAction::CancelledDeleting => {
                controls.mark_cancelled(job_id);
                true
            }
        }
    };
    if deleting {
        // The target is the task's own, but the same guards as a
        // cancel cleanup apply: never a live recording, never a
        // finished file, never outside the download directory.
        if finish_may_delete_target(job_id, target) {
            delete_desktop_resume_files(target).await;
        }
        let mut controls = lock_job_controls();
        with_job_store(|store| {
            let _ = note_job_store("update_state", store.update_state(job_id, JobState::Cancelled, Some("Cancelled"), None));
        });
        emit_job_event(app, "download-cancelled", json!({ "jobId": job_id }));
        controls.finish_task(job_id);
    }
}

fn rate_limiter() -> Arc<GlobalRateLimiter> {
    RATE_LIMITER.get_or_init(|| Arc::new(GlobalRateLimiter::new())).clone()
}

#[tauri::command]
async fn set_speed_limit(bytes_per_second: u64, app: tauri::AppHandle) -> Result<(), String> {
    let limit = bytes_per_second.min(1_073_741_824);
    rate_limiter().set_limit(limit);
    let config_dir = app.path().app_config_dir().map_err(|error| error.to_string())?;
    tokio::fs::create_dir_all(&config_dir).await.map_err(|error| error.to_string())?;
    tokio::fs::write(config_dir.join("speed-limit.bytes"), limit.to_string()).await
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// The frontend syncs the Simultaneous downloads setting here on
/// load and on every change, so the backend can hold browser
/// starts and resumes to the same limit the dispatcher uses. The
/// value is persisted like the speed limit, so the next launch
/// knows it before the webview loads. Settings only offers 1 to 4;
/// anything else is refused rather than clamped into a limit the
/// user never chose.
#[tauri::command]
async fn set_parallel_limit(parallel: usize, app: tauri::AppHandle) -> Result<(), String> {
    if !(1..=4).contains(&parallel) {
        return Err("Simultaneous downloads must be between 1 and 4.".into());
    }
    *lock_parallel_limit() = Some(parallel);
    let config_dir = app.path().app_config_dir().map_err(|error| error.to_string())?;
    tokio::fs::create_dir_all(&config_dir).await.map_err(|error| error.to_string())?;
    tokio::fs::write(config_dir.join("parallel-limit.count"), parallel.to_string()).await
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn valid_scheduler_job_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 64
        && value.chars().all(|character| character.is_ascii_alphanumeric() || character == '-')
}

fn valid_local_datetime_shape(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 16
        && bytes[4] == b'-' && bytes[7] == b'-' && bytes[10] == b'T' && bytes[13] == b':'
        && bytes.iter().enumerate().all(|(index, byte)| {
            [4, 7, 10, 13].contains(&index) || byte.is_ascii_digit()
        })
}

// Only the Windows scheduler path calls this, on other
// platforms it is dead code, and the unconditional unit test below
// still needs it, so the lint is silenced there instead of cfg-ing
// the function (and its test) away.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn powershell_literal(value: &str) -> String {
    value.replace('\'', "''")
}

/// Scheduled-wake helpers shared by the platform implementations below.
/// `local_date_time` is always validated with `valid_local_datetime_shape`
/// ("YYYY-MM-DDTHH:mm") before these run.
#[cfg(target_os = "macos")]
fn wake_datetime_parts(local_date_time: &str) -> Option<(u32, u32, u32, u32, u32)> {
    if !valid_local_datetime_shape(local_date_time) {
        return None;
    }
    let year = local_date_time.get(0..4)?.parse().ok()?;
    let month = local_date_time.get(5..7)?.parse().ok()?;
    let day = local_date_time.get(8..10)?.parse().ok()?;
    let hour = local_date_time.get(11..13)?.parse().ok()?;
    let minute = local_date_time.get(14..16)?.parse().ok()?;
    Some((year, month, day, hour, minute))
}

/// Executable to launch at the scheduled time. An AppImage sets $APPIMAGE
/// to its own image file; `current_exe()` inside an AppImage points at a
/// path under the (ephemeral) FUSE mount, which is gone after a reboot,
/// so the image file wins when it is set.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn wake_executable() -> Result<PathBuf, String> {
    if let Some(image) = std::env::var_os("APPIMAGE") {
        let image = PathBuf::from(image);
        if !image.as_os_str().is_empty() {
            return Ok(image);
        }
    }
    std::env::current_exe().map_err(|error| error.to_string())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn home_dir() -> Result<PathBuf, String> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
        .ok_or_else(|| "HOME is not available.".to_string())
}

#[cfg(target_os = "linux")]
fn systemd_exec_arg(path: &Path) -> String {
    let text = path.to_string_lossy();
    if text
        .chars()
        .any(|c| c.is_whitespace() || c == '"' || c == '\\')
    {
        format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
    } else {
        text.into_owned()
    }
}

#[cfg(target_os = "macos")]
fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// systemd user timer + service units for a one-shot wake (Linux).
/// The timer wakes the machine from suspend when the platform allows it
/// (`WakeSystem=true`); `Persistent=true` runs a missed launch at the next
/// login/boot instead of dropping it.
#[cfg(target_os = "linux")]
fn systemd_wake_units(executable: &Path, local_date_time: &str) -> (String, String) {
    let on_calendar = format!("{} {}:00", &local_date_time[..10], &local_date_time[11..16]);
    let timer = format!(
        "[Unit]\nDescription=ThunderLoad scheduled launch\n\n[Timer]\nOnCalendar={on_calendar}\nWakeSystem=true\nPersistent=true\n\n[Install]\nWantedBy=timers.target\n"
    );
    let service = format!(
        "[Unit]\nDescription=ThunderLoad scheduled launch\n\n[Service]\nType=oneshot\nExecStart={}\n",
        systemd_exec_arg(executable)
    );
    (timer, service)
}

#[cfg(target_os = "linux")]
fn systemd_wake_unit_names(job_id: &str) -> (String, String) {
    (
        format!("thunderload-wake-{job_id}.timer"),
        format!("thunderload-wake-{job_id}.service"),
    )
}

/// launchd agent plist for a one-shot scheduled launch (macOS).
/// launchd has no wake-from-sleep: if the Mac is asleep at the scheduled
/// time the launch is skipped, which the success message says plainly.
#[cfg(target_os = "macos")]
fn launchd_wake_plist(executable: &Path, job_id: &str, local_date_time: &str) -> Option<String> {
    let (year, month, day, hour, minute) = wake_datetime_parts(local_date_time)?;
    Some(format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\">\n<dict>\n  <key>Label</key>\n  <string>com.thunderload.wake-{job_id}</string>\n  <key>ProgramArguments</key>\n  <array>\n    <string>{}</string>\n  </array>\n  <key>StartCalendarInterval</key>\n  <dict>\n    <key>Year</key>\n    <integer>{year}</integer>\n    <key>Month</key>\n    <integer>{month}</integer>\n    <key>Day</key>\n    <integer>{day}</integer>\n    <key>Hour</key>\n    <integer>{hour}</integer>\n    <key>Minute</key>\n    <integer>{minute}</integer>\n  </dict>\n</dict>\n</plist>\n",
        xml_escape(&executable.to_string_lossy())
    ))
}

/// Current local time in the validated "YYYY-MM-DDTHH:mm" shape, via the
/// `date` command (present on every Linux desktop and macOS). Used for
/// the future-time check in `schedule_app_wake`; None when the command is
/// unavailable, in which case the backends still decide (systemd fires a
/// past-due timer at once, launchd waits for the next match — both
/// visible, neither silent).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn local_now_shaped() -> Option<String> {
    let output = Command::new("date").arg("+%Y-%m-%dT%H:%M").output().ok()?;
    if !output.status.success() {
        return None;
    }
    let now = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if valid_local_datetime_shape(&now) {
        Some(now)
    } else {
        None
    }
}

#[tauri::command]
async fn schedule_app_wake(
    job_id: String,
    local_date_time: String,
    app: tauri::AppHandle,
) -> Result<String, String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid scheduled job identifier.".into());
    }
    if !valid_local_datetime_shape(&local_date_time) {
        return Err("Scheduled time must use YYYY-MM-DDTHH:mm local time.".into());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        // The validated shape makes lexicographic comparison chronological.
        // Windows rejects past times in its PowerShell script; this is the
        // same check for the systemd/launchd backends.
        if let Some(now) = local_now_shaped() {
            if local_date_time <= now {
                return Err("The scheduled time must be in the future.".into());
            }
        }
    }

    #[cfg(target_os = "windows")]
    {
        let executable = std::env::current_exe().map_err(|error| error.to_string())?;
        let executable = powershell_literal(&executable.to_string_lossy());
        let task_name = format!("ThunderLoad-{job_id}");
        let script_dir = app.path().app_config_dir().map_err(|error| error.to_string())?.join("scheduled");
        tokio::fs::create_dir_all(&script_dir).await.map_err(|error| error.to_string())?;
        let script_path = script_dir.join(format!("wake-{job_id}.ps1"));
        let proc_name = powershell_literal(
            std::env::current_exe().ok().and_then(|p| p.file_stem().map(|s| s.to_string_lossy().into_owned())).as_deref().unwrap_or("thunderload-desktop")
        );
        let script = format!(
            "\u{FEFF}$exe = '{executable}'\nif (-not (Get-Process -Name '{proc_name}' -ErrorAction SilentlyContinue)) {{ Start-Process -FilePath $exe }}\n"
        );
        tokio::fs::write(&script_path, script).await.map_err(|error| error.to_string())?;

        let task_name_ps = powershell_literal(&task_name);
        let script_path_ps = powershell_literal(&script_path.to_string_lossy());
        let datetime_ps = powershell_literal(&local_date_time);
        let command = format!(
            "$when = [datetime]::ParseExact('{datetime_ps}', 'yyyy-MM-ddTHH:mm', [Globalization.CultureInfo]::InvariantCulture);              if ($when -le (Get-Date)) {{ throw 'The scheduled time must be in the future.' }};              $action = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File \"{script_path_ps}\"';              $trigger = New-ScheduledTaskTrigger -Once -At $when;              $settings = New-ScheduledTaskSettingsSet -WakeToRun -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries;              $principal = New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited;              Register-ScheduledTask -TaskName '{task_name_ps}' -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null"
        );
        let result = hidden_command("powershell.exe")
            .args(["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", &command])
            .output()
            .map_err(|error| format!("Could not start Windows Task Scheduler: {error}"))?;
        if !result.status.success() {
            let _ = tokio::fs::remove_file(&script_path).await;
            let stderr = String::from_utf8_lossy(&result.stderr).trim().to_string();
            return Err(if stderr.is_empty() {
                "Windows Task Scheduler refused the wake task.".into()
            } else {
                format!("Windows Task Scheduler: {stderr}")
            });
        }
        Ok(format!("Windows wake task registered for {local_date_time}. Wake from sleep depends on your Windows power settings."))
    }
    #[cfg(target_os = "linux")]
    {
        let _ = app;
        let executable = wake_executable()?;
        let (timer_name, service_name) = systemd_wake_unit_names(&job_id);
        let unit_dir = home_dir()?.join(".config").join("systemd").join("user");
        tokio::fs::create_dir_all(&unit_dir)
            .await
            .map_err(|error| error.to_string())?;
        let (timer, service) = systemd_wake_units(&executable, &local_date_time);
        let timer_path = unit_dir.join(&timer_name);
        let service_path = unit_dir.join(&service_name);
        tokio::fs::write(&timer_path, timer)
            .await
            .map_err(|error| error.to_string())?;
        if let Err(error) = tokio::fs::write(&service_path, service).await {
            let _ = tokio::fs::remove_file(&timer_path).await;
            return Err(error.to_string());
        }
        let enabled = Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .output()
            .and_then(|output| {
                if output.status.success() {
                    Command::new("systemctl")
                        .args(["--user", "enable", "--now", &timer_name])
                        .output()
                } else {
                    Ok(output)
                }
            });
        match enabled {
            Ok(output) if output.status.success() => Ok(format!("Linux wake timer registered for {local_date_time}. Wake from sleep depends on systemd and your power settings.")),
            Ok(output) => {
                let _ = tokio::fs::remove_file(&timer_path).await;
                let _ = tokio::fs::remove_file(&service_path).await;
                let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                Err(if stderr.is_empty() { "systemd refused the wake timer.".into() } else { format!("systemctl: {stderr}") })
            }
            Err(error) => {
                let _ = tokio::fs::remove_file(&timer_path).await;
                let _ = tokio::fs::remove_file(&service_path).await;
                Err(format!("Could not run systemctl: {error}"))
            }
        }
    }
    #[cfg(target_os = "macos")]
    {
        let _ = app;
        let executable = wake_executable()?;
        let plist = launchd_wake_plist(&executable, &job_id, &local_date_time)
            .ok_or_else(|| "Scheduled time must use YYYY-MM-DDTHH:mm local time.".to_string())?;
        let agent_dir = home_dir()?.join("Library").join("LaunchAgents");
        tokio::fs::create_dir_all(&agent_dir)
            .await
            .map_err(|error| error.to_string())?;
        let plist_path = agent_dir.join(format!("com.thunderload.wake-{job_id}.plist"));
        tokio::fs::write(&plist_path, plist)
            .await
            .map_err(|error| error.to_string())?;
        // Unload a previous agent of the same name first: `load` refuses
        // an already-loaded label.
        let _ = Command::new("launchctl")
            .args(["unload", &plist_path.to_string_lossy()])
            .output();
        let loaded = Command::new("launchctl")
            .args(["load", &plist_path.to_string_lossy()])
            .output();
        match loaded {
            Ok(output) if output.status.success() => Ok(format!("macOS scheduled launch registered for {local_date_time}. Note: launchd does not wake a sleeping Mac — the app launches only if the Mac is awake at that time (use `pmset schedule wake` with admin rights to wake it).")),
            Ok(output) => {
                let _ = tokio::fs::remove_file(&plist_path).await;
                let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                Err(if stderr.is_empty() { "launchd refused the scheduled launch.".into() } else { format!("launchctl: {stderr}") })
            }
            Err(error) => {
                let _ = tokio::fs::remove_file(&plist_path).await;
                Err(format!("Could not run launchctl: {error}"))
            }
        }
    }
    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        let _ = (local_date_time, app);
        Err("OS-level scheduled launch is not supported on this platform.".into())
    }
}

#[tauri::command]
async fn cancel_app_wake(job_id: String, app: tauri::AppHandle) -> Result<(), String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid scheduled job identifier.".into());
    }
    #[cfg(target_os = "windows")]
    {
        let task_name = powershell_literal(&format!("ThunderLoad-{job_id}"));
        let command = format!("Unregister-ScheduledTask -TaskName '{task_name}' -Confirm:$false -ErrorAction SilentlyContinue");
        let result = hidden_command("powershell.exe")
            .args(["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", &command])
            .output()
            .map_err(|error| format!("Could not update Windows Task Scheduler: {error}"))?;
        if !result.status.success() {
            return Err(String::from_utf8_lossy(&result.stderr).trim().to_string());
        }
        if let Ok(config_dir) = app.path().app_config_dir() {
            let _ = tokio::fs::remove_file(config_dir.join("scheduled").join(format!("wake-{job_id}.ps1"))).await;
        }
        Ok(())
    }
    #[cfg(target_os = "linux")]
    {
        let _ = app;
        let (timer_name, service_name) = systemd_wake_unit_names(&job_id);
        // Idempotent by design: disabling a timer that was never
        // registered exits non-zero, which is not an error here.
        let _ = Command::new("systemctl")
            .args(["--user", "disable", "--now", &timer_name])
            .output();
        if let Ok(unit_dir) =
            home_dir().map(|home| home.join(".config").join("systemd").join("user"))
        {
            let _ = tokio::fs::remove_file(unit_dir.join(&timer_name)).await;
            let _ = tokio::fs::remove_file(unit_dir.join(&service_name)).await;
        }
        let _ = Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .output();
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        let _ = app;
        if let Ok(plist_path) = home_dir().map(|home| {
            home.join("Library")
                .join("LaunchAgents")
                .join(format!("com.thunderload.wake-{job_id}.plist"))
        }) {
            let _ = Command::new("launchctl")
                .args(["unload", &plist_path.to_string_lossy()])
                .output();
            let _ = tokio::fs::remove_file(&plist_path).await;
        }
        Ok(())
    }
    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        let _ = app;
        Err("OS-level scheduled launch is not supported on this platform.".into())
    }
}

/// Re-arms a recurring schedule after one occurrence fired.
/// Returns the next fire time (ms since epoch), or None when there
/// is no next run — the job is one-shot, unknown, or its series
/// ended. Called by the frontend dispatcher before the occurrence
/// starts, so the next run is armed in the durable row first.
#[tauri::command]
async fn advance_schedule(job_id: String, fired_at_ms: u64) -> Result<Option<u64>, String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let Some(store) = JOB_STORE.get() else {
        return Ok(None);
    };
    let Some(mut store) = lock_job_store(store) else {
        return Err(
            "the job history lock is poisoned, so history will not be saved for this run".into(),
        );
    };
    note_job_store_saved("advance_schedule", store.advance_schedule(&job_id, fired_at_ms), |(_, saved)| *saved)
        .map(|(next, _)| next)
        .map_err(|error| error.to_string())
}

/// Records a failed scheduled start for a recurring series.
/// Returns the next fire time while the series continues, or None
/// when the retry cap stopped it (or the job is not a recurring
/// series). Called by the frontend dispatcher when the start
/// command for a scheduled occurrence throws.
#[tauri::command]
async fn note_schedule_failure(job_id: String) -> Result<Option<u64>, String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let Some(store) = JOB_STORE.get() else {
        return Ok(None);
    };
    let Some(mut store) = lock_job_store(store) else {
        return Err(
            "the job history lock is poisoned, so history will not be saved for this run".into(),
        );
    };
    note_job_store_saved("note_schedule_failure", store.note_schedule_failure(&job_id), |(_, saved)| *saved)
        .map(|(next, _)| next)
        .map_err(|error| error.to_string())
}

/// Re-queues a recurring job whose occurrence finished.
/// Returns the next fire time, or None when the row is not a
/// finished recurring series or the series has ended. Called by
/// the frontend when a recurring occurrence completes or fails.
#[tauri::command]
async fn requeue_recurring_job(job_id: String) -> Result<Option<u64>, String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let Some(store) = JOB_STORE.get() else {
        return Ok(None);
    };
    let Some(mut store) = lock_job_store(store) else {
        return Err(
            "the job history lock is poisoned, so history will not be saved for this run".into(),
        );
    };
    note_job_store_saved("requeue_recurring", store.requeue_recurring(&job_id), |(_, saved)| *saved)
        .map(|(next, _)| next)
        .map_err(|error| error.to_string())
}

#[tauri::command]
async fn pause_download(job_id: String) -> Result<(), String> {
    // A pause during a start must take effect, not error: with a
    // live channel it sends straight through, and before the start
    // claims one (the dispatcher is still preparing it, or a due
    // job waits for a slot) the intent queues and the start applies
    // it at claim time. The row is read and the intent queued
    // under the same registry lock, so the decision cannot go
    // stale in between: a start that finished before the lock was
    // taken is seen finished, and no intent is left behind to
    // pause a later start. A queued intent is tied to the start
    // generation it belongs to and expires with it, which is what
    // makes queueing during a start that already aborted safe.
    // A job that is not on its way anywhere gets an answer that
    // names its actual state instead.
    let (outcome, record) = {
        let mut controls = lock_job_controls();
        let record = job_store_record(&job_id);
        let due_queued = record
            .as_ref()
            .map(|record| record.is_due_queued(thunderload_engine::now_ms()))
            .unwrap_or(false);
        let queue_if_inactive = controls.is_starting(&job_id) || due_queued;
        (controls.pause(&job_id, queue_if_inactive), record)
    };
    match outcome {
        PauseOutcome::Sent | PauseOutcome::Queued => Ok(()),
        PauseOutcome::AlreadyCancelling => {
            Err("This download is already cancelling.".into())
        }
        PauseOutcome::NotActive => Err(match record.map(|record| record.state) {
            Some(JobState::Paused) => "This download is already paused.".into(),
            Some(JobState::Completed) | Some(JobState::Cancelled) => {
                "This download has already finished.".into()
            }
            Some(JobState::Queued) => "This download has not started yet.".into(),
            _ => "This download is not active. Resume it from the queue.".into(),
        }),
    }
}

fn normalize_lexical(path: &Path) -> Option<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => return None,
            std::path::Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    Some(normalized)
}

fn is_within_download_dir(target: &Path) -> bool {
    if target.as_os_str().is_empty() || target.file_name().is_none() {
        return false;
    }
    if target.components().any(|component| matches!(component, std::path::Component::ParentDir)) {
        return false;
    }
    let base = default_download_dir();
    // A path is "within" the base only when it is strictly below it:
    // a plain `starts_with` also matches a sibling directory whose
    // name merely shares the base prefix ("ThunderLoad2"), and on
    // Windows the comparison must be case-insensitive. The canonical
    // target's ancestors are walked so a not-yet-existing file still
    // resolves through its nearest existing parent.
    let path_is_within = |candidate: &Path, root: &Path| -> bool {
        if cfg!(target_os = "windows") {
            let c = candidate.to_string_lossy().to_ascii_lowercase();
            let r = root.to_string_lossy().to_ascii_lowercase();
            let r_trim = r.trim_end_matches('\\');
            c.len() > r_trim.len() && c.starts_with(r_trim) && c.as_bytes().get(r_trim.len()) == Some(&b'\\')
        } else {
            candidate.starts_with(root) && candidate != root
        }
    };
    if let Ok(canon_base) = std::fs::canonicalize(&base) {
        if let Ok(canon_target) = std::fs::canonicalize(target) {
            return path_is_within(&canon_target, &canon_base);
        }
        let mut cursor = target.parent();
        while let Some(ancestor) = cursor {
            if let Ok(canon_ancestor) = std::fs::canonicalize(ancestor) {
                return canon_ancestor == canon_base || path_is_within(&canon_ancestor, &canon_base);
            }
            cursor = ancestor.parent();
        }
        return false;
    }
    match (normalize_lexical(&base), normalize_lexical(target)) {
        (Some(norm_base), Some(norm_target)) => path_is_within(&norm_target, &norm_base),
        _ => false,
    }
}

/// A frontend-supplied resume target is only trusted inside
/// the download directory — a path outside it (or a bare filename
/// that escapes via `..`) is refused instead of written to.
fn validated_resume_target(target_path: &str) -> Result<PathBuf, String> {
    let target = PathBuf::from(target_path);
    if !is_within_download_dir(&target) {
        return Err("The saved download location is outside the ThunderLoad folder.".into());
    }
    Ok(target)
}

#[tauri::command]
#[allow(unused_variables)]
async fn cancel_download(job_id: String, target_path: String, app: tauri::AppHandle) -> Result<(), String> {
    // A starting or running job takes the cancel through its
    // control channel; the sender stays registered until the start
    // or task reports the outcome, so a second cancel routes the
    // same way instead of deleting the checkpoint being reused.
    // Only a job with no live channel takes the cleanup branch
    // below, and a start that runs after it sees the Cancelled row
    // and aborts instead of overwriting it.
    let actively_running = lock_job_controls().cancel(&job_id);
    if !actively_running {
        // The task already finished. If it completed, the target is a
        // finished file and must not be deleted — the completion event
        // already told (or will tell) the UI, so there is nothing to flip
        // and nothing to emit. This is the one early return that stays:
        // flipping a Completed row to Cancelled would corrupt it.
        // The in-memory map only covers this app session, the
        // durable row may already be Completed after a restart, so
        // consult the store too.
        if job_completed(&job_id) || job_store_completed(&job_id) {
            clear_pending_cancel(&job_id);
            return Ok(());
        }
        // The delete target is the row's stored target, the
        // path the backend itself reserved. The frontend-supplied
        // path is only a hint and never authorizes a delete of
        // itself, so it is not consulted here at all: a supplied
        // path that disagreed with the stored target used to delete
        // nothing, while the row still flipped to Cancelled and
        // cleared its target — leaving the checkpoint and partial
        // behind for the next startup's orphan import to resurrect
        // as a brand-new Interrupted job. Deleting the stored target
        // closes that: a match, an empty supplied path, and a
        // mismatch all clean up the same backend-reserved files.
        // A job with no stored target still deletes nothing — a
        // supplied path with nothing to check it against must never
        // point a delete at an arbitrary path (Item 1). The
        // `target_path` parameter stays in the command signature
        // for the frontend call; the backend no longer trusts it.
        let delete_target = job_target_path(&job_id);
        // A live recording's partial file IS the recording: a cancel
        // that arrives after its task ended (a Paused live job has no
        // live task) must not delete it. The live task itself keeps the
        // file on every finish path, so this branch is the only place
        // a live target could still be lost. The row still flips to
        // Cancelled — the recording stopped — with the kept-file detail.
        // MC5: a guard failure (out-of-directory target) skips the
        // delete only — the flip and the event below still run, so
        // the UI never strands on "Cancelling".
        if cancel_may_delete_target(job_is_live(&job_id), false) {
            if let Some(target) = delete_target {
                if is_within_download_dir(&target) {
                    // Item 4: the task may have completed between the
                    // job_completed check above and this delete. If it
                    // did, the target is a finished file: delete
                    // nothing, leave the row Completed, and emit no
                    // cancel for it. (the durable row counts
                    // here too, not just the in-memory map.)
                    if job_completed(&job_id) || job_store_completed(&job_id) {
                        clear_pending_cancel(&job_id);
                        return Ok(());
                    }
                    delete_desktop_resume_files(&target).await;
                }
            }
        }
        let cancelled_detail = if job_is_live(&job_id) { "Recording stopped · partial file kept" } else { "Cancelled" };
        with_job_store(|store| {
            let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Cancelled, Some(cancelled_detail), None));
        });
        // No task is alive to report the cancellation (e.g. the job was
        // already Paused, so its task ended), so emit it here — otherwise
        // the UI would stay on "Cancelling" forever. When the task is
        // alive it emits the event itself, so this never double-emits.
        emit_job_event(&app, "download-cancelled", json!({ "jobId": job_id }));
        clear_pending_cancel(&job_id);
    }
    Ok(())
}

#[tauri::command]
async fn start_download(
    job_id: String,
    url: String,
    filename: String,
    target_path: Option<String>,
    connections: usize,
    scheduled_at: Option<u64>,
    app: tauri::AppHandle,
) -> Result<String, String> {
    let Some(_starting) = note_starting(&job_id) else {
        return Err(CLOSING_START_ERROR.into());
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS download URLs are supported".into());
    }
    let name = safe_filename(&filename, "download.bin");
    // Claim the control channel and record the job before reserving
    // the target: a pause or cancel during the reservation then
    // lands on a live channel instead of finding nothing, flipping
    // the durable row, and being overwritten by this start. The
    // record carries the resume target when there is one and is
    // corrected below once a fresh target is reserved.
    let resume_target = target_path.as_ref().map(PathBuf::from);
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::Direct, resume_target.as_deref());
    record.scheduled_at_ms = scheduled_at;
    // The connections this job started with, recorded in the durable
    // row so a resume after an app restart keeps the original count
    // instead of silently taking the live setting. The dispatcher
    // passes the recorded count back on resume (or the live setting
    // for a job with none recorded yet), so this is refreshed on
    // every (re)start.
    record.connections = Some(connections);
    let control_rx = claim_start(&app, &job_id, record, resume_target.clone(), false).await?;
    // A desktop resume of a browser-started job reuses the stored
    // handoff; a desktop-started job has none (None).
    let session = job_session(&job_id);
    let target = match target_path {
        // A resume target comes from the frontend, refuse it
        // when it points outside the download directory.
        Some(path) => match validated_resume_target(&path) {
            Ok(target) => target,
            Err(error) => {
                return Err(fail_start(&app, &job_id, resume_target.as_deref(), false, false, error).await);
            }
        },
        None => match reserve_download_path(&default_download_dir().join(&name)).await {
            Ok(target) => target,
            Err(error) => {
                return Err(fail_start(&app, &job_id, None, false, false, error.to_string()).await);
            }
        },
    };
    correct_start_record(&job_id, &target, None);
    if let Some(error) = abort_start_if_stopped(&app, &job_id, &target, false, false, &control_rx).await {
        return Err(error);
    }
    // Keep a second receiver and the finishing entry alive in the
    // task until the outcome is reported: the engine receiver
    // drops when the transfer returns, and a cancel, claim, remove
    // or resume in that window must still see the job as owned,
    // never fall into cleanup for a job that just completed.
    let transition_rx = control_rx.clone();
    let finishing = note_finishing(&job_id);

    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let limit = rate_limiter();
    let task_target = target.clone();
    // The progress task drains a buffered channel, after the
    // engine returns it could still emit stale progress events after
    // the terminal event below. The flag stops it the moment the
    // transfer is done; the receiver is dropped with the task.
    let progress_done = Arc::new(AtomicBool::new(false));
    let progress_done_for_task = progress_done.clone();
    tauri::async_runtime::spawn(async move {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<DownloadProgress>();
        let progress_app = app_for_task.clone();
        let progress_id = job_for_task.clone();
        tauri::async_runtime::spawn(async move {
            while let Some(progress) = progress_rx.recv().await {
                if progress_done_for_task.load(Ordering::SeqCst) {
                    break;
                }
                // Persist progress (throttled inside the store) so a
                // crash keeps the last reported position; the checkpoint
                // on disk stays authoritative for resume.
                let (downloaded, total, percent) = (progress.downloaded, progress.total, progress.percent);
                let (segments_done, segments_total) = (progress.segments_done, progress.segments_total);
                with_job_store(|store| {
                    let _ = note_job_store("note_progress", store.note_progress(&progress_id, downloaded, total, percent, segments_done, segments_total));
                });
                emit_job_event(&progress_app, "download-progress", json!({ "jobId": progress_id, "progress": progress }));
            }
        });
        let result = download_url_resumable_with_connections(&url, &task_target, session.as_ref(), connections, control_rx, limit, progress_tx).await;
        progress_done.store(true, Ordering::SeqCst);
        finish_desktop_download(&app_for_task, &job_for_task, &task_target, result.map_err(|error| error_text(&error)), false).await;
        drop(transition_rx);
        drop(finishing);
    });
    Ok(target.to_string_lossy().to_string())
}

#[tauri::command]
async fn start_hls_download(
    job_id: String,
    url: String,
    representation_id: Option<String>,
    audio_representation_id: Option<String>,
    filename: String,
    target_path: Option<String>,
    connections: usize,
    scheduled_at: Option<u64>,
    app: tauri::AppHandle,
) -> Result<String, String> {
    let Some(_starting) = note_starting(&job_id) else {
        return Err(CLOSING_START_ERROR.into());
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS playlist URLs are supported".into());
    }
    // The HLS selection travels with the job.
    // `url` is the MASTER playlist URL (the frontend passes videoUrl);
    // the chosen variant's identity is its media playlist URL, which the
    // frontend stores in representationId — HLS variants carry no
    // representation id of their own. Empty strings mean "no choice".
    // Built here, before the extension probe below, because
    // the probe needs it (Rust locals are not hoisted — E0425 if used
    // before this definition).
    let selection = HlsSelection {
        media_url: representation_id.clone().filter(|value| !value.trim().is_empty()),
        audio_group: audio_representation_id.clone().filter(|value| !value.trim().is_empty()),
    };
    // Resolve the container extension first
    // (ts for plain TS playlists, mp4 for fMP4) so the reserved target
    // gets the right name — reserving from the caller's filename alone
    // misnamed every TS stream as .mp4. Mirrors start_dash_download
    // and the link download path. The session is loaded
    // up front because the fresh-job extension probe needs it.
    //
    // The control channel is claimed and the job recorded BEFORE
    // the probe below. A pause or cancel during the probe then
    // finds a live control instead of flipping a row this start
    // overwrites, and the start aborts after the probe instead of
    // writing to disk. The record carries the resume target when
    // there is one and is corrected below once a fresh target is
    // reserved under its probed name.
    let resume_target = target_path.as_ref().map(PathBuf::from);
    let mut record = JobRecord::new_desktop(&job_id, &safe_filename(&filename, "video.mp4"), &url, JobKind::Hls, resume_target.as_deref());
    record.connections = Some(connections);
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = representation_id.clone();
    record.audio_representation_id = audio_representation_id.clone();
    let control_rx = claim_start(&app, &job_id, record, resume_target.clone(), false).await?;
    let session = job_session(&job_id);
    let name = match target_path {
        Some(_) => safe_filename(&filename, "video.mp4"),
        None => {
            match hls_output_extension(&url, &selection, session.as_ref(), &rate_limiter()).await {
                Ok(extension) => with_extension(&safe_filename(&filename, "video.mp4"), &extension),
                Err(error) => {
                    return Err(fail_start(&app, &job_id, resume_target.as_deref(), false, false, error.to_string()).await);
                }
            }
        }
    };
    // Resume reuses the paused job's target so the on-disk HLS checkpoint
    // is found; a fresh job reserves a new target, as before.
    let target_res = match target_path {
        Some(path) => validated_resume_target(&path),
        None => reserve_download_path(&default_download_dir().join(&name)).await.map_err(|error| error.to_string()),
    };
    let target = match target_res {
        Ok(target) => target,
        Err(error) => {
            return Err(fail_start(&app, &job_id, resume_target.as_deref(), false, false, error).await);
        }
    };
    correct_start_record(&job_id, &target, Some(&name));
    if let Some(error) = abort_start_if_stopped(&app, &job_id, &target, false, false, &control_rx).await {
        return Err(error);
    }
    // The session was loaded up front for the extension probe above;
    // it is the stored browser handoff for a desktop resume (None for
    // desktop jobs).
    // Keep a second receiver and the finishing entry alive in the
    // task until the outcome is reported: the engine receiver
    // drops when the transfer returns, and a cancel, claim, remove
    // or resume in that window must still see the job as owned,
    // never fall into cleanup for a job that just completed.
    let transition_rx = control_rx.clone();
    let finishing = note_finishing(&job_id);
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // Stop the progress task the moment the transfer is done, so
    // buffered progress events cannot land after the terminal event.
    let progress_done = Arc::new(AtomicBool::new(false));
    let progress_done_for_task = progress_done.clone();
    tauri::async_runtime::spawn(async move {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<DownloadProgress>();
        let progress_app = app_for_task.clone();
        let progress_id = job_for_task.clone();
        tauri::async_runtime::spawn(async move {
            while let Some(progress) = progress_rx.recv().await {
                if progress_done_for_task.load(Ordering::SeqCst) {
                    break;
                }
                // Persist progress (throttled inside the store) so a
                // crash keeps the last reported position; the checkpoint
                // on disk stays authoritative for resume.
                let (downloaded, total, percent) = (progress.downloaded, progress.total, progress.percent);
                let (segments_done, segments_total) = (progress.segments_done, progress.segments_total);
                with_job_store(|store| {
                    let _ = note_job_store("note_progress", store.note_progress(&progress_id, downloaded, total, percent, segments_done, segments_total));
                });
                emit_job_event(&progress_app, "download-progress", json!({ "jobId": progress_id, "progress": progress }));
            }
        });
        let result = download_hls_resumable(&url, &selection, &task_target, session.as_ref(), control_rx, progress_tx, rate_limiter(), connections).await;
        progress_done.store(true, Ordering::SeqCst);
        finish_desktop_download(&app_for_task, &job_for_task, &task_target, result.map_err(|error| error_text(&error)), false).await;
        drop(transition_rx);
        drop(finishing);
    });
    Ok(target.to_string_lossy().to_string())
}

/// A live HLS recording. Mirrors start_hls_download, but
/// the engine records the live window as it arrives instead of
/// downloading a fixed VOD playlist — so there is no checkpoint and
/// no resume: a pause or cancel keeps the partial .ts file, because
/// the partial file IS the recording. The target is forced to .ts
/// (a live TS window cannot be muxed into .mp4 without a remuxer).
/// A restart re-records from the live edge; it never resumes.
#[tauri::command]
async fn start_hls_live_download(
    job_id: String,
    url: String,
    representation_id: Option<String>,
    audio_representation_id: Option<String>,
    filename: String,
    target_path: Option<String>,
    scheduled_at: Option<u64>,
    app: tauri::AppHandle,
) -> Result<String, String> {
    let Some(_starting) = note_starting(&job_id) else {
        return Err(CLOSING_START_ERROR.into());
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS playlist URLs are supported".into());
    }
    let raw = safe_filename(&filename, "video.ts");
    // Only a known media extension is
    // replaced, so "my.video" keeps its name ("my.video.ts").
    let name = with_extension(&raw, "ts");
    let selection = HlsSelection {
        media_url: representation_id.clone().filter(|value| !value.trim().is_empty()),
        audio_group: audio_representation_id.clone().filter(|value| !value.trim().is_empty()),
    };
    // Claim the control channel and record the job before reserving
    // the target, so a pause or cancel during the reservation stops
    // this start instead of being lost while the recording runs.
    let resume_target = target_path.as_ref().map(PathBuf::from);
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::Hls, resume_target.as_deref());
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = representation_id.clone();
    record.audio_representation_id = audio_representation_id.clone();
    // A live recording's durable row carries the
    // live flag, so cancel_download can tell it apart from a VOD job
    // and get_jobs can return it to the frontend.
    record.live = true;
    let control_rx = claim_start(&app, &job_id, record, resume_target.clone(), true).await?;
    let session = job_session(&job_id);
    let target = match target_path {
        // A resume target comes from the frontend, refuse it
        // when it points outside the download directory.
        Some(path) => match validated_resume_target(&path) {
            Ok(target) => target,
            Err(error) => {
                return Err(fail_start(&app, &job_id, resume_target.as_deref(), true, false, error).await);
            }
        },
        None => match reserve_download_path(&default_download_dir().join(&name)).await {
            Ok(target) => target,
            Err(error) => {
                return Err(fail_start(&app, &job_id, None, true, false, error.to_string()).await);
            }
        },
    };
    correct_start_record(&job_id, &target, None);
    if let Some(error) = abort_start_if_stopped(&app, &job_id, &target, true, false, &control_rx).await {
        return Err(error);
    }
    // Same finish-window holds as the other start commands: the
    // cloned receiver and the finishing entry move into the task
    // and drop only after the outcome is reported.
    let transition_rx = control_rx.clone();
    let finishing = note_finishing(&job_id);
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // Stop the progress task the moment the transfer is done, so
    // buffered progress events cannot land after the terminal event.
    let progress_done = Arc::new(AtomicBool::new(false));
    let progress_done_for_task = progress_done.clone();
    tauri::async_runtime::spawn(async move {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<DownloadProgress>();
        let progress_app = app_for_task.clone();
        let progress_id = job_for_task.clone();
        tauri::async_runtime::spawn(async move {
            while let Some(progress) = progress_rx.recv().await {
                if progress_done_for_task.load(Ordering::SeqCst) {
                    break;
                }
                let (downloaded, total, percent) = (progress.downloaded, progress.total, progress.percent);
                let (segments_done, segments_total) = (progress.segments_done, progress.segments_total);
                with_job_store(|store| {
                    let _ = note_job_store("note_progress", store.note_progress(&progress_id, downloaded, total, percent, segments_done, segments_total));
                });
                emit_job_event(&progress_app, "download-progress", json!({ "jobId": progress_id, "progress": progress }));
            }
        });
        let result = download_hls_live(&url, &selection, &task_target, session.as_ref(), control_rx, progress_tx, rate_limiter()).await;
        progress_done.store(true, Ordering::SeqCst);
        // The shared finish helper keeps a live recording's
        // partial file on every arm: the recording is the file.
        finish_desktop_download(&app_for_task, &job_for_task, &task_target, result.map_err(|error| error_text(&error)), true).await;
        drop(transition_rx);
        drop(finishing);
    });
    Ok(target.to_string_lossy().to_string())
}

/// A one-shot subtitle download. A direct subtitle file
/// (vtt/ttml/srt) is just a direct download and goes through
/// start_download; this command is only for an HLS subtitle playlist
/// (.m3u8), which the engine assembles into one .vtt file. No job
/// loop, no progress — the caller gets the saved path (or the
/// labelled error) directly.
#[tauri::command]
async fn download_subtitles(playlist_url: String, filename: String) -> Result<String, String> {
    if !(playlist_url.starts_with("http://") || playlist_url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS subtitle URLs are supported".into());
    }
    let raw = safe_filename(&filename, "subtitles.vtt");
    // Only a known extension is replaced,
    // so "my.video" keeps its name ("my.video.vtt").
    let name = with_extension(&raw, "vtt");
    let target = reserve_download_path(&default_download_dir().join(&name)).await.map_err(|error| error.to_string())?;
    let saved = download_hls_subtitles(&playlist_url, &target, None, rate_limiter()).await.map_err(|error| error_text(&error))?;
    Ok(saved.to_string_lossy().to_string())
}

#[tauri::command]
async fn save_extension_file(
    browser: String,
    destination: String,
    app: tauri::AppHandle,
) -> Result<String, String> {
    // Copies a bundled extension package to a user-picked location. The
    // frontend shows the save dialog (dialog plugin); this command only
    // reads the packaged resource and writes the bytes, following the
    // resource_dir pattern the other bundled resources use.
    let browser = browser.trim().to_ascii_lowercase();
    let resource = match browser.as_str() {
        "firefox" => "extensions/ThunderLoad-Firefox.xpi",
        "chromium" | "chrome" | "edge" | "brave" | "opera" | "vivaldi" => {
            "extensions/ThunderLoad-Chromium.zip"
        }
        _ => return Err("Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".into()),
    };
    let source = app.path().resource_dir().map_err(|error| error.to_string())?.join(resource);
    if !source.is_file() {
        return Err(format!("Extension package was not found in this install: {}", source.display()));
    }
    let destination = PathBuf::from(destination);
    if destination.file_name().is_none() {
        return Err("Choose a file name for the extension package.".into());
    }
    // The destination comes from the frontend's save dialog. It must
    // be a plain file path with no `..` escape; the earlier
    // download-directory restriction is gone, so the package can be
    // saved anywhere — the dialog is only given a file name
    // (App.tsx passes defaultPath: fileName), so the OS picks the
    // initial folder and only `..` segments are refused here.
    if destination.as_os_str().is_empty()
        || destination.file_name().is_none()
        || destination.components().any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err("Choose a valid destination path for the extension package.".into());
    }
    let bytes = tokio::fs::read(&source).await.map_err(|error| error.to_string())?;
    if let Some(parent) = destination.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await.map_err(|error| error.to_string())?;
        }
    }
    tokio::fs::write(&destination, bytes).await.map_err(|error| error.to_string())?;
    Ok(destination.to_string_lossy().to_string())
}

#[tauri::command]
async fn start_dash_download(
    job_id: String,
    url: String,
    representation_id: String,
    audio_representation_id: Option<String>,
    filename: String,
    target_path: Option<String>,
    connections: usize,
    scheduled_at: Option<u64>,
    app: tauri::AppHandle,
) -> Result<String, String> {
    let Some(_starting) = note_starting(&job_id) else {
        return Err(CLOSING_START_ERROR.into());
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS DASH manifests are supported".into());
    }
    if representation_id.trim().is_empty() {
        return Err("A DASH representation must be selected before downloading".into());
    }
    let name = safe_filename(&filename, "video.mp4");
    // Stored browser handoff for a desktop resume (None for a fresh
    // desktop job). Loaded up front because the fresh-job extension
    // probe below needs it before start_job runs.
    //
    // The control channel is claimed and the job recorded BEFORE
    // the probe below. A pause or cancel during the probe then
    // finds a live control, and the start aborts after the probe
    // instead of writing to disk. The record carries the resume
    // target when there is one and is corrected below once a fresh
    // target is reserved.
    let resume_target = target_path.as_ref().map(PathBuf::from);
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::Dash, resume_target.as_deref());
    record.connections = Some(connections);
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = Some(representation_id.clone());
    record.audio_representation_id = audio_representation_id.clone();
    let control_rx = claim_start(&app, &job_id, record, resume_target.clone(), false).await?;
    let session = job_session(&job_id);
    // Resume reuses the paused job's target so the on-disk DASH checkpoint
    // is found; a fresh job resolves the manifest first so the reserved
    // target gets the right extension (webm for a video-only WebM track),
    // then reserves it. The target path is returned (like start_download)
    // so the frontend learns it at start and can offer Pause/Cancel while
    // the job is running.
    let target = match target_path {
        // A resume target comes from the frontend, refuse it
        // when it points outside the download directory.
        Some(path) => match validated_resume_target(&path) {
            Ok(target) => target,
            Err(error) => {
                return Err(fail_start(&app, &job_id, resume_target.as_deref(), false, false, error).await);
            }
        },
        None => {
            let extension = match dash_output_extension(&url, &representation_id, audio_representation_id.as_deref(), session.as_ref()).await {
                Ok(extension) => extension,
                Err(error) => {
                    return Err(fail_start(&app, &job_id, resume_target.as_deref(), false, false, error.to_string()).await);
                }
            };
            // Same with_extension rule as HLS (main.rs:1039): only a
            // known extension is replaced, so an unknown one is kept
            // and the probed extension appended (video.xyzunknown
            // reserves as video.xyzunknown.mp4, not video.mp4).
            let dash_name = with_extension(&name, &extension);
            match reserve_download_path(&default_download_dir().join(&dash_name)).await {
                Ok(path) => path,
                Err(error) => {
                    return Err(fail_start(&app, &job_id, None, false, false, error.to_string()).await);
                }
            }
        }
    };
    let target_name = target.file_name().and_then(|value| value.to_str()).unwrap_or(&name).to_string();
    correct_start_record(&job_id, &target, Some(&target_name));
    if let Some(error) = abort_start_if_stopped(&app, &job_id, &target, false, false, &control_rx).await {
        return Err(error);
    }
    // Keep a second receiver and the finishing entry alive in the
    // task until the outcome is reported: the engine receiver
    // drops when the transfer returns, and a cancel, claim, remove
    // or resume in that window must still see the job as owned,
    // never fall into cleanup for a job that just completed.
    let transition_rx = control_rx.clone();
    let finishing = note_finishing(&job_id);
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // Stop the progress task the moment the transfer is done, so
    // buffered progress events cannot land after the terminal event.
    let progress_done = Arc::new(AtomicBool::new(false));
    let progress_done_for_task = progress_done.clone();
    tauri::async_runtime::spawn(async move {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<DownloadProgress>();
        let progress_app = app_for_task.clone();
        let progress_id = job_for_task.clone();
        tauri::async_runtime::spawn(async move {
            while let Some(progress) = progress_rx.recv().await {
                if progress_done_for_task.load(Ordering::SeqCst) {
                    break;
                }
                // Persist progress (throttled inside the store) so a
                // crash keeps the last reported position; the checkpoint
                // on disk stays authoritative for resume.
                let (downloaded, total, percent) = (progress.downloaded, progress.total, progress.percent);
                let (segments_done, segments_total) = (progress.segments_done, progress.segments_total);
                with_job_store(|store| {
                    let _ = note_job_store("note_progress", store.note_progress(&progress_id, downloaded, total, percent, segments_done, segments_total));
                });
                emit_job_event(&progress_app, "download-progress", json!({ "jobId": progress_id, "progress": progress }));
            }
        });
        let result = download_dash_resumable(
            &url, &representation_id, audio_representation_id.as_deref(), &task_target, session.as_ref(),
            control_rx, progress_tx, rate_limiter(), connections,
        ).await;
        progress_done.store(true, Ordering::SeqCst);
        finish_desktop_download(&app_for_task, &job_for_task, &task_target, result.map_err(|error| error_text(&error)), false).await;
        drop(transition_rx);
        drop(finishing);
    });
    Ok(target.to_string_lossy().to_string())
}

// --- yt-dlp routing for YouTube/social pages ---
// Neither tool is bundled with the installer: yt-dlp and Deno live in
// %LOCALAPPDATA%\ThunderLoad\tools and are fetched on first use, only
// after the user taps the direct download button — the tap is the
// consent, never a silent background fetch — SHA256-verified against
// the pinned sums in engine/src/ytdlp.rs. Licenses: yt-dlp is Unlicense
// (public domain), Deno is MIT. Neither binary is shipped, so there is
// no installer change and no license file to bundle; the facts are
// recorded here and where the tools are resolved.

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct YtDlpInspectView {
    title: Option<String>,
    variants: Vec<thunderload_engine::VideoVariant>,
    tools_missing: Option<String>,
}

/// Inspect a YouTube/social page with yt-dlp (desktop paste flow has no
/// browser session, so no cookies are handed over). A missing tool is
/// returned as data, not an error, so the UI can show the named
/// download button instead of a bare failure.
#[tauri::command]
async fn inspect_ytdlp_url(url: String) -> Result<YtDlpInspectView, String> {
    match inspect_page(&url, None).await {
        Ok(inspected) => Ok(YtDlpInspectView {
            title: inspected.title,
            variants: inspected.variants,
            tools_missing: None,
        }),
        Err(error) => {
            if let Some(missing) = error.downcast_ref::<ToolsMissing>() {
                // ToolsMissing carries a Vec<YtDlpTool> (there is no
                // single `.tool` field). Inspect needs yt-dlp first;
                // Deno is optional (YouTube falls back without it), so
                // the first missing tool is the one the UI offers to
                // download. The empty case cannot happen (the error is
                // only built with at least one tool) but defaults
                // defensively to yt-dlp.
                Ok(YtDlpInspectView {
                    title: None,
                    variants: Vec::new(),
                    tools_missing: Some(
                        missing
                            .tools
                            .first()
                            .map(|tool| tool.display_name())
                            .unwrap_or("yt-dlp")
                            .to_string(),
                    ),
                })
            } else {
                Err(error.to_string())
            }
        }
    }
}

/// Start a yt-dlp download. Mirrors start_hls_download: same control
/// channel, same durable record, same progress channel and finish path.
/// The format selector is stored as the record's representation_id so a
/// resume re-runs the identical yt-dlp command (yt-dlp resumes from its
/// .part files natively). The produced file may carry a different
/// extension than the reserved target (audio-only -> .m4a), so the
/// finish path is told the produced path when there is one.
#[tauri::command]
async fn start_ytdlp_download(
    job_id: String,
    url: String,
    format_selector: String,
    filename: String,
    target_path: Option<String>,
    scheduled_at: Option<u64>,
    app: tauri::AppHandle,
) -> Result<String, String> {
    let Some(_starting) = note_starting(&job_id) else {
        return Err(CLOSING_START_ERROR.into());
    };
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS page URLs are supported".into());
    }
    if format_selector.trim().is_empty() {
        return Err("Pick a format first".into());
    }
    let name = safe_filename(&filename, "video.mp4");
    // Claim the control channel and record the job before reserving
    // the target, so a pause or cancel during the reservation stops
    // this start instead of being lost while yt-dlp runs. Resume
    // reuses the paused job's target so yt-dlp finds its .part
    // files; a fresh job reserves a new target, as before.
    let resume_target = target_path.as_ref().map(PathBuf::from);
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::YtDlp, resume_target.as_deref());
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = Some(format_selector.clone());
    let control_rx = claim_start(&app, &job_id, record, resume_target.clone(), false).await?;
    let session = job_session(&job_id);
    let target = match target_path {
        // A resume target comes from the frontend, refuse it
        // when it points outside the download directory.
        Some(path) => match validated_resume_target(&path) {
            Ok(target) => target,
            Err(error) => {
                return Err(fail_start(&app, &job_id, resume_target.as_deref(), false, true, error).await);
            }
        },
        None => match reserve_download_path(&default_download_dir().join(&name)).await {
            Ok(target) => target,
            Err(error) => {
                return Err(fail_start(&app, &job_id, None, false, true, error.to_string()).await);
            }
        },
    };
    correct_start_record(&job_id, &target, None);
    if let Some(error) = abort_start_if_stopped(&app, &job_id, &target, false, true, &control_rx).await {
        return Err(error);
    }
    // Same finish-window holds as the other start commands: the
    // cloned receiver and the finishing entry move into the task
    // and drop only after the outcome is reported.
    let transition_rx = control_rx.clone();
    let finishing = note_finishing(&job_id);
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // Stop the progress task the moment the transfer is done, so
    // buffered progress events cannot land after the terminal event.
    let progress_done = Arc::new(AtomicBool::new(false));
    let progress_done_for_task = progress_done.clone();
    tauri::async_runtime::spawn(async move {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<DownloadProgress>();
        let progress_app = app_for_task.clone();
        let progress_id = job_for_task.clone();
        tauri::async_runtime::spawn(async move {
            while let Some(progress) = progress_rx.recv().await {
                if progress_done_for_task.load(Ordering::SeqCst) {
                    break;
                }
                let (downloaded, total, percent) = (progress.downloaded, progress.total, progress.percent);
                let (segments_done, segments_total) = (progress.segments_done, progress.segments_total);
                with_job_store(|store| {
                    let _ = note_job_store("note_progress", store.note_progress(&progress_id, downloaded, total, percent, segments_done, segments_total));
                });
                emit_job_event(&progress_app, "download-progress", json!({ "jobId": progress_id, "progress": progress }));
            }
        });
        let result = download_page(&url, &format_selector, &task_target, session.as_ref(), control_rx, progress_tx).await;
        progress_done.store(true, Ordering::SeqCst);
        match result {
            Ok((outcome, produced)) => {
                // On completion report the produced path; on pause/cancel
                // there is none and the reserved target (whose stem names
                // the .part files) is the right path.
                let report_target = produced.unwrap_or_else(|| task_target.clone());
                finish_desktop_download(&app_for_task, &job_for_task, &report_target, Ok(outcome), false).await;
            }
            Err(error) => {
                finish_desktop_download(&app_for_task, &job_for_task, &task_target, Err(error.to_string()), false).await;
            }
        }
        drop(transition_rx);
        drop(finishing);
    });
    Ok(target.to_string_lossy().to_string())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct YtDlpToolsStatusView {
    ytdlp: ToolStatus,
    deno: ToolStatus,
    tools_dir: String,
}

#[tauri::command]
async fn get_ytdlp_tools_status() -> Result<YtDlpToolsStatusView, String> {
    Ok(YtDlpToolsStatusView {
        ytdlp: tool_status(YtDlpTool::YtDlp).await,
        deno: tool_status(YtDlpTool::Deno).await,
        tools_dir: tools_dir().to_string_lossy().to_string(),
    })
}

/// Download one tool (yt-dlp or Deno) on demand. Called ONLY from the
/// Settings download button — the tap is the consent. Progress is
/// emitted as "ytdlp-tool-progress" events carrying the tool's display
/// name so the UI can say "yt-dlp download ho raha hai — 45%".
/// Routed through ensure_tool_report: a second tap when the tool is
/// already present no-ops instead of re-downloading 23 MB / 41 MB,
/// and the returned message says which happened, so the UI never
/// claims a download that did not occur.
#[tauri::command]
async fn ensure_ytdlp_tool(tool: String, app: tauri::AppHandle) -> Result<String, String> {
    let tool = match tool.as_str() {
        "ytdlp" => YtDlpTool::YtDlp,
        "deno" => YtDlpTool::Deno,
        _ => return Err("Unknown tool".into()),
    };
    let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<ToolDownloadProgress>();
    let progress_app = app.clone();
    let tool_name = tool.display_name().to_string();
    tauri::async_runtime::spawn(async move {
        while let Some(progress) = progress_rx.recv().await {
            let _ = progress_app.emit("ytdlp-tool-progress", json!({
                "tool": tool_name,
                "downloaded": progress.downloaded,
                "total": progress.total,
                "percent": progress.percent,
                "speedBps": progress.speed_bps,
                "etaSecs": progress.eta_secs,
            }));
        }
    });
    let result = ensure_tool_report(tool, Some(progress_tx))
        .await
        .map_err(|error| error.to_string())?;
    Ok(result.message(tool))
}

/// Update Deno to the latest stable release. The engine verifies
/// the download against the checksum published with that release
/// and keeps the installed copy until the new one checks out; the
/// returned message says updated, already up to date, or why not.
#[tauri::command]
async fn update_deno(app: tauri::AppHandle) -> Result<String, String> {
    let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<ToolDownloadProgress>();
    let progress_app = app.clone();
    tauri::async_runtime::spawn(async move {
        while let Some(progress) = progress_rx.recv().await {
            let _ = progress_app.emit("ytdlp-tool-progress", json!({
                "tool": "Deno",
                "downloaded": progress.downloaded,
                "total": progress.total,
                "percent": progress.percent,
                "speedBps": progress.speed_bps,
                "etaSecs": progress.eta_secs,
            }));
        }
    });
    engine_update_deno(Some(progress_tx))
        .await
        .map_err(|error| error.to_string())
}

#[tauri::command]
async fn check_ytdlp_update() -> Result<String, String> {
    engine_check_ytdlp_update().await.map_err(|error| error.to_string())
}

/// Open the official release page for one tool in the default browser.
/// Only the exact pinned yt-dlp dropped in the tools folder is picked
/// up from there; anything else must come through the verified
/// download above, so an unverified binary never runs.
#[tauri::command]
async fn open_ytdlp_release_page(tool: String) -> Result<(), String> {
    let url = match tool.as_str() {
        "ytdlp" => "https://github.com/yt-dlp/yt-dlp/releases/tag/2026.10.26",
        "deno" => "https://github.com/denoland/deno/releases/tag/v2.9.8",
        _ => return Err("Unknown tool".into()),
    };
    #[cfg(target_os = "windows")]
    let result = hidden_command("cmd").args(["/C", "start", "", url]).spawn();
    #[cfg(target_os = "macos")]
    let result = Command::new("open").arg(url).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let result = Command::new("xdg-open").arg(url).spawn();
    result.map(|_| ()).map_err(|error| error.to_string())
}

#[tauri::command]
async fn open_tools_folder() -> Result<(), String> {
    let folder = tools_dir();
    std::fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
    #[cfg(target_os = "windows")]
    let result = hidden_command("explorer").arg(&folder).spawn();
    #[cfg(target_os = "macos")]
    let result = Command::new("open").arg(&folder).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let result = Command::new("xdg-open").arg(&folder).spawn();
    result.map(|_| ()).map_err(|error| error.to_string())
}

#[tauri::command]
async fn get_ffmpeg_path(app: tauri::AppHandle) -> Result<Option<String>, String> {
    let path = app.path().app_config_dir().map_err(|error| error.to_string())?.join("ffmpeg.path");
    match tokio::fs::read_to_string(path).await {
        Ok(value) => {
            let value = value.trim().to_string();
            Ok((!value.is_empty()).then_some(value))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

#[tauri::command]
async fn set_ffmpeg_path(path: String, app: tauri::AppHandle) -> Result<String, String> {
    let value = path.trim().trim_matches('"').trim().to_string();
    let config_file = app.path().app_config_dir()
        .map_err(|error| error.to_string())?.join("ffmpeg.path");
    if value.is_empty() {
        match tokio::fs::remove_file(&config_file).await {
            Ok(()) => {},
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
            Err(error) => return Err(error.to_string()),
        }
        thunderload_engine::set_ffmpeg_override(None);
        return Ok("Custom FFmpeg path cleared. ThunderLoad will look for ffmpeg on PATH.".into());
    }
    let result = hidden_tokio_command(&value).arg("-version").output().await
        .map_err(|error| format!("Could not start FFmpeg at '{value}': {error}"))?;
    if !result.status.success() {
        return Err(format!("FFmpeg returned a non-zero exit code when checking '{value}'."));
    }
    // Exit code 0 alone proves nothing, any binary can exit 0.
    // The output must actually identify itself as FFmpeg before the
    // path is saved and the binary is executed for real work.
    let stdout = String::from_utf8_lossy(&result.stdout).into_owned();
    if !stdout.to_lowercase().contains("ffmpeg version") {
        return Err(format!("'{value}' ran but did not identify itself as FFmpeg."));
    }
    let version = stdout.lines().next().unwrap_or("FFmpeg verified").to_string();
    let parent = config_file.parent().ok_or_else(|| "Application config directory is unavailable".to_string())?;
    tokio::fs::create_dir_all(parent).await.map_err(|error| error.to_string())?;
    tokio::fs::write(&config_file, &value).await.map_err(|error| error.to_string())?;
    thunderload_engine::set_ffmpeg_override(Some(PathBuf::from(&value)));
    Ok(format!("{version} · saved in ThunderLoad settings"))
}

/// One durable job as the frontend reads it: the stored row plus
/// whether a task in this session owns it right now. The link
/// server starts before the webview, so a browser job can already
/// be downloading when the frontend first asks; without the flag
/// that row reads like one left Downloading by a closed app and
/// the startup recovery mapping would queue it for a second start
/// beside the running transfer. A Downloading row with no owner
/// is the closed-app case and still recovers as before.
#[derive(Serialize)]
struct JobRecordView {
    #[serde(flatten)]
    record: JobRecord,
    active: bool,
}

/// All durable jobs (desktop-started and browser-started), newest
/// first. The frontend seeds its queue from this on startup and
/// reconciles against it afterwards, so a browser job whose
/// started event fired before the frontend was listening still
/// gets its row, counts against the parallel limit, and, when it
/// queued for a slot, reaches the dispatcher in this session.
#[tauri::command]
async fn get_jobs() -> Vec<JobRecordView> {
    // The session (browser cookies) is stripped here: it lives only in
    // jobs.json on the user's machine and in Rust memory, never in the
    // JS runtime. The registry lock is held across the store read,
    // the same order every start and finish takes, so a row and its
    // active flag describe the same moment: a task cannot finish
    // and flip its row between the two reads.
    let controls = lock_job_controls();
    let active = controls.active_job_ids();
    match JOB_STORE.get().and_then(lock_job_store) {
        Some(store) => store.all().iter().map(|row| {
            let mut row = row.clone();
            row.session = None;
            let active = active.contains(&row.id);
            JobRecordView { record: row, active }
        }).collect(),
        None => Vec::new(),
    }
}

/// The current job-store failure, if any: the read path for the
/// in-memory record the note helpers keep. The frontend polls this
/// on startup, on its schedule tick and after download state
/// changes, and warns while it is set that history is not being
/// saved. A startup failure a proven save already fixed comes
/// back once, marked recovered, on the first poll and clears
/// behind it. `None` means the last save that was attempted
/// reached disk (or none has failed yet).
#[tauri::command]
async fn get_job_store_error() -> Option<JobStoreError> {
    take_job_store_error_for_poll()
}

/// Read-only durability check: whether the store holds a row for this
/// id. The start commands discard the `start_job` result, so after a
/// start settles the frontend asks here instead — a row the store
/// holds is durable, so the unsaved mark for it must go, while a
/// missing row (or an unavailable store) leaves the mark in place.
/// The check runs after the start invoke settles, and `start_job`
/// runs synchronously inside that command before it returns, so the
/// answer observes the start's own write.
#[tauri::command]
async fn job_is_saved(job_id: String) -> Result<bool, String> {
    let mut store_available = false;
    let mut saved = false;
    with_job_store(|store| {
        store_available = true;
        saved = store.get(&job_id).is_some();
    });
    if !store_available {
        return Err("The job history is not available, so the job could not be confirmed saved.".into());
    }
    Ok(saved)
}

/// One frontend queue item as sent by `sync_jobs` — the shape the
/// frontend already keeps in local storage. Only rows the store does
/// not know yet are inserted (migration for older history and for
/// queued jobs that never started); existing rows are never overwritten.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SyncJob {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    url: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    downloaded: u64,
    #[serde(default)]
    total: Option<u64>,
    #[serde(default)]
    percent: Option<f64>,
    #[serde(default)]
    target_path: Option<String>,
    #[serde(default)]
    created_at: u64,
    #[serde(default)]
    scheduled_at: Option<u64>,
    /// Due-now marker for a queued resume the store does not know
    /// yet, carried so the inserted row is dispatchable and counts
    /// against the parallel limit like any other queued resume.
    #[serde(default)]
    queued_due_at: Option<u64>,
    #[serde(default)]
    representation_id: Option<String>,
    #[serde(default)]
    audio_representation_id: Option<String>,
    #[serde(default)]
    detail: String,
    #[serde(default)]
    error: Option<String>,
    /// A live HLS recording : carried so a live row
    /// re-seeded from the frontend keeps its live routing instead of
    /// falling through to the VOD start path, which rejects live
    /// playlists. Absent for rows sent by older frontends.
    #[serde(default)]
    live: bool,
    /// Connections the job started with, when the frontend recorded
    /// one. Carried so a row synced before its first backend start
    /// keeps the count instead of coming back unset.
    #[serde(default)]
    connections: Option<usize>,
    /// Recurring schedule, carried like `live` so a
    /// re-seeded row keeps its series. Unknown words are ignored
    /// (one-shot); a weekday outside 0-6 is dropped by the mapper
    /// below, and the engine falls back to the anchor's weekday.
    #[serde(default)]
    recurrence: Option<String>,
    #[serde(default)]
    recurrence_weekday: Option<u8>,
    #[serde(default)]
    recurrence_end_ms: Option<u64>,
    #[serde(default)]
    recurrence_max_retries: Option<u32>,
}

fn sync_job_to_record(job: SyncJob) -> JobRecord {
    let kind = match job.kind.as_str() {
        "hls" => JobKind::Hls,
        "dash" => JobKind::Dash,
        "ytdlp" => JobKind::YtDlp,
        _ => JobKind::Direct,
    };
    // Transient UI states never persist: a job that was mid-flight when
    // the app closed goes back to the queue (if it has a target to
    // resume from) or to Interrupted, mirroring the frontend's own
    // startup recovery.
    let state = match job.status.as_str() {
        "Downloading" | "Pausing" => {
            if job.target_path.is_some() { JobState::Queued } else { JobState::Interrupted }
        }
        "Cancelling" => JobState::Cancelled,
        "Paused" => JobState::Paused,
        "Completed" => JobState::Completed,
        "Failed" => JobState::Failed,
        "Interrupted" => JobState::Interrupted,
        "Cancelled" => JobState::Cancelled,
        _ => JobState::Queued,
    };
    let now = thunderload_engine::now_ms();
    // Recurring schedule: only a known word becomes a series,
    // and the end / cap ride along only with one.
    let recurrence = match job.recurrence.as_deref() {
        Some("daily") => Some(Recurrence::Daily),
        Some("weekly") => Some(Recurrence::Weekly),
        _ => None,
    };
    let recurrence_weekday = if recurrence == Some(Recurrence::Weekly) {
        job.recurrence_weekday.filter(|day| *day <= 6)
    } else {
        None
    };
    let recurrence_end_ms = if recurrence.is_some() {
        job.recurrence_end_ms
    } else {
        None
    };
    let recurrence_max_retries = if recurrence.is_some() {
        job.recurrence_max_retries
    } else {
        None
    };
    JobRecord {
        id: job.id,
        name: job.name,
        url: job.url,
        kind,
        origin: JobOrigin::Desktop,
        state,
        downloaded: job.downloaded,
        total: job.total,
        percent: job.percent,
        segments_done: None,
        segments_total: None,
        checkpoint_path: job
            .target_path
            .as_ref()
            .map(|target| partial_download_metadata_path(Path::new(target)).to_string_lossy().to_string()),
        target_path: job.target_path,
        representation_id: job.representation_id,
        audio_representation_id: job.audio_representation_id,
        scheduled_at_ms: job.scheduled_at,
        queued_due_at_ms: if state == JobState::Queued { job.queued_due_at } else { None },
        recurrence,
        recurrence_weekday,
        recurrence_end_ms,
        recurrence_max_retries,
        recurrence_retries: 0,
        session: None,
        detail: job.detail,
        error: job.error,
        live: job.live,
        connections: job.connections,
        created_at_ms: if job.created_at == 0 { now } else { job.created_at },
        updated_at_ms: now,
    }
}

/// What one `sync_jobs` call managed to save: how many rows were
/// added, and the ids the store refused. The ids matter — the
/// frontend marks exactly those rows unsaved instead of guessing
/// from a count, and a row the store already knows never lands in
/// `failed`.
#[derive(serde::Serialize)]
struct SyncJobsResult {
    added: usize,
    failed: Vec<String>,
}

#[tauri::command]
async fn sync_jobs(jobs: Vec<SyncJob>) -> Result<SyncJobsResult, String> {
    let mut added = 0;
    let mut failed = Vec::new();
    let mut store_available = false;
    // The registry lock is held across the inserts so a remove
    // cannot land between the removed check and the insert and
    // have its row resurrected by this sync. A removed id is
    // skipped silently: the frontend already dropped the row, and
    // reporting it failed would mark a gone job unsaved.
    let controls = lock_job_controls();
    with_job_store(|store| {
        store_available = true;
        for job in jobs {
            if controls.is_removed(&job.id) || store.get(&job.id).is_some() {
                continue;
            }
            let id = job.id.clone();
            let record = sync_job_to_record(job);
            // A failed write must reach the caller: the old Ok(added)
            // counted only successes, so a refused upsert looked like a
            // row the store already knew and the job lived only in
            // memory. The write itself still never breaks a download.
            if note_job_store("upsert", store.upsert(record)).is_ok() {
                added += 1;
            } else {
                failed.push(id);
            }
        }
    });
    drop(controls);
    if !store_available {
        return Err(
            "The job history is not available, so nothing was saved for the next startup.".into(),
        );
    }
    Ok(SyncJobsResult { added, failed })
}

/// Deletes one durable row (used when the user removes a job from the
/// queue). The row removal also deletes the row's stored resume
/// files. The frontend's remove path calls `cancel_download` first,
/// but if that call failed or was skipped the checkpoint and partial
/// would survive the row removal and the next startup's orphan import
/// would resurrect the job as brand-new. The delete is guarded the
/// same way a cancel's is: never a live recording's partial, never a
/// finished file (clearing finished jobs must keep the download),
/// never a path outside the download directory, and never while a
/// start or live task still owns the job.
#[tauri::command]
async fn remove_job(job_id: String) -> Result<(), String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    // A starting or running job keeps its row and checkpoint: the
    // start or task owns them until it reports an outcome, and
    // deleting either here would leave an orphan transfer writing
    // to a target no row points at. Cancel first, remove after.
    // The check and the tombstone are one registry critical
    // section, so a start cannot claim between them: a start that
    // claims while the files below are deleted, or after the row
    // is gone, sees the tombstone and aborts instead of spawning
    // an orphan or resurrecting the row.
    if lock_job_controls().begin_remove(&job_id).is_err() {
        return Err("This download is still running. Cancel it and wait for it to stop before removing it.".into());
    }
    let completed = job_completed(&job_id) || job_store_completed(&job_id);
    if cancel_may_delete_target(job_is_live(&job_id), completed) {
        if let Some(target) = job_target_path(&job_id) {
            if is_within_download_dir(&target) {
                delete_desktop_resume_files(&target).await;
            }
        }
    }
    let mut store_available = false;
    let mut remove_failed = false;
    with_job_store(|store| {
        store_available = true;
        // A failed delete must reach the caller: the old Ok(()) hid
        // it, so the UI dropped a row the backend still holds and the
        // job came back on the next startup. A missing row is not a
        // failure: remove() reports Ok(false) for an unknown id, and
        // there is nothing to resurrect then.
        if note_job_store("remove", store.remove(&job_id)).is_err() {
            remove_failed = true;
        }
    });
    if !store_available || remove_failed {
        // The row stays, so the job may start again: roll the
        // tombstone back instead of stranding it.
        lock_job_controls().cancel_remove(&job_id);
        return Err(if store_available {
            "The job could not be removed from the job history.".into()
        } else {
            "The job history is not available, so the job could not be removed.".into()
        });
    }
    // The pending cancel has done its work; the tombstone stays
    // for the session, because the row it replaces is gone and a
    // dispatcher start already being prepared must still abort.
    clear_pending_cancel(&job_id);
    Ok(())
}

/// Marks a queued job Cancelled in the store. Only queued rows change.
/// The row check, the pending cancel and the flip happen under the
/// registry lock, the same lock a start claims and records under,
/// so the two cannot interleave: either the start claimed first
/// and the row reads Downloading, which is refused here and must go
/// through `cancel_download`, or this cancel lands first and the
/// start aborts on the pending cancel or the Cancelled row instead
/// of overwriting the flip with its record. A missing row is still
/// Ok: the frontend already flipped locally and there is nothing
/// to refuse.
#[tauri::command]
async fn cancel_queued_job(job_id: String) -> Result<(), String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let mut controls = lock_job_controls();
    match job_store_state(&job_id) {
        Some(JobState::Queued) => {
            controls.cancel_queued(&job_id);
            let mut flipped = None;
            with_job_store(|store| {
                flipped = Some(note_job_store(
                    "update_state",
                    store.update_state(&job_id, JobState::Cancelled, Some("Cancelled"), None),
                ));
            });
            match flipped {
                Some(Ok(_)) => {
                    // The Cancelled row is the durable evidence a
                    // later claim aborts on; the pending cancel
                    // does not need to outlive the flip.
                    controls.clear_pending_cancel(&job_id);
                    Ok(())
                }
                // The flip did not land, so the pending cancel
                // stays: a start claiming now still aborts, and
                // the caller hears the cancel failed instead of
                // flipping its row on a lie.
                _ => Err(
                    "The job history is not available, so the download could not be cancelled."
                        .into(),
                ),
            }
        }
        Some(_) => Err("This download has already started, cancel it from the queue instead.".into()),
        None => {
            // No durable row means no Cancelled flip for a start
            // already being prepared to abort on, so the pending
            // cancel is the only evidence it can see. Record it
            // unless the job already completed, where a pending
            // cancel would only block a later start of a finished
            // job. Removing the row clears it again.
            if job_completed(&job_id) {
                controls.clear_pending_pause(&job_id);
            } else {
                controls.cancel_queued(&job_id);
            }
            Ok(())
        }
    }
}

/// Queues a desktop resume in the durable store before the
/// frontend flips its row to Queued. The row carries the due-now
/// marker, so the parallel-slot gate counts it while it waits and
/// a restart still dispatches it, including a recurring series
/// whose armed next run is in the future. Returns false when the
/// store does not know the job yet: the frontend then syncs its
/// queued row in through `sync_jobs`, marker included. A live
/// recording, a running job and a finished job are refused, and a
/// failed write is an error, never a queued row only the frontend
/// can see. The checks, the flip and clearing a queued pause all
/// happen under the registry lock, so a pause or cancel cannot
/// land between them and be overwritten or lost.
#[tauri::command]
async fn queue_resume(job_id: String) -> Result<bool, String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let mut controls = lock_job_controls();
    if controls.starting_or_live(&job_id) {
        return Err("This download is already running.".into());
    }
    if controls.is_removed(&job_id) {
        return Err("This download is no longer in the queue.".into());
    }
    if controls.has_pending_cancel(&job_id) {
        return Err("This download is already cancelling.".into());
    }
    let mut store = JOB_STORE
        .get()
        .and_then(lock_job_store)
        .ok_or_else(|| "The job history is not available, so the resume could not be queued.".to_string())?;
    let Some(record) = store.get(&job_id) else {
        // The frontend syncs its queued row in and the dispatcher
        // starts that: a pause queued while the job waited must
        // not pause the resume the user just asked for.
        controls.clear_pending_pause(&job_id);
        return Ok(false);
    };
    if record.live {
        return Err("A live recording cannot be resumed".into());
    }
    if matches!(
        record.state,
        JobState::Downloading | JobState::Completed | JobState::Cancelled
    ) {
        return Err("This download cannot be resumed.".into());
    }
    let queued = note_job_store(
        "queue_resume",
        store.queue_resume(&job_id, "Resume queued from saved checkpoint"),
    )
    .map_err(|error| format!("The resume could not be saved to the job history: {error}"))?;
    // The explicit resume overrides a pause queued while the
    // job waited; it must not pause the start it asked for,
    // whether the flip landed here or the frontend syncs the
    // queued row in itself.
    controls.clear_pending_pause(&job_id);
    Ok(queued)
}

/// Records that a due-now queued job could not start, so its
/// marker clears instead of dispatching it again on the next
/// startup. The frontend dispatcher calls this on the start
/// failure path for a queued resume; a scheduled occurrence
/// failure goes through `note_schedule_failure` instead, which
/// counts against the series retry cap.
#[tauri::command]
async fn note_queued_start_failure(job_id: String, error: String) -> Result<(), String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let Some(store) = JOB_STORE.get() else {
        return Ok(());
    };
    let Some(mut store) = lock_job_store(store) else {
        return Err(
            "the job history lock is poisoned, so history will not be saved for this run".into(),
        );
    };
    note_job_store("fail_queued_due", store.fail_queued_due(&job_id, &error))
        .map_err(|error| error.to_string())?;
    Ok(())
}

#[tauri::command]
async fn open_download_folder() -> Result<(), String> {
    let folder = default_download_dir();
    std::fs::create_dir_all(&folder).map_err(|error| error.to_string())?;
    #[cfg(target_os = "windows")]
    let result = hidden_command("explorer").arg(&folder).spawn();
    #[cfg(target_os = "macos")]
    let result = Command::new("open").arg(&folder).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let result = Command::new("xdg-open").arg(&folder).spawn();
    result.map(|_| ()).map_err(|error| error.to_string())
}

// ThunderLink desktop side: the LinkHost implementation the local
// server (engine link.rs) calls after pairing-token authentication.
// Downloads run through the same start commands the UI uses, so a
// browser-started job is a normal desktop job: same durable row,
// same progress events, same pause/cancel.

static LINK_HANDLE: OnceLock<LinkHandle> = OnceLock::new();
static LINK_ERROR: OnceLock<String> = OnceLock::new();
static PENDING_PAIRINGS: OnceLock<Mutex<HashMap<String, PendingPairing>>> =
    OnceLock::new();
static PAIRING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// One pairing prompt waiting for the user's answer. The labels
/// ride beside the answer channel so the frontend can pull the
/// prompts it missed: the link server starts before the webview,
/// Tauri events are not queued for absent listeners, and a prompt
/// emitted into that gap used to sit unseen until it timed out.
/// The sequence keeps prompts in arrival order when several wait
/// at once, so each is answered in turn instead of a later one
/// overwriting an earlier one.
struct PendingPairing {
    sender: oneshot::Sender<bool>,
    browser: String,
    extension_version: String,
    /// Extension id from the pairing Origin header, when one was
    /// sent. The browser label is self-asserted, so the prompt
    /// shows this beside it, or says the identity is unverified
    /// when it is None.
    origin_id: Option<String>,
    sequence: u64,
}

/// One waiting pairing prompt as the frontend reads it. The id is
/// the answer handle for link_pairing_decision, nothing more: it
/// carries no token and approves nothing by itself.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PairingPromptView {
    id: String,
    browser: String,
    extension_version: String,
    origin_id: Option<String>,
}

fn pending_pairings() -> &'static Mutex<HashMap<String, PendingPairing>> {
    PENDING_PAIRINGS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The waiting prompts in arrival order, labels included.
fn pairing_prompt_views(
    pending: &HashMap<String, PendingPairing>,
) -> Vec<PairingPromptView> {
    let mut prompts: Vec<(&String, &PendingPairing)> = pending.iter().collect();
    prompts.sort_by_key(|(_, prompt)| prompt.sequence);
    prompts
        .into_iter()
        .map(|(id, prompt)| PairingPromptView {
            id: id.clone(),
            browser: prompt.browser.clone(),
            extension_version: prompt.extension_version.clone(),
            origin_id: prompt.origin_id.clone(),
        })
        .collect()
}

/// Every pairing prompt still waiting for an answer. The frontend
/// pulls this once its listeners are registered and on its
/// schedule tick, so a prompt whose event fired before it was
/// listening is shown from here instead, well inside the pairing
/// timeout. An answered or expired prompt leaves the registry at
/// once, so it never comes back from a later pull.
#[tauri::command]
async fn get_pending_pairings() -> Vec<PairingPromptView> {
    match pending_pairings().lock() {
        Ok(pending) => pairing_prompt_views(&pending),
        Err(_) => Vec::new(),
    }
}

/// Emit one job event to the frontend and, when the link server is
/// running, to every paired extension subscribed to /v1/events. The
/// extension payload is the frontend payload plus a "type" field.
fn emit_job_event(app: &tauri::AppHandle, name: &str, payload: Value) {
    if let Some(handle) = LINK_HANDLE.get() {
        let mut event = payload.clone();
        if let Some(object) = event.as_object_mut() {
            object.insert("type".to_string(), json!(name));
        }
        handle.publish_event(event);
    }
    let _ = app.emit(name, payload);
}

/// Builds the browser session for one link request: the top-level
/// referer wins, the bundle is validated
/// against the target URL, and an invalid or empty bundle is
/// dropped so the download proceeds without it and fails visibly
/// instead of fetching with the wrong cookies. Never logged.
fn link_session(
    session: Option<Value>,
    url: &str,
    referer: Option<String>,
) -> Option<SessionHeaders> {
    let mut session: SessionHeaders = session
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default();
    if let Some(referer) = referer {
        if let Some(with) = SessionHeaders::with_referer(Some(referer.as_str())) {
            session.referer = with.referer;
        }
    }
    if session.validate(url).is_err() || session.is_empty() {
        return None;
    }
    Some(session)
}

/// The yt-dlp format selector for a link download. A given
/// formatSelector passes through untouched (the fallback chain depends on it), an
/// empty representation with an audio id collapses to the bare
/// audio id instead of building "+140".
fn link_format_selector(
    format_selector: Option<String>,
    representation_id: Option<String>,
    audio_representation_id: Option<String>,
) -> String {
    if let Some(selector) = format_selector {
        if !selector.trim().is_empty() {
            return selector;
        }
    }
    let representation = representation_id.unwrap_or_default();
    let representation = representation.trim();
    let audio = audio_representation_id.unwrap_or_default();
    let audio = audio.trim();
    match (representation.is_empty(), audio.is_empty()) {
        (false, false) => format!("{representation}+{audio}"),
        (false, true) => representation.to_string(),
        (true, false) => audio.to_string(),
        (true, true) => String::new(),
    }
}

/// Cleans up one pairing prompt however it ends: user decision,
/// server timeout (the future is dropped), or app shutdown. The
/// frontend closes its dialog on the dismissed event when it is
/// still showing that prompt.
struct PairingPromptGuard {
    id: String,
    app: tauri::AppHandle,
}

impl Drop for PairingPromptGuard {
    fn drop(&mut self) {
        if let Ok(mut pending) = pending_pairings().lock() {
            pending.remove(&self.id);
        }
        let _ = self.app.emit("link-pairing-dismissed", json!({ "id": self.id }));
    }
}

/// What a link-job-started echo should carry: the row's status,
/// its recorded error and its target. The start command returns
/// as soon as its task is spawned, and the task can pause, fail,
/// complete or be cancelled before this echo is emitted: echoing
/// Downloading then would resurrect a row the terminal event
/// already settled, or strand a fresh row on Downloading with
/// nothing behind it. A Failed echo without the error would wipe
/// the one the terminal event just set, and a resume echo with
/// the pre-start target would point the row at a stale path (or
/// none, when the job paused before reserving one) instead of
/// the target this start reserved or produced. The durable row
/// is the truth for all three. Callers read it and emit under
/// the registry lock, the same lock the finish path flips and
/// emits with, so the echo and the terminal event cannot
/// interleave out of order.
fn link_started_echo(job_id: &str) -> (&'static str, Option<String>, Option<String>) {
    let record = job_store_record(job_id);
    let status = match record.as_ref().map(|record| record.state) {
        Some(JobState::Paused) => "Paused",
        Some(JobState::Failed) => "Failed",
        Some(JobState::Completed) => "Completed",
        Some(JobState::Cancelled) => "Cancelled",
        _ => "Downloading",
    };
    let error = record.as_ref().and_then(|record| record.error.clone());
    let target_path = record.and_then(|record| record.target_path);
    (status, error, target_path)
}

struct DesktopLinkHost {
    app: tauri::AppHandle,
}

impl LinkHost for DesktopLinkHost {
    fn approve_pairing(&self, request: PairingRequest) -> LinkFuture<'_, bool> {
        let app = self.app.clone();
        Box::pin(async move {
            let id = Uuid::new_v4().to_string();
            let (sender, receiver) = oneshot::channel::<bool>();
            match pending_pairings().lock() {
                Ok(mut pending) => {
                    pending.insert(
                        id.clone(),
                        PendingPairing {
                            sender,
                            browser: request.browser.clone(),
                            extension_version: request.extension_version.clone(),
                            origin_id: request.origin_id.clone(),
                            sequence: PAIRING_SEQUENCE.fetch_add(1, Ordering::Relaxed),
                        },
                    );
                }
                Err(_) => return false,
            }
            let _guard = PairingPromptGuard { id: id.clone(), app: app.clone() };
            // The event is only the fast path. When it fires
            // before the frontend is listening it is gone, and the
            // prompt is recovered from get_pending_pairings
            // instead; the registry above is the durable copy for
            // as long as the prompt waits.
            let _ = app.emit(
                "link-pairing-request",
                json!({
                    "id": id,
                    "browser": request.browser,
                    "extensionVersion": request.extension_version,
                    "originId": request.origin_id,
                }),
            );
            // Bring the window forward: a pairing prompt nobody
            // sees would just time out in the extension.
            bring_main_window_forward(&app);
            receiver.await.unwrap_or(false)
        })
    }

    fn inspect(&self, request: InspectRequest) -> LinkFuture<'_, Result<Value, LinkError>> {
        Box::pin(async move {
            let InspectRequest { kind, url, referer, generic, session } = request;
            let session = link_session(session, &url, referer);
            if kind == "video" {
                let variants = inspect_video(&url, session.as_ref(), &rate_limiter())
                    .await
                    .map_err(|error| LinkError::from_engine_error(&error))?;
                Ok(json!({ "variants": variants }))
            } else {
                match inspect_page_with(&url, session.as_ref(), generic).await {
                    Ok(inspected) => Ok(json!({
                        "title": inspected.title,
                        "variants": inspected.variants,
                        "generic": inspected.generic,
                    })),
                    // A missing tool is an error carrying toolsMissing,
                    // the shape the extension consent UI reads.
                    Err(error) => Err(LinkError::from_engine_error(&error)),
                }
            }
        })
    }

    fn start_download(
        &self,
        request: DownloadRequest,
    ) -> LinkFuture<'_, Result<String, LinkError>> {
        let app = self.app.clone();
        Box::pin(async move {
            let kind = request.kind.clone();
            // A yt-dlp start verifies the tool before anything is
            // stored or spawned. The start command itself returns
            // as soon as its task is spawned, so a tool that
            // vanished after the inspect would otherwise fail
            // inside that task as a plain label with no consent
            // UI. Here the engine error is still available, so
            // detail and toolsMissing ride back on the start
            // reply the same way inspect errors carry them.
            if kind == "ytdlp" {
                verify_tool(YtDlpTool::YtDlp)
                    .await
                    .map_err(|error| LinkError::from_engine_error(&error))?;
            }
            // HLS: url is the picked variant's media playlist and
            // masterUrl the master. The start command takes the
            // master as url and the media playlist as the
            // representation id, so the picked audio rendition is
            // resolved from the master instead of dropped.
            let master_url = request
                .master_url
                .clone()
                .filter(|value| !value.trim().is_empty());
            let (url, representation_id) = match (&master_url, kind.as_str()) {
                (Some(master), "hls") if master != &request.url => {
                    (master.clone(), Some(request.url.clone()))
                }
                _ => (request.target_url().to_string(), request.representation_id.clone()),
            };
            let live = request.live && kind == "hls";
            let session = link_session(request.session.clone(), &request.url, request.referer.clone())
                .or_else(|| link_session(request.session.clone(), &url, request.referer.clone()));
            let job_id = Uuid::new_v4().to_string();
            let connections = request
                .connections
                .unwrap_or(DEFAULT_RESUMABLE_CONNECTIONS)
                .clamp(1, 16);
            let default_name = if kind == "direct" { "download.bin" } else { "video.mp4" };
            let filename = request
                .filename
                .clone()
                .filter(|name| !name.trim().is_empty())
                .unwrap_or_else(|| default_name.to_string());
            // Computed before the start so the frontend row can
            // carry it as its representationId: a UI resume re-runs
            // the identical selector chain. A yt-dlp row carries the
            // whole selector there and no audio id beside it, or the
            // dispatcher would append the audio id a second time.
            let selector = link_format_selector(
                request.format_selector.clone(),
                request.representation_id.clone(),
                request.audio_representation_id.clone(),
            );
            let job_kind = match kind.as_str() {
                "hls" => JobKind::Hls,
                "dash" => JobKind::Dash,
                "ytdlp" => JobKind::YtDlp,
                _ => JobKind::Direct,
            };
            let row_representation_id = if kind == "ytdlp" {
                Some(selector.clone())
            } else {
                representation_id.clone()
            };
            let row_audio_representation_id = if kind == "ytdlp" {
                None
            } else {
                request.audio_representation_id.clone()
            };
            // The simultaneous limit holds for browser starts too.
            // With no slot free the job is queued, never refused:
            // the durable row and the frontend row both say Queued,
            // the extension sees Waiting, and the frontend
            // dispatcher starts it when a slot frees, through the
            // same start commands a desktop job uses. The row
            // carries everything that start needs, session included.
            let Some(_slot) = claim_browser_slot(&job_id, false) else {
                let mut record = JobRecord::new_desktop(
                    &job_id,
                    &safe_filename(&filename, default_name),
                    &url,
                    job_kind,
                    None,
                );
                record.state = JobState::Queued;
                record.origin = JobOrigin::Browser;
                record.live = live;
                record.connections = Some(connections);
                record.representation_id = row_representation_id.clone();
                record.audio_representation_id = row_audio_representation_id.clone();
                record.session = session;
                // The claim also refuses once a close has been
                // decided; the row then waits for the next
                // launch, and the detail says so instead of
                // promising a slot in a closing app.
                record.detail = if lock_job_controls().is_closing() {
                    "Waiting for next launch".to_string()
                } else {
                    "Waiting for a free slot".to_string()
                };
                // A queued job the store refused is not queued at
                // all: no durable row means the gate cannot count
                // it and a restart loses it, so say so instead of
                // reporting Waiting.
                let mut saved = None;
                with_job_store(|store| {
                    saved = Some(note_job_store("upsert", store.upsert(record)));
                });
                match saved {
                    Some(Ok(_)) => {}
                    Some(Err(error)) => {
                        return Err(LinkError::new(format!(
                            "The download could not be queued: {error}"
                        )));
                    }
                    None => {
                        return Err(LinkError::new(
                            "The download could not be queued: the job history is not available",
                        ));
                    }
                }
                // A remove or cancel that landed while the row was
                // being stored owns the job now; a Queued echo
                // would resurrect it in the frontend. The row can
                // still read Queued while that cleanup deletes its
                // files, so the tombstone and pending cancel are
                // checked beside the state, all under the registry
                // lock those decisions flip under, and the reply
                // says the job is gone instead of reporting a
                // queueing that no longer exists. A row the
                // dispatcher already moved on is the opposite: the
                // job exists and its own events settle the row.
                let controls = lock_job_controls();
                if controls.is_removed_or_cancelling(&job_id) {
                    return Err(LinkError::new(
                        "The download was cancelled before it could be queued",
                    ));
                }
                match job_store_state(&job_id) {
                    Some(JobState::Queued) => {}
                    Some(JobState::Cancelled) | None => {
                        return Err(LinkError::new(
                            "The download was cancelled before it could be queued",
                        ));
                    }
                    Some(_) => return Ok(job_id),
                }
                let _ = app.emit(
                    "link-job-started",
                    json!({
                        "jobId": job_id,
                        "name": safe_filename(&filename, default_name),
                        "url": url,
                        "kind": kind,
                        "status": "Queued",
                        "targetPath": null,
                        "representationId": row_representation_id,
                        "audioRepresentationId": row_audio_representation_id,
                        "connections": connections,
                        "live": live,
                    }),
                );
                emit_job_event(&app, "download-queued", json!({ "jobId": job_id }));
                return Ok(job_id);
            };
            // Store the browser session on the row before starting:
            // start_job preserves an existing row's session and the
            // start commands load it back through job_session, the
            // same handoff a desktop resume of a browser job uses.
            let stored_session_row = session.is_some();
            if let Some(session) = session {
                let mut record = JobRecord::new_desktop(
                    &job_id,
                    &safe_filename(&filename, default_name),
                    &url,
                    job_kind,
                    None,
                );
                record.session = Some(session);
                with_job_store(|store| {
                    let _ = note_job_store("upsert", store.upsert(record));
                });
            }
            let started = match kind.as_str() {
                "hls" if live => {
                    start_hls_live_download(
                        job_id.clone(),
                        url.clone(),
                        representation_id.clone(),
                        request.audio_representation_id.clone(),
                        filename.clone(),
                        None,
                        None,
                        app.clone(),
                    )
                    .await
                }
                "hls" => {
                    start_hls_download(
                        job_id.clone(),
                        url.clone(),
                        representation_id.clone(),
                        request.audio_representation_id.clone(),
                        filename.clone(),
                        None,
                        connections,
                        None,
                        app.clone(),
                    )
                    .await
                }
                "dash" => {
                    start_dash_download(
                        job_id.clone(),
                        url.clone(),
                        request.representation_id.clone().unwrap_or_default(),
                        request.audio_representation_id.clone(),
                        filename.clone(),
                        None,
                        connections,
                        None,
                        app.clone(),
                    )
                    .await
                }
                "ytdlp" => {
                    start_ytdlp_download(
                        job_id.clone(),
                        url.clone(),
                        selector.clone(),
                        filename.clone(),
                        None,
                        None,
                        app.clone(),
                    )
                    .await
                }
                _ => {
                    start_download(
                        job_id.clone(),
                        url.clone(),
                        filename.clone(),
                        None,
                        connections,
                        None,
                        app.clone(),
                    )
                    .await
                }
            };
            let target_path = match started {
                Ok(target_path) => target_path,
                Err(error) => {
                    // The pre-stored session row must not linger as
                    // a stuck Downloading job holding cookies: mark
                    // it Failed, which also clears the session. An
                    // early validation failure inside the start
                    // command lands here with the row untouched, and
                    // this flip is the only thing that settles it.
                    // A start that aborted Paused or Cancelled
                    // already reported its outcome; never overwrite
                    // it, and never flip a row a spawned task still
                    // owns. The slot claim above holds this start's
                    // own starting entry until the reply returns, so
                    // the ownership check is live-or-finishing only:
                    // counting the starting entry made it always
                    // true and the flip never ran. The job id is
                    // fresh, so a live channel or finishing entry
                    // can only be a task this start spawned. The
                    // check and the flip hold the registry lock the
                    // finish path flips under, and the error itself
                    // rides back to the extension unchanged; no echo
                    // is emitted for a job that never started.
                    let controls = lock_job_controls();
                    if stored_session_row
                        && !controls.live_or_finishing(&job_id)
                        && !matches!(
                            job_store_state(&job_id),
                            Some(JobState::Paused)
                                | Some(JobState::Cancelled)
                                | Some(JobState::Completed)
                        )
                    {
                        with_job_store(|store| {
                            let _ = note_job_store(
                                "update_state",
                                store.update_state(
                                    &job_id,
                                    JobState::Failed,
                                    Some("Could not start"),
                                    Some(&error),
                                ),
                            );
                        });
                    }
                    return Err(LinkError::new(error));
                }
            };
            // Mark the durable row browser-started. The start
            // commands record every row as desktop-origin; the
            // origin only labels where the job came from, control
            // and resume behave the same either way. The registry
            // lock is held across the read, the write and the echo
            // below so a task finishing in between cannot have
            // its terminal flip overwritten by the cloned row, and
            // the echo status cannot be read before that flip and
            // emitted after it.
            let _controls = lock_job_controls();
            with_job_store(|store| {
                if let Some(mut record) = store.get(&job_id).cloned() {
                    record.origin = JobOrigin::Browser;
                    let _ = note_job_store("upsert", store.upsert(record));
                }
            });
            // The frontend owns the queue table; tell it a job it
            // did not start itself now exists so progress events
            // have a row to land on. The row carries the target and
            // representation ids so a later UI pause/resume/cancel
            // behaves exactly like a desktop-started job. The
            // status is the row's actual state: the task may
            // already have paused, failed, completed or been
            // cancelled, and a Failed echo carries the recorded
            // error instead of wiping it.
            let (status, error, row_target_path) = link_started_echo(&job_id);
            let _ = app.emit(
                "link-job-started",
                json!({
                    "jobId": job_id,
                    "name": safe_filename(&filename, default_name),
                    "url": url,
                    "kind": kind,
                    "status": status,
                    "error": error,
                    "targetPath": row_target_path.unwrap_or(target_path),
                    "representationId": row_representation_id,
                    "audioRepresentationId": row_audio_representation_id,
                    "connections": connections,
                    "live": live,
                }),
            );
            Ok(job_id)
        })
    }

    fn download_subtitles(
        &self,
        request: SubtitlesRequest,
    ) -> LinkFuture<'_, Result<String, LinkError>> {
        Box::pin(async move {
            let url = request.target_url().to_string();
            let session = link_session(request.session.clone(), &url, request.referer.clone());
            let filename = request
                .filename
                .clone()
                .filter(|name| !name.trim().is_empty())
                .unwrap_or_else(|| "subtitles.vtt".to_string());
            let name = with_extension(&safe_filename(&filename, "subtitles.vtt"), "vtt");
            let target = reserve_download_path(&default_download_dir().join(&name))
                .await
                .map_err(|error| LinkError::new(error.to_string()))?;
            let saved = download_hls_subtitles(&url, &target, session.as_ref(), rate_limiter())
                .await
                .map_err(|error| LinkError::new(error_text(&error)))?;
            Ok(saved.to_string_lossy().to_string())
        })
    }

    fn tools_status(&self) -> LinkFuture<'_, Result<Value, LinkError>> {
        Box::pin(async move {
            let ytdlp = tool_status(YtDlpTool::YtDlp).await;
            let deno = tool_status(YtDlpTool::Deno).await;
            Ok(json!({
                "ytdlp": ytdlp,
                "deno": deno,
                "toolsDir": tools_dir().to_string_lossy().to_string(),
            }))
        })
    }

    fn ensure_tool(&self, request: ToolRequest) -> LinkFuture<'_, Result<Value, LinkError>> {
        Box::pin(async move {
            let Some(tool) = YtDlpTool::from_id(&request.tool) else {
                return Err(LinkError::new("Unknown tool"));
            };
            let (progress_tx, mut progress_rx) =
                mpsc::unbounded_channel::<ToolDownloadProgress>();
            // Progress streams to paired extensions as it arrives,
            // in the event shape the panel and popup already render.
            tauri::async_runtime::spawn(async move {
                while let Some(progress) = progress_rx.recv().await {
                    if let Some(handle) = LINK_HANDLE.get() {
                        handle.publish_event(json!({
                            "type": "ytdlp-tool-progress",
                            "tool": progress.tool.id(),
                            "downloaded": progress.downloaded,
                            "total": progress.total,
                            "percent": progress.percent,
                            "speedBps": progress.speed_bps,
                            "etaSecs": progress.eta_secs,
                        }));
                    }
                }
            });
            let result = ensure_tool_report(tool, Some(progress_tx))
                .await
                .map_err(|error| LinkError::new(error.to_string()))?;
            Ok(json!({
                "tool": tool.id(),
                "path": result.path.to_string_lossy().to_string(),
                "downloaded": result.downloaded,
                "message": result.message(tool),
            }))
        })
    }

    fn check_tool_update(&self) -> LinkFuture<'_, Result<Value, LinkError>> {
        Box::pin(async move {
            match engine_check_ytdlp_update().await {
                Ok(message) => Ok(json!({ "message": message })),
                Err(error) => Err(LinkError::from_engine_error(&error)),
            }
        })
    }

    fn list_jobs(&self) -> LinkFuture<'_, Value> {
        Box::pin(async move {
            // Same rows get_jobs returns, session stripped: cookies
            // never leave the Rust side, not even to a paired
            // extension.
            let rows = match JOB_STORE.get().and_then(lock_job_store) {
                Some(store) => store
                    .all()
                    .iter()
                    .map(|row| {
                        let mut row = row.clone();
                        row.session = None;
                        row
                    })
                    .collect::<Vec<_>>(),
                None => Vec::new(),
            };
            serde_json::to_value(rows).unwrap_or_else(|_| json!([]))
        })
    }

    fn control_job(
        &self,
        job_id: String,
        action: JobAction,
    ) -> LinkFuture<'_, Result<(), LinkError>> {
        let app = self.app.clone();
        Box::pin(async move {
            let result = match action {
                JobAction::Pause => pause_download(job_id).await,
                JobAction::Cancel => {
                    let target = job_target_path(&job_id)
                        .map(|path| path.to_string_lossy().to_string())
                        .unwrap_or_default();
                    cancel_download(job_id, target, app).await
                }
                JobAction::Resume => resume_link_job(&job_id, app).await,
            };
            result.map_err(LinkError::new)
        })
    }
}

/// Resume one job from its durable row, the way the frontend
/// dispatcher restarts it: same target so checkpoints are found,
/// same representation or format selector, recorded connection
/// count for direct downloads.
async fn resume_link_job(job_id: &str, app: tauri::AppHandle) -> Result<(), String> {
    let record = {
        let store = JOB_STORE
            .get()
            .and_then(lock_job_store)
            .ok_or_else(|| "Job history is unavailable".to_string())?;
        store
            .get(job_id)
            .cloned()
            .ok_or_else(|| "This download is no longer in the queue".to_string())?
    };
    if matches!(record.state, JobState::Completed | JobState::Cancelled) {
        return Err("This download has already finished".to_string());
    }
    if record.live {
        return Err("A live recording cannot be resumed".to_string());
    }
    if job_is_starting_or_live(job_id) {
        return Err("This download is already running.".to_string());
    }
    if job_has_pending_cancel(job_id) {
        return Err("This download is already cancelling.".to_string());
    }
    if lock_job_controls().is_removed(job_id) {
        return Err("This download is no longer in the queue".to_string());
    }
    // A resume that can never start says so now, queued or not,
    // instead of waiting for a slot and failing then.
    match record.kind {
        JobKind::Dash
            if record
                .representation_id
                .as_deref()
                .map_or(true, |value| value.trim().is_empty()) =>
        {
            return Err("This DASH download has no saved quality".to_string());
        }
        JobKind::YtDlp
            if record
                .representation_id
                .as_deref()
                .map_or(true, |value| value.trim().is_empty()) =>
        {
            return Err("This download has no saved format".to_string());
        }
        _ => {}
    }
    let kind = match record.kind {
        JobKind::Direct => "direct",
        JobKind::Hls => "hls",
        JobKind::Dash => "dash",
        JobKind::YtDlp => "ytdlp",
    };
    // The simultaneous limit holds for browser resumes too. With
    // no slot free the job goes back to Queued with the due-now
    // marker, checkpoint and session kept, and the frontend
    // dispatcher restarts it when a slot frees. The marker is
    // what makes the resume due despite a recurring series armed
    // next run in the future, in the gate and after a restart.
    // The frontend row flips with it, or it would keep saying
    // Paused and never be dispatched. The claim clears a pause
    // queued while the job waited, inside its own critical
    // section; the queued fallback below clears it only once the
    // flip has landed, under the same lock.
    let Some(_slot) = claim_browser_slot(job_id, true) else {
        // The checks, the flip, the pause clear and the emits all
        // hold the registry lock, the lock a remove tombstone and
        // a pending cancel flip under. Checking the state alone
        // was not enough: a remove or cancel cleanup still
        // deleting files leaves the row reading Queued, and the
        // echo resurrected a job the user had already removed,
        // for the dispatcher to start into a deleted row. A
        // suppressed echo answers with the reason instead of
        // reporting a resume that is not happening.
        let mut controls = lock_job_controls();
        if controls.is_removed(job_id) {
            return Err("This download is no longer in the queue".to_string());
        }
        if controls.has_pending_cancel(job_id) {
            return Err("This download is already cancelling.".to_string());
        }
        let queued = {
            let mut store = JOB_STORE
                .get()
                .and_then(lock_job_store)
                .ok_or_else(|| "Job history is unavailable".to_string())?;
            note_job_store(
                "queue_resume",
                store.queue_resume(
                    job_id,
                    if controls.is_closing() {
                        "Waiting for next launch"
                    } else {
                        "Waiting for a free slot"
                    },
                ),
            )
            .map_err(|error| format!("The resume could not be queued: {error}"))?
        };
        if !queued {
            return Err("This download cannot be resumed.".to_string());
        }
        // The flip landed, so the explicit resume overrides a
        // pause queued while the job waited; clearing it before
        // the claim instead wiped pauses that landed after the
        // clear and lost the intent when queueing then failed.
        controls.clear_pending_pause(job_id);
        let queued_due_at = job_store_record(job_id)
            .and_then(|record| record.queued_due_at_ms)
            .unwrap_or_else(thunderload_engine::now_ms);
        let _ = app.emit(
            "link-job-started",
            json!({
                "jobId": job_id,
                "name": record.name,
                "url": record.url,
                "kind": kind,
                "status": "Queued",
                "resumed": true,
                "queuedDueAt": queued_due_at,
                "targetPath": record.target_path,
                "representationId": record.representation_id,
                "audioRepresentationId": record.audio_representation_id,
                "connections": record.connections,
            }),
        );
        emit_job_event(&app, "download-queued", json!({ "jobId": job_id }));
        return Ok(());
    };
    let connections = record
        .connections
        .unwrap_or(DEFAULT_RESUMABLE_CONNECTIONS)
        .clamp(1, 16);
    let target_path = record.target_path.clone();
    let started = match record.kind {
        JobKind::Direct => {
            start_download(
                job_id.to_string(),
                record.url.clone(),
                record.name.clone(),
                target_path,
                connections,
                None,
                app.clone(),
            )
            .await
        }
        JobKind::Hls => {
            start_hls_download(
                job_id.to_string(),
                record.url.clone(),
                record.representation_id.clone(),
                record.audio_representation_id.clone(),
                record.name.clone(),
                target_path,
                connections,
                None,
                app.clone(),
            )
            .await
        }
        JobKind::Dash => {
            let representation = record
                .representation_id
                .clone()
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| "This DASH download has no saved quality".to_string())?;
            start_dash_download(
                job_id.to_string(),
                record.url.clone(),
                representation,
                record.audio_representation_id.clone(),
                record.name.clone(),
                target_path,
                connections,
                None,
                app.clone(),
            )
            .await
        }
        JobKind::YtDlp => {
            let selector = record
                .representation_id
                .clone()
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| "This download has no saved format".to_string())?;
            start_ytdlp_download(
                job_id.to_string(),
                record.url.clone(),
                selector,
                record.name.clone(),
                target_path,
                None,
                app.clone(),
            )
            .await
        }
    };
    let started_target = match started {
        Ok(target) => target,
        Err(error) => {
            // No dispatcher is watching this start, so a failure
            // the backend recorded as Failed must reach the
            // frontend as an event or its row keeps saying Paused.
            // A pause or cancel abort already emitted its own
            // event, and an already-running refusal belongs to the
            // other start, so only a Failed row speaks here. The
            // check and the emit hold the registry lock, so a
            // finish landing between them cannot be overwritten by
            // this error event. The target is the row's current
            // one: the start may have reserved a fresh path
            // before failing, and the pre-start target can be
            // stale or missing.
            let _controls = lock_job_controls();
            if job_store_state(job_id) == Some(JobState::Failed) {
                let target_path = job_store_record(job_id)
                    .and_then(|record| record.target_path)
                    .or_else(|| record.target_path.clone());
                emit_job_event(
                    &app,
                    "download-error",
                    json!({ "jobId": job_id, "error": error.clone(), "targetPath": target_path }),
                );
            }
            return Err(error);
        }
    };
    // Tell the frontend the job is running again: without this the
    // row keeps saying Paused while the backend downloads, and a UI
    // resume would queue a second start the backend refuses. The
    // status is the row's actual state: the task may already have
    // paused, failed, completed or been cancelled before this
    // echo, a Failed echo carries the recorded error instead of
    // wiping it, and the target is the one this start reserved
    // (or the produced path the row now points at), never the
    // pre-start target the resume was read from. The row read and
    // the emit hold the registry lock the finish path flips and
    // emits with, so the two cannot interleave out of order. The
    // resumed marker tells the frontend this echo may flip a
    // Paused or Failed row back to Downloading, which a
    // fresh-start echo never may.
    let _controls = lock_job_controls();
    let (status, error, row_target_path) = link_started_echo(job_id);
    let _ = app.emit(
        "link-job-started",
        json!({
            "jobId": job_id,
            "name": record.name,
            "url": record.url,
            "kind": kind,
            "status": status,
            "error": error,
            "resumed": true,
            "targetPath": row_target_path.unwrap_or(started_target),
            "representationId": record.representation_id,
            "audioRepresentationId": record.audio_representation_id,
            "connections": record.connections,
        }),
    );
    Ok(())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LinkStatusView {
    listening: bool,
    port: u16,
    error: Option<String>,
    paired_browsers: Vec<PairedBrowserView>,
}

/// Link server status for Settings: listening port or the startup
/// error, plus every paired browser.
#[tauri::command]
async fn get_link_status() -> LinkStatusView {
    match LINK_HANDLE.get() {
        Some(handle) => LinkStatusView {
            listening: true,
            port: handle.port(),
            error: None,
            paired_browsers: handle.paired_browsers(),
        },
        None => LinkStatusView {
            listening: false,
            port: LINK_PORT,
            error: LINK_ERROR.get().cloned(),
            paired_browsers: Vec::new(),
        },
    }
}

/// Revoke one paired browser. Its token stops working at once;
/// pairing again needs a fresh Allow in the app.
#[tauri::command]
async fn revoke_link_browser(id: String) -> Result<bool, String> {
    match LINK_HANDLE.get() {
        Some(handle) => handle
            .revoke_browser(&id)
            .map_err(|error| format!("Could not save the removal: {error}")),
        None => Err("The browser link is not running".to_string()),
    }
}

/// The user's answer to one pairing prompt.
#[tauri::command]
async fn link_pairing_decision(id: String, allow: bool) -> Result<(), String> {
    let sender = pending_pairings()
        .lock()
        .map_err(|_| "Pairing is unavailable".to_string())?
        .remove(&id)
        .map(|prompt| prompt.sender);
    match sender {
        Some(sender) => sender
            .send(allow)
            .map_err(|_| "That pairing request already ended".to_string()),
        None => Err("That pairing request already ended".to_string()),
    }
}

/// The thunderload:// protocol. The installer registers
/// it so the browser extension can open the closed app with one
/// click. Only the bare URL and thunderload://open mean
/// anything, and all they mean is "come forward": no download
/// URL, no arguments, no shell text is ever read from a protocol
/// launch, so a crafted link from any web page can do nothing
/// beyond showing the window. Scheme and host are matched
/// case-insensitively, the way browsers normalize them.
fn is_open_protocol_url(value: &str) -> bool {
    let lower = value.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "thunderload://" | "thunderload://open" | "thunderload://open/"
    )
}

fn is_protocol_url(value: &str) -> bool {
    value.trim().to_ascii_lowercase().starts_with("thunderload:")
}

/// Whether a second launch should bring the running window
/// forward. A bare or open protocol URL does. A launch with no
/// protocol URL at all (shortcut, scheduled wake) keeps the
/// long-standing focus behavior. A protocol URL with any other
/// path, query or payload is ignored completely: it does not
/// focus, start a download, or reach any other code. On a fresh
/// launch the window simply opens as usual and the argument is
/// never read, so an unknown protocol path is equally inert.
fn protocol_launch_focuses(argv: &[String]) -> bool {
    let mut saw_protocol = false;
    for arg in argv.iter().skip(1) {
        if is_open_protocol_url(arg) {
            return true;
        }
        if is_protocol_url(arg) {
            saw_protocol = true;
        }
    }
    !saw_protocol
}

fn bring_main_window_forward(app: &tauri::AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.unminimize();
        let _ = window.show();
        let _ = window.set_focus();
    }
}

/// Closing the window used to kill running downloads and live
/// recordings with no warning. Now closing the window (X,
/// Alt+F4, taskbar close, Cmd+W) and quitting from the macOS
/// app menu (Cmd+Q) ask first, but only while a transfer is
/// actually active: starting, running, pausing or cancelling,
/// or reporting its outcome. Browser-started jobs count too,
/// since every start holds a registry entry. Queued, scheduled
/// and paused jobs hold none and never block a close; a
/// scheduled job fires on the next launch or OS wake, as
/// before. There is no tray and no minimise-to-background:
/// confirming closes exactly as before, declining leaves
/// everything running untouched.
///
/// The macOS menu Quit item is a custom item routed here, not
/// the predefined one from the default menu: the predefined
/// item sends terminate: to NSApp, which exits without any
/// Tauri event a warning could hold back. RunEvent::ExitRequested
/// cannot warn either, since in the pinned runtime it only
/// fires after the last window is already destroyed, or with
/// the code app.exit was given. What still bypasses the
/// warning on macOS is every other terminate: path: Quit from
/// the Dock, logout and shutdown. Covering those needs an
/// applicationShouldTerminate: delegate hook, which the pinned
/// tao delegate does not implement and Tauri does not expose;
/// it would take new platform dependencies and delegate
/// surgery, so it is a known gap, not a covered path.
///
/// A start that lands while the warning dialog is up is not
/// refused: the re-check after a confirm compares incarnations
/// and asks again about any run that was not warned about,
/// including the same job restarted under its old id. The
/// decision itself is atomic with the registry: confirming, or
/// finding nothing running, sets the closing flag under the
/// registry lock in the same critical section as the snapshot,
/// and note_starting and the browser slot claim check it under
/// that lock, so a start after the decision is refused or
/// queued instead of being killed unwarned. Declining clears
/// the flag and starts work exactly as before.
static CLOSE_CONFIRMED: AtomicBool = AtomicBool::new(false);
static CLOSE_DIALOG_OPEN: AtomicBool = AtomicBool::new(false);

/// The custom macOS Quit menu item. The default menu keeps
/// every other item exactly as Tauri builds it; only the
/// predefined Quit item is swapped for this one, in place,
/// with the same label and the same Cmd+Q accelerator.
const QUIT_MENU_ID: &str = "thunderload-quit";

/// Builds the app menu from Tauri's default and swaps the
/// predefined Quit item for the custom one. Only installed on
/// macOS, the one platform where Tauri installs a default menu
/// at all; the function itself is compiled everywhere so a
/// broken identifier fails the Windows and Linux builds too,
/// not only the macOS one. If no Quit item is found the
/// default menu is returned unchanged and the bypass stays,
/// loudly in the log rather than silently.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn app_menu(handle: &tauri::AppHandle) -> tauri::Result<tauri::menu::Menu<tauri::Wry>> {
    use tauri::menu::{Menu, MenuItem, MenuItemKind};
    let menu = Menu::default(handle)?;
    for item in menu.items()? {
        let MenuItemKind::Submenu(submenu) = item else {
            continue;
        };
        for (position, sub_item) in submenu.items()?.into_iter().enumerate() {
            let MenuItemKind::Predefined(predefined) = sub_item else {
                continue;
            };
            let text = predefined.text().unwrap_or_default();
            if text == "Quit" || text == "&Quit" || text.starts_with("Quit ") {
                submenu.remove_at(position)?;
                let quit = MenuItem::with_id(
                    handle,
                    QUIT_MENU_ID,
                    text,
                    true,
                    Some("CmdOrCtrl+Q"),
                )?;
                submenu.insert(&quit, position)?;
                return Ok(menu);
            }
        }
    }
    eprintln!(
        "ThunderLoad menu: no Quit item found in the default menu, \
         Cmd+Q will close without the running-download warning"
    );
    Ok(menu)
}

/// Active runs split for the warning text, keyed by job id with
/// the incarnation of each run. The caller holds the registry
/// lock and the store is read inside it, the usual lock order.
/// A job with no durable row yet (a start still claiming its
/// channel) counts as a download, and so does every job when
/// the store cannot be read: the warning still shows, only the
/// wording is generic.
fn active_jobs_for_close(
    controls: &JobControls,
) -> (HashMap<String, u64>, usize, usize) {
    let runs = controls.active_incarnations();
    let recordings = JOB_STORE
        .get()
        .and_then(lock_job_store)
        .map(|store| {
            runs.keys()
                .filter(|id| store.get(id).map(|record| record.live).unwrap_or(false))
                .count()
        })
        .unwrap_or(0);
    let downloads = runs.len() - recordings;
    (runs, downloads, recordings)
}

fn close_warning_message(downloads: usize, recordings: usize) -> String {
    fn counted(count: usize, singular: &str, plural: &str) -> String {
        if count == 1 {
            format!("1 {singular}")
        } else {
            format!("{count} {plural}")
        }
    }
    let running = match (downloads, recordings) {
        (0, _) => counted(recordings, "live recording is", "live recordings are"),
        (_, 0) => counted(downloads, "download is", "downloads are"),
        _ => format!(
            "{} and {} are",
            counted(downloads, "download", "downloads"),
            counted(recordings, "live recording", "live recordings")
        ),
    };
    let kept = match (downloads, recordings) {
        (0, _) => "The part recorded so far is kept.",
        (_, 0) => {
            "Saved progress is kept, and downloads can be resumed when you reopen the app."
        }
        _ => {
            "Saved download progress is kept for resume, and the part of each recording captured so far is kept."
        }
    };
    let stopped = if downloads + recordings == 1 { "it" } else { "them" };
    format!("{running} still running. Closing ThunderLoad will stop {stopped}. {kept}")
}

const CLOSE_ANYWAY_LABEL: &str = "Close anyway";
const KEEP_RUNNING_LABEL: &str = "Keep running";

fn show_close_dialog(app: &tauri::AppHandle, downloads: usize, recordings: usize) -> bool {
    use tauri_plugin_dialog::{
        DialogExt, MessageDialogButtons, MessageDialogKind, MessageDialogResult,
    };
    let mut builder = app
        .dialog()
        .message(close_warning_message(downloads, recordings))
        .title("Close ThunderLoad?")
        .kind(MessageDialogKind::Warning)
        .buttons(MessageDialogButtons::OkCancelCustom(
            CLOSE_ANYWAY_LABEL.to_string(),
            KEEP_RUNNING_LABEL.to_string(),
        ));
    if let Some(window) = app.get_webview_window("main") {
        builder = builder.parent(&window);
    }
    // Only the explicit Close anyway button confirms. Keep
    // running, Esc and closing the dialog itself all report as
    // the cancel side and decline, which is the safe reading:
    // nothing closes on an ambiguous answer.
    matches!(
        builder.blocking_show_with_result(),
        MessageDialogResult::Custom(label) if label == CLOSE_ANYWAY_LABEL
    )
}

fn confirm_close(app: &tauri::AppHandle) {
    CLOSE_CONFIRMED.store(true, Ordering::SeqCst);
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.destroy();
    }
    app.exit(0);
}

/// Resets the dialog-open flag however the dialog thread ends,
/// including a panic outside the dialog call itself: a stuck
/// flag would hold back every later close behind a dialog that
/// no longer exists.
struct CloseDialogGuard;

impl Drop for CloseDialogGuard {
    fn drop(&mut self) {
        CLOSE_DIALOG_OPEN.store(false, Ordering::SeqCst);
    }
}

/// The dialog loop, on its own thread because the blocking
/// dialog must not run on the main thread. A panic in the
/// dialog machinery fails open and closes: the user asked to
/// close, and a warning that can never be shown must not trap
/// them in the app. The closing flag is set before that close
/// too, so starts racing it are refused, not killed unwarned.
fn run_close_dialog(
    app: tauri::AppHandle,
    mut warned: HashMap<String, u64>,
    mut downloads: usize,
    mut recordings: usize,
) {
    let _guard = CloseDialogGuard;
    loop {
        let answer = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            show_close_dialog(&app, downloads, recordings)
        }));
        match answer {
            Err(_) => {
                lock_job_controls().begin_closing();
                confirm_close(&app);
                return;
            }
            Ok(false) => {
                // Declined: starts are allowed again exactly as
                // before the warning was asked.
                lock_job_controls().cancel_closing();
                return;
            }
            Ok(true) => {}
        }
        // Runs may have finished, started or restarted while
        // the dialog was up. A finished run needs no new
        // warning, but a run that was never warned about must
        // not be killed silently, so ask again with the fresh
        // count. Incarnations decide, not ids alone: the same
        // job restarted under its old id is a new run. When
        // every fresh run was warned about, the decision and
        // the closing flag land in the same critical section
        // as this snapshot, and the lock is released before
        // closing because the flag, checked under the lock by
        // every start, is the barrier from here on.
        let fresh = {
            let mut controls = lock_job_controls();
            let (runs, fresh_downloads, fresh_recordings) =
                active_jobs_for_close(&controls);
            let all_warned = runs
                .iter()
                .all(|(id, incarnation)| warned.get(id) == Some(incarnation));
            if all_warned {
                controls.begin_closing();
                None
            } else {
                Some((runs, fresh_downloads, fresh_recordings))
            }
        };
        match fresh {
            None => {
                confirm_close(&app);
                return;
            }
            Some((runs, fresh_downloads, fresh_recordings)) => {
                warned = runs;
                downloads = fresh_downloads;
                recordings = fresh_recordings;
            }
        }
    }
}

/// True when this close or quit must be held back for the
/// warning. The window close handler and the macOS Quit menu
/// item both ask through here, so they ask the same question.
/// False means the close may proceed: nothing was running, a
/// close was already decided, or the warning was already
/// confirmed. The nothing-running decision sets the closing
/// flag under the registry lock in the same critical section
/// as the snapshot, so a start racing the exit is refused or
/// queued instead of slipping in unwarned after the check.
fn warn_before_close(app: &tauri::AppHandle) -> bool {
    if CLOSE_CONFIRMED.load(Ordering::SeqCst) {
        return false;
    }
    if CLOSE_DIALOG_OPEN.load(Ordering::SeqCst) {
        // A second close attempt while the dialog is up neither
        // stacks another dialog nor forces the close: an
        // accidental double click on the X must not defeat the
        // warning. Bring the window forward so the dialog that
        // is already asking is the one the user sees.
        bring_main_window_forward(app);
        return true;
    }
    let (warned, downloads, recordings) = {
        let mut controls = lock_job_controls();
        if controls.is_closing() {
            // A close is already decided and under way; there
            // is nothing left to warn about.
            return false;
        }
        let snapshot = active_jobs_for_close(&controls);
        if snapshot.0.is_empty() {
            controls.begin_closing();
        }
        snapshot
    };
    if warned.is_empty() {
        return false;
    }
    if CLOSE_DIALOG_OPEN
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return true;
    }
    // The quit may come from a hidden or minimised app (Cmd+Q
    // after Hide); the warning must be seen, not parented to a
    // window nobody can see.
    bring_main_window_forward(app);
    let dialog_app = app.clone();
    let spawned = std::thread::Builder::new()
        .name("thunderload-close-dialog".to_string())
        .spawn(move || run_close_dialog(dialog_app, warned, downloads, recordings));
    if spawned.is_err() {
        // Same fail-open as a dialog panic: never trap the user,
        // and refuse starts racing the close.
        CLOSE_DIALOG_OPEN.store(false, Ordering::SeqCst);
        lock_job_controls().begin_closing();
        confirm_close(app);
    }
    true
}

fn main() {
    let builder = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        // One running instance. A second launch (scheduled wake,
        // double-clicked installer shortcut, file association) hands
        // off to the instance already running instead of opening a
        // second window with its own queue — the running window is
        // shown and focused.
        .plugin(tauri_plugin_single_instance::init(|app, argv, _cwd| {
            // A thunderload://open launch lands here
            // when the app is already running; it focuses this
            // instance and never starts a second window or link
            // server. Unknown protocol paths are ignored.
            if protocol_launch_focuses(&argv) {
                bring_main_window_forward(app);
            }
        }));
    // macOS gets Tauri's default menu with the Quit item
    // swapped for the custom one that asks before closing;
    // other platforms keep having no menu bar, as before.
    #[cfg(target_os = "macos")]
    let builder = builder.menu(|handle| app_menu(handle));
    let app = builder
        .on_menu_event(|app, event| {
            if event.id() == QUIT_MENU_ID && !warn_before_close(app) {
                confirm_close(app);
            }
        })
        .on_window_event(|window, event| {
            if window.label() == "main" {
                if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                    if warn_before_close(window.app_handle()) {
                        api.prevent_close();
                    }
                }
            }
        })
        .setup(|app| {
            if let Ok(config_dir) = app.path().app_config_dir() {
                if let Ok(value) = std::fs::read_to_string(config_dir.join("ffmpeg.path")) {
                    let value = value.trim();
                    if !value.is_empty() { thunderload_engine::set_ffmpeg_override(Some(PathBuf::from(value))); }
                }
                if let Ok(value) = std::fs::read_to_string(config_dir.join("speed-limit.bytes")) {
                    if let Ok(limit) = value.trim().parse::<u64>() { rate_limiter().set_limit(limit); }
                }
                if let Ok(value) = std::fs::read_to_string(config_dir.join("parallel-limit.count")) {
                    if let Ok(limit) = value.trim().parse::<usize>() {
                        if (1..=4).contains(&limit) { *lock_parallel_limit() = Some(limit); }
                    }
                }
            }
            // Open the durable job database in the app-data
            // directory (never next to the downloads). Jobs that were
            // Downloading when the app last exited become Interrupted and
            // resumable; checkpoint files with no row are imported as
            // Interrupted jobs. A failure here only loses durability for
            // this run — the frontend's local history still covers the UI.
            // An unavailable app-data directory used to leave the
            // store unset with no trace at all, so every later
            // `with_job_store` write vanished silently. Log it once here
            // instead of on every call.
            match app.path().app_data_dir() {
                Ok(data_dir) => {
                    if let Err(error) = std::fs::create_dir_all(&data_dir) {
                        record_job_store_error(
                            "open",
                            &format!("the job history folder could not be created: {error}"),
                        );
                    }
                    let (mut store, note) = JobStore::load(&data_dir.join(store_file_name()), Duration::from_secs(5));
                    if let Some(note) = note {
                        eprintln!("ThunderLoad job store: {note}");
                        record_job_store_error("load", &note);
                    }
                    // Startup recovery writes record their failures
                    // the same way transfer writes do, so a store
                    // that cannot save is visible from the first
                    // poll instead of only on stderr. A recovery
                    // save that reaches disk proves the store can
                    // save again, so it clears a load or open
                    // failure recorded above, but only behind the
                    // first poll: the record is marked recovered
                    // and held for that poll, then clears, even
                    // when the first sync writes nothing because
                    // it already knows every row.
                    match note_job_store_saved(
                        "mark_interrupted_on_startup",
                        store.mark_interrupted_on_startup(),
                        |count| *count > 0,
                    ) {
                        Ok(0) => {}
                        Ok(count) => eprintln!("ThunderLoad job store: {count} interrupted download(s) recovered"),
                        Err(error) => eprintln!("ThunderLoad job store: could not mark interrupted jobs: {error}"),
                    }
                    // Recurring series whose occurrence finished
                    // while the app was closed go back to the queue for
                    // their next run (and series that ended meanwhile
                    // lose their schedule). Heals the gap where the app
                    // closed between an occurrence finishing and the
                    // frontend re-queueing it.
                    match note_job_store_saved(
                        "requeue_finished_recurring",
                        store.requeue_finished_recurring(),
                        |(_, saved)| *saved,
                    ) {
                        Ok((0, _)) => {}
                        Ok((count, _)) => eprintln!("ThunderLoad job store: {count} recurring download(s) re-queued for their next run"),
                        Err(error) => eprintln!("ThunderLoad job store: could not re-queue recurring jobs: {error}"),
                    }
                    match note_job_store_saved(
                        "import_orphans",
                        store.import_orphans(&default_download_dir()),
                        |imported| !imported.is_empty(),
                    ) {
                        Ok(imported) if !imported.is_empty() => {
                            eprintln!("ThunderLoad job store: imported {} orphaned checkpoint(s)", imported.len())
                        }
                        Ok(_) => {}
                        Err(error) => eprintln!("ThunderLoad job store: orphan import failed: {error}"),
                    }
                    let _ = JOB_STORE.set(Mutex::new(store));
                }
                Err(error) => {
                    eprintln!(
                        "ThunderLoad job store: app data directory unavailable, running without durable job history: {error}"
                    );
                    record_job_store_error(
                        "open",
                        &format!(
                            "the app data directory is unavailable, so job history cannot be saved this run: {error}"
                        ),
                    );
                }
            }
            // ThunderLink: the local server the browser extension
            // connects to directly (127.0.0.1 only, pairing token).
            // A bind failure (port already taken) is recorded for
            // Settings instead of crashing the app.
            match app.path().app_data_dir() {
                Ok(data_dir) => {
                    let config = LinkServerConfig::new(
                        data_dir.join("link-tokens.json"),
                        env!("CARGO_PKG_VERSION").to_string(),
                    );
                    let host = Arc::new(DesktopLinkHost { app: app.handle().clone() });
                    let started = tauri::async_runtime::block_on(async move {
                        start_link_server(config, host)
                    });
                    match started {
                        Ok(handle) => {
                            eprintln!(
                                "ThunderLoad link server: listening on 127.0.0.1:{}",
                                handle.port()
                            );
                            let _ = LINK_HANDLE.set(handle);
                        }
                        Err(error) => {
                            let message = format!(
                                "The browser link could not start on port {LINK_PORT}: {error}. Another program may be using that port."
                            );
                            eprintln!("ThunderLoad link server: {message}");
                            let _ = LINK_ERROR.set(message);
                        }
                    }
                }
                Err(error) => {
                    let message = format!(
                        "The browser link could not start: app data directory unavailable: {error}"
                    );
                    eprintln!("ThunderLoad link server: {message}");
                    let _ = LINK_ERROR.set(message);
                }
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![inspect_video_url, grab_page_media, crawl_site_media, start_download, pause_download, cancel_download, set_speed_limit, set_parallel_limit, schedule_app_wake, cancel_app_wake, advance_schedule, note_schedule_failure, requeue_recurring_job, start_hls_download, start_hls_live_download, download_subtitles, start_dash_download, inspect_ytdlp_url, start_ytdlp_download, get_ytdlp_tools_status, ensure_ytdlp_tool, check_ytdlp_update, update_deno, open_ytdlp_release_page, open_tools_folder, get_ffmpeg_path, set_ffmpeg_path, open_download_folder, save_extension_file, get_jobs, get_job_store_error, job_is_saved, sync_jobs, remove_job, cancel_queued_job, queue_resume, note_queued_start_failure, get_link_status, revoke_link_browser, link_pairing_decision, get_pending_pairings])
        .build(tauri::generate_context!())
        .expect("error while running ThunderLoad desktop app");
    // No ExitRequested handler: in the pinned runtime that
    // event only fires after the last window is destroyed, or
    // carrying the code app.exit was given, so it can never
    // hold a close back for the warning. The window close
    // handler and the macOS Quit menu item are the warning
    // paths; the Dock Quit and logout gap is noted with them.
    app.run(|app_handle, event| {
        // macOS: protocol URLs arrive as an Opened event, not
        // as a launch argument. Only the bare and open URLs
        // bring the window forward; anything else is ignored,
        // exactly as on Windows and Linux.
        #[cfg(target_os = "macos")]
        if let tauri::RunEvent::Opened { urls } = event {
            if urls.iter().any(|url| is_open_protocol_url(url.as_str())) {
                bring_main_window_forward(app_handle);
            }
        }
        #[cfg(not(target_os = "macos"))]
        let _ = (app_handle, event);
    });
}

#[cfg(test)]
mod protocol_tests {
    use super::{
        close_warning_message, is_open_protocol_url, is_protocol_url, protocol_launch_focuses,
    };

    fn argv(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn bare_and_open_urls_are_the_only_open_urls() {
        assert!(is_open_protocol_url("thunderload://"));
        assert!(is_open_protocol_url("thunderload://open"));
        assert!(is_open_protocol_url("thunderload://open/"));
        assert!(is_open_protocol_url("ThunderLoad://OPEN"));
        assert!(is_open_protocol_url("  thunderload://open  "));
    }

    #[test]
    fn every_other_protocol_shape_is_not_an_open_url() {
        for value in [
            "thunderload://download?url=https://example.com/file.mp4",
            "thunderload://open?url=https://example.com/file.mp4",
            "thunderload://open/extra",
            "thunderload://openx",
            "thunderload:open",
            "thunderload:",
            "thunderload://open --shell-arg",
            "https://example.com/",
            "",
        ] {
            assert!(!is_open_protocol_url(value), "{value}");
        }
        assert!(is_protocol_url("thunderload://download?url=x"));
        assert!(!is_protocol_url("https://example.com/"));
    }

    #[test]
    fn second_launch_focus_rules() {
        // No protocol URL: the long-standing relaunch focus.
        assert!(protocol_launch_focuses(&argv(&["ThunderLoad.exe"])));
        assert!(protocol_launch_focuses(&argv(&[])));
        // The extension's open click focuses the running app.
        assert!(protocol_launch_focuses(&argv(&[
            "ThunderLoad.exe",
            "thunderload://open"
        ])));
        assert!(protocol_launch_focuses(&argv(&[
            "ThunderLoad.exe",
            "thunderload://"
        ])));
        // Unknown protocol paths are ignored, payload and all.
        assert!(!protocol_launch_focuses(&argv(&[
            "ThunderLoad.exe",
            "thunderload://download?url=https://example.com/file.mp4"
        ])));
        assert!(!protocol_launch_focuses(&argv(&[
            "ThunderLoad.exe",
            "thunderload://open?next=calc.exe"
        ])));
        // A genuine open URL beside junk still only focuses.
        assert!(protocol_launch_focuses(&argv(&[
            "ThunderLoad.exe",
            "thunderload://download?url=x",
            "thunderload://open"
        ])));
    }

    #[test]
    fn close_warning_names_what_is_running() {
        assert_eq!(
            close_warning_message(1, 0),
            "1 download is still running. Closing ThunderLoad will stop it. Saved progress is kept, and downloads can be resumed when you reopen the app."
        );
        assert_eq!(
            close_warning_message(0, 2),
            "2 live recordings are still running. Closing ThunderLoad will stop them. The part recorded so far is kept."
        );
        assert_eq!(
            close_warning_message(2, 1),
            "2 downloads and 1 live recording are still running. Closing ThunderLoad will stop them. Saved download progress is kept for resume, and the part of each recording captured so far is kept."
        );
    }
}

#[cfg(test)]
mod scheduler_tests {
    #[cfg(target_os = "macos")]
    use super::{launchd_wake_plist, wake_datetime_parts, xml_escape};
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use super::{local_now_shaped, wake_executable};
    use super::{powershell_literal, valid_local_datetime_shape, valid_scheduler_job_id};
    #[cfg(target_os = "linux")]
    use super::{systemd_exec_arg, systemd_wake_unit_names, systemd_wake_units};
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use std::path::{Path, PathBuf};

    #[test]
    fn scheduler_job_ids_allow_only_short_safe_identifiers() {
        assert!(valid_scheduler_job_id(
            "9fa8dd1a-69a1-43d2-9fa4-10b4c2b0ad32"
        ));
        assert!(valid_scheduler_job_id("download-42"));
        assert!(!valid_scheduler_job_id(""));
        assert!(!valid_scheduler_job_id("name'; Start-Process calc; '"));
        assert!(!valid_scheduler_job_id("../outside"));
        assert!(!valid_scheduler_job_id("a".repeat(65).as_str()));
    }

    #[test]
    fn schedule_datetime_requires_the_local_minute_format() {
        assert!(valid_local_datetime_shape("2026-11-12T09:35"));
        assert!(!valid_local_datetime_shape("2026/11/12 09:35"));
        assert!(!valid_local_datetime_shape("2026-11-12T09:3"));
        assert!(!valid_local_datetime_shape("2026-11-12T09:35Z"));
    }

    #[test]
    fn powershell_literals_escape_single_quotes() {
        assert_eq!(
            powershell_literal("C:\\Tools\\User's App\\ThunderLoad.exe"),
            "C:\\Tools\\User''s App\\ThunderLoad.exe"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn wake_datetime_parts_split_the_local_format() {
        assert_eq!(
            wake_datetime_parts("2026-11-15T10:30"),
            Some((2026, 11, 15, 10, 30))
        );
        assert_eq!(
            wake_datetime_parts("2026-01-02T03:04"),
            Some((2026, 1, 2, 3, 4))
        );
        assert_eq!(wake_datetime_parts("2026/11/15 10:30"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn systemd_units_carry_wake_and_persistent() {
        let (timer, service) =
            systemd_wake_units(Path::new("/usr/bin/thunderload"), "2026-11-15T10:30");
        assert!(timer.contains("OnCalendar=2026-11-15 10:30:00"));
        assert!(timer.contains("WakeSystem=true"));
        assert!(timer.contains("Persistent=true"));
        assert!(timer.contains("WantedBy=timers.target"));
        assert!(service.contains("ExecStart=/usr/bin/thunderload"));
        assert!(service.contains("Type=oneshot"));
        let (timer_name, service_name) = systemd_wake_unit_names("job-1");
        assert_eq!(timer_name, "thunderload-wake-job-1.timer");
        assert_eq!(service_name, "thunderload-wake-job-1.service");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn systemd_exec_arg_quotes_paths_with_spaces() {
        assert_eq!(
            systemd_exec_arg(Path::new("/opt/Thunder Load/thunderload")),
            "\"/opt/Thunder Load/thunderload\""
        );
        assert_eq!(
            systemd_exec_arg(Path::new("/usr/bin/thunderload")),
            "/usr/bin/thunderload"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn launchd_plist_carries_the_calendar_interval() {
        let plist = launchd_wake_plist(
            Path::new("/Applications/ThunderLoad.app/Contents/MacOS/thunderload"),
            "job-1",
            "2026-11-15T10:30",
        )
        .expect("valid datetime");
        assert!(plist.contains("<string>com.thunderload.wake-job-1</string>"));
        assert!(plist
            .contains("<string>/Applications/ThunderLoad.app/Contents/MacOS/thunderload</string>"));
        assert!(plist.contains("<key>Year</key>\n    <integer>2026</integer>"));
        assert!(plist.contains("<key>Month</key>\n    <integer>11</integer>"));
        assert!(plist.contains("<key>Day</key>\n    <integer>15</integer>"));
        assert!(plist.contains("<key>Hour</key>\n    <integer>10</integer>"));
        assert!(plist.contains("<key>Minute</key>\n    <integer>30</integer>"));
        assert!(launchd_wake_plist(Path::new("/bin/true"), "job-1", "2026/11/15 10:30").is_none());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn xml_escape_covers_ampersand_and_brackets() {
        assert_eq!(xml_escape("a & b <c> d"), "a &amp; b &lt;c&gt; d");
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn local_now_shaped_matches_the_schedule_format() {
        let now = local_now_shaped().expect("date command available");
        assert!(valid_local_datetime_shape(&now));
        // The validated shape is chronological under lexicographic order,
        // which is what the future-time check relies on.
        assert!("2000-01-01T00:00" < now.as_str());
        assert!("2999-01-01T00:00" > now.as_str());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn wake_executable_prefers_appimage_env() {
        // No other test reads APPIMAGE, so save/restore here is safe.
        let previous = std::env::var_os("APPIMAGE");
        std::env::set_var("APPIMAGE", "/opt/ThunderLoad.AppImage");
        let resolved = wake_executable().expect("APPIMAGE set");
        assert_eq!(resolved, PathBuf::from("/opt/ThunderLoad.AppImage"));
        match previous {
            Some(value) => std::env::set_var("APPIMAGE", value),
            None => std::env::remove_var("APPIMAGE"),
        }
    }
}

#[cfg(test)]
mod live_job_tests {
    use super::{
        cancel_may_delete_target, default_download_dir, finish_may_delete_target, job_completed,
        job_store_completed, job_store_error, lock_job_store, mark_job_completed, note_job_store,
        note_job_store_saved, record_job_store_error, sync_job_to_record,
        take_job_store_error_for_poll, with_job_store, JobKind, JobRecord, JobState, JobStore,
        JobStoreErrorState, SyncJob, JOB_STORE, Mutex,
    };
    use serde_json::json;

    #[test]
    fn cancel_never_deletes_a_live_target() {
        // Live: the partial file IS the recording — never deleted,
        // whether or not the job also completed.
        assert!(!cancel_may_delete_target(true, false));
        assert!(!cancel_may_delete_target(true, true));
        // VOD: a finished file is never deleted; only a
        // paused/failed VOD job's checkpoint goes.
        assert!(!cancel_may_delete_target(false, true));
        assert!(cancel_may_delete_target(false, false));
    }

    #[test]
    fn finish_never_deletes_a_store_completed_target() {
        // The finish path must consult the durable store as well
        // as the in-memory map — a row Completed in the store while the
        // map is empty (restart, a second writer)
        // is a finished file and must never be deleted from a finish
        // path, exactly as cancel already guards it.
        use std::path::Path;
        let target = default_download_dir().join("m21-finished.mp4");
        // Neither source says Completed: a paused/failed VOD job's
        // checkpoint may go.
        assert!(
            finish_may_delete_target("m21-neither", &target),
            "a VOD job neither source calls Completed may have its checkpoint deleted"
        );
        // A path outside the download directory never deletes,
        // whatever the completion sources say.
        let outside = std::env::temp_dir().join("m21-outside.mp4");
        assert!(
            !finish_may_delete_target("m21-neither", &outside),
            "an out-of-directory target must never be deleted from a finish path"
        );
        assert!(
            !finish_may_delete_target("m21-neither", Path::new("m21-bare.mp4")),
            "a bare filename must never be deleted from a finish path"
        );
        // Store says Completed, map does not: a second writer.
        let dir = std::env::temp_dir().join(format!(
            "thunderload-m21-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("jobs.json");
        let (mut store, note) = JobStore::load(&path, std::time::Duration::from_secs(0));
        assert!(note.is_none(), "fresh load must not report corruption: {note:?}");
        let completed_row = || {
            let mut record = JobRecord::new_desktop(
                "m21-store-completed",
                "m21.mp4",
                "https://example.test/m21.mp4",
                JobKind::Direct,
                Some(&target),
            );
            record.state = JobState::Completed;
            record
        };
        store.upsert(completed_row()).expect("Completed row must persist");
        if JOB_STORE.set(Mutex::new(store)).is_err() {
            // The global store is already installed: seed the row
            // into it instead of replacing it.
            with_job_store(|store| {
                let _ = store.upsert(completed_row());
            });
        }
        assert!(
            job_store_completed("m21-store-completed"),
            "test setup: the store row must read back Completed"
        );
        assert!(
            !job_completed("m21-store-completed"),
            "test setup: the in-memory map must NOT know this job, or the race is not exercised"
        );
        assert!(
            !finish_may_delete_target("m21-store-completed", &target),
            "a store-Completed file must never be deleted from a finish path even when the map is empty"
        );
        // Map says Completed, store does not: the original case.
        mark_job_completed("m21-map-completed", &target);
        assert!(
            !finish_may_delete_target("m21-map-completed", &target),
            "a map-Completed file must never be deleted from a finish path"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_job_carries_the_live_flag() {
        let live = SyncJob {
            id: "live-1".to_string(),
            name: "live.ts".to_string(),
            url: "https://example.test/live.m3u8".to_string(),
            kind: "hls".to_string(),
            status: "Paused".to_string(),
            downloaded: 123,
            total: None,
            percent: None,
            target_path: Some("/tmp/live.ts".to_string()),
            created_at: 1,
            scheduled_at: None,
            queued_due_at: None,
            representation_id: None,
            audio_representation_id: None,
            detail: "Paused · partial recording kept".to_string(),
            error: None,
            live: true,
            connections: None,
            recurrence: None,
            recurrence_weekday: None,
            recurrence_end_ms: None,
            recurrence_max_retries: None,
        };
        let record = sync_job_to_record(live);
        assert!(
            record.live,
            "a live row re-seeded from the frontend must stay live, or it takes the VOD start path"
        );
        let vod = SyncJob {
            id: "vod-1".to_string(),
            name: "video.mp4".to_string(),
            url: "https://example.test/vod.m3u8".to_string(),
            kind: "hls".to_string(),
            status: "Paused".to_string(),
            downloaded: 456,
            total: None,
            percent: None,
            target_path: Some("/tmp/video.mp4".to_string()),
            created_at: 1,
            scheduled_at: None,
            queued_due_at: None,
            representation_id: None,
            audio_representation_id: None,
            detail: "Paused".to_string(),
            error: None,
            live: false,
            connections: None,
            recurrence: None,
            recurrence_weekday: None,
            recurrence_end_ms: None,
            recurrence_max_retries: None,
        };
        assert!(
            !sync_job_to_record(vod).live,
            "a VOD row must not come back live"
        );
        // A queued resume the store does not know yet keeps its
        // due-now marker through the sync insert; a paused row
        // never carries one.
        let queued_resume = SyncJob {
            id: "resume-1".to_string(),
            name: "file.zip".to_string(),
            url: "https://example.test/file.zip".to_string(),
            kind: "direct".to_string(),
            status: "Queued".to_string(),
            downloaded: 10,
            total: None,
            percent: None,
            target_path: Some("/tmp/file.zip".to_string()),
            created_at: 1,
            scheduled_at: Some(9_999_999_999_999),
            queued_due_at: Some(1_700_000_000_000),
            representation_id: None,
            audio_representation_id: None,
            detail: "Resume queued from saved checkpoint".to_string(),
            error: None,
            live: false,
            connections: Some(4),
            recurrence: Some("daily".to_string()),
            recurrence_weekday: None,
            recurrence_end_ms: None,
            recurrence_max_retries: None,
        };
        let record = sync_job_to_record(queued_resume);
        assert_eq!(record.queued_due_at_ms, Some(1_700_000_000_000));
        assert!(record.is_due_queued(1_700_000_000_000));
    }

    #[test]
    fn job_store_failures_are_recorded_not_swallowed() {
        // The error record is process-wide, so this test owns it
        // start to finish and resets it between scenarios instead
        // of racing another test over the same state.
        *job_store_error().lock().unwrap() = JobStoreErrorState::default();
        assert!(
            job_store_error().lock().unwrap().current.is_none(),
            "no job-store write has run yet, so no failure can be recorded"
        );
        let _ = note_job_store("upsert", Ok(true));
        assert!(
            job_store_error().lock().unwrap().current.is_none(),
            "a successful write must not record a failure"
        );
        // A failed write is recorded with its operation and error.
        let _ = note_job_store(
            "upsert",
            Err::<bool, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied",
            )),
        );
        let recorded = job_store_error()
            .lock()
            .unwrap()
            .current
            .clone()
            .expect("a failed write must be recorded");
        assert_eq!(recorded.operation, "upsert");
        assert!(
            recorded.message.contains("denied"),
            "unexpected message: {}",
            recorded.message
        );
        assert!(recorded.at_ms > 0, "the record must carry a timestamp");
        assert!(!recorded.recovered, "a fresh failure is not recovered");
        // The same failure again is a repeat, not a new problem:
        // the first record stands, timestamp included, so a store
        // failing on every progress save cannot spam the warning.
        job_store_error().lock().unwrap().current.as_mut().unwrap().at_ms = 1;
        let _ = note_job_store(
            "upsert",
            Err::<bool, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied",
            )),
        );
        assert_eq!(
            job_store_error().lock().unwrap().current.as_ref().unwrap().at_ms,
            1,
            "a repeat of the same failure must keep the first record"
        );
        // A different failure is a new problem and replaces it.
        let _ = note_job_store(
            "note_progress",
            Err::<bool, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "disk full",
            )),
        );
        let recorded = job_store_error().lock().unwrap().current.clone().unwrap();
        assert_eq!(recorded.operation, "note_progress");
        assert!(recorded.message.contains("disk full"));
        assert!(recorded.at_ms > 1, "a new failure carries its own timestamp");
        // A call that saved nothing proves nothing: a throttled
        // progress report or an unchanged row leaves the warning up.
        let _ = note_job_store("note_progress", Ok(false));
        assert!(
            job_store_error().lock().unwrap().current.is_some(),
            "a write that reached no disk must not clear the failure"
        );
        // A save that reaches disk before the first poll marks the
        // failure recovered and holds it for that poll instead of
        // clearing it unseen. The first poll returns it, the next
        // reads clean with no write in between.
        let _ = note_job_store("note_progress", Ok(true));
        let first_poll = take_job_store_error_for_poll()
            .expect("the first poll must still see the recovered failure");
        assert_eq!(first_poll.operation, "note_progress");
        assert!(first_poll.recovered, "a proven save marks the failure recovered");
        assert!(
            take_job_store_error_for_poll().is_none(),
            "the recovered failure clears behind the first poll"
        );
        // Startup order: a load failure, then recovery writes. A
        // count of zero and an empty import saved nothing and prove
        // nothing. A non-zero count proves a save and marks the
        // load failure recovered, held for the first poll. A
        // schedule no-op after that changes nothing, and a schedule
        // save keeps it held. The first poll sees the load failure
        // as recovered, and the second reads clean even though the
        // first sync may write nothing at all.
        *job_store_error().lock().unwrap() = JobStoreErrorState::default();
        record_job_store_error("load", "job store was corrupt and started empty");
        let _ = note_job_store_saved(
            "mark_interrupted_on_startup",
            Ok::<usize, std::io::Error>(0),
            |count| *count > 0,
        );
        let _ = note_job_store_saved(
            "import_orphans",
            Ok::<Vec<JobRecord>, std::io::Error>(Vec::new()),
            |imported| !imported.is_empty(),
        );
        assert!(
            !job_store_error().lock().unwrap().current.as_ref().unwrap().recovered,
            "startup calls that saved nothing must not mark the load failure recovered"
        );
        let _ = note_job_store_saved(
            "mark_interrupted_on_startup",
            Ok::<usize, std::io::Error>(2),
            |count| *count > 0,
        );
        let _ = note_job_store_saved(
            "advance_schedule",
            Ok::<(Option<u64>, bool), std::io::Error>((Some(123), false)),
            |(_, saved)| *saved,
        );
        let _ = note_job_store_saved(
            "requeue_finished_recurring",
            Ok::<(usize, bool), std::io::Error>((0, true)),
            |(_, saved)| *saved,
        );
        let first_poll = take_job_store_error_for_poll()
            .expect("the first poll must see the startup load failure");
        assert_eq!(first_poll.operation, "load");
        assert!(
            first_poll.recovered,
            "a startup recovery save marks the load failure recovered"
        );
        assert!(
            take_job_store_error_for_poll().is_none(),
            "no further write is needed for the recovered banner to clear"
        );
        // After the first poll, a schedule save clears a failure at
        // once, and a schedule no-op leaves one standing: success
        // alone is not proof, only the saved flag is.
        let _ = note_job_store(
            "upsert",
            Err::<bool, std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied again",
            )),
        );
        let _ = note_job_store_saved(
            "note_schedule_failure",
            Ok::<(Option<u64>, bool), std::io::Error>((None, false)),
            |(_, saved)| *saved,
        );
        assert!(
            take_job_store_error_for_poll().is_some(),
            "a schedule call that saved nothing must not clear the failure"
        );
        let _ = note_job_store_saved(
            "requeue_recurring",
            Ok::<(Option<u64>, bool), std::io::Error>((None, true)),
            |(_, saved)| *saved,
        );
        assert!(
            take_job_store_error_for_poll().is_none(),
            "a schedule save that reached disk clears the failure"
        );
        // The same failure landing again after a recovery is a new
        // problem: it replaces the recovered record and is not
        // cleared behind the next poll.
        *job_store_error().lock().unwrap() = JobStoreErrorState::default();
        record_job_store_error("load", "job store was corrupt and started empty");
        let _ = note_job_store("upsert", Ok(true));
        record_job_store_error("load", "job store was corrupt and started empty");
        let first_poll = take_job_store_error_for_poll().expect("the new failure must show");
        assert!(!first_poll.recovered, "a failure after recovery is not recovered");
        assert!(
            take_job_store_error_for_poll().is_some(),
            "a fresh failure must not clear behind the poll"
        );
        let _ = note_job_store("upsert", Ok(true));
        assert!(take_job_store_error_for_poll().is_none());
        // A poisoned store lock is recorded by the shared helper,
        // whichever site trips over it, instead of failing silent.
        let poison_dir = std::env::temp_dir().join(format!(
            "thunderload-jobstore-poison-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&poison_dir);
        std::fs::create_dir_all(&poison_dir).unwrap();
        let (poison_store, _note) = JobStore::load(
            &poison_dir.join("jobs.json"),
            std::time::Duration::from_secs(0),
        );
        let poisoned = Mutex::new(poison_store);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = poisoned.lock().unwrap();
            panic!("poison the job store lock for the test");
        }));
        assert!(
            lock_job_store(&poisoned).is_none(),
            "a poisoned lock hands out no guard"
        );
        let recorded = take_job_store_error_for_poll()
            .expect("a poisoned lock must be recorded for the frontend");
        assert_eq!(recorded.operation, "lock");
        assert!(!recorded.recovered);
        let _ = std::fs::remove_dir_all(&poison_dir);
        // A real failing store, driven through `with_job_store` the way the
        // download paths drive it: `jobs.json` under a path whose parent is
        // a file, so every save fails and the error used to die in `let _ =`.
        let dir = std::env::temp_dir().join(format!(
            "thunderload-jobstore-error-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("blocker"), b"not a directory").unwrap();
        let path = dir.join("blocker").join("jobs.json");
        let (store, _note) = JobStore::load(&path, std::time::Duration::from_secs(0));
        let _ = JOB_STORE.set(std::sync::Mutex::new(store));
        with_job_store(|store| {
            let _ = note_job_store(
                "start_job",
                store.start_job(JobRecord::new_desktop(
                    "t1",
                    "f.zip",
                    "https://example.com/f.zip",
                    JobKind::Direct,
                    None,
                )),
            );
        });
        let recorded = job_store_error()
            .lock()
            .unwrap()
            .current
            .clone()
            .expect("a failing store write through with_job_store must be recorded");
        assert_eq!(recorded.operation, "start_job");
        assert!(
            !recorded.message.is_empty(),
            "the record must carry the save error"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

}

#[cfg(test)]
mod pairing_prompt_tests {
    use super::{
        pairing_prompt_views, JobKind, JobRecord, JobRecordView, PendingPairing,
    };
    use std::collections::HashMap;
    use tokio::sync::oneshot;

    fn prompt(
        browser: &str,
        sequence: u64,
    ) -> (PendingPairing, oneshot::Receiver<bool>) {
        let (sender, receiver) = oneshot::channel();
        (
            PendingPairing {
                sender,
                browser: browser.to_string(),
                extension_version: "1.2.3".to_string(),
                origin_id: Some("abcdefghijklmnopabcdefghijklmnop".to_string()),
                sequence,
            },
            receiver,
        )
    }

    #[test]
    fn waiting_prompts_pull_in_arrival_order_with_labels() {
        // Two prompts waiting at once both survive the pull, the
        // earlier one first, so neither overwrites the other.
        let (second, _second_rx) = prompt("Firefox", 7);
        let (first, _first_rx) = prompt("Chrome", 3);
        let mut pending = HashMap::new();
        pending.insert("prompt-b".to_string(), second);
        pending.insert("prompt-a".to_string(), first);
        let views = pairing_prompt_views(&pending);
        assert_eq!(views.len(), 2);
        assert_eq!(views[0].id, "prompt-a");
        assert_eq!(views[0].browser, "Chrome");
        assert_eq!(views[0].extension_version, "1.2.3");
        assert_eq!(
            views[0].origin_id.as_deref(),
            Some("abcdefghijklmnopabcdefghijklmnop")
        );
        assert_eq!(views[1].id, "prompt-b");
        assert_eq!(views[1].browser, "Firefox");
    }

    #[test]
    fn answered_or_expired_prompts_leave_the_pull() {
        // Answering takes the sender out of the registry, and the
        // guard removes an expired prompt the same way; either
        // way a later pull must not offer it again, and the other
        // waiting prompt is untouched.
        let (answered, mut answered_rx) = prompt("Chrome", 0);
        let (waiting, _waiting_rx) = prompt("Firefox", 1);
        let mut pending = HashMap::new();
        pending.insert("prompt-a".to_string(), answered);
        pending.insert("prompt-b".to_string(), waiting);
        let sender = pending
            .remove("prompt-a")
            .map(|prompt| prompt.sender)
            .expect("prompt-a is waiting");
        sender.send(true).expect("receiver still waiting");
        assert_eq!(answered_rx.try_recv(), Ok(true));
        let views = pairing_prompt_views(&pending);
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].id, "prompt-b");
        pending.remove("prompt-b");
        assert!(pairing_prompt_views(&pending).is_empty());
    }

    #[test]
    fn job_view_carries_the_active_flag_beside_the_row() {
        // The frontend reads the row fields and the flag from one
        // flat object, and the stripped session stays stripped.
        let record = JobRecord::new_desktop(
            "job-1",
            "file.zip",
            "https://example.com/file.zip",
            JobKind::Direct,
            None,
        );
        let view = JobRecordView { record, active: true };
        let json = serde_json::to_value(&view).expect("view serializes");
        assert_eq!(json["id"], "job-1");
        assert_eq!(json["state"], "Downloading");
        assert_eq!(json["active"], true);
        assert!(json.get("session").is_none());
    }
}
