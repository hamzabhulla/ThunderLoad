#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
// Release builds on Windows must not show a console window: without this
// attribute the desktop binary is built with the console subsystem, so
// Windows opens a black console titled with the exe path next to the app
// window — and closing that console kills the app process. Debug builds
// keep the console so eprintln! logs stay visible during development.
use std::{collections::{HashMap, HashSet}, path::{Path, PathBuf}, process::Command, sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex, OnceLock}, time::{Duration, Instant}};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tauri::{Emitter, Manager};
use thunderload_engine::{check_ytdlp_update as engine_check_ytdlp_update, crawl_site_media as engine_crawl_site_media, dash_output_extension, dash_work_dir, default_download_dir, download_dash_resumable, download_hls_live, download_hls_resumable, download_hls_subtitles, download_page, download_url_resumable_with_connections, ensure_tool, error_text, grab_page_media as engine_grab_page_media, hls_output_extension, hls_work_dir, inspect_page, inspect_video, partial_download_metadata_path, partial_download_path, reserve_download_path, safe_filename, store_file_name, tool_status, tools_dir, with_extension, CrawlOptions, DownloadControl, DownloadOutcome, DownloadProgress, GlobalRateLimiter, HlsSelection, JobKind, JobOrigin, JobRecord, JobState, JobStore, PageMediaList, Recurrence, SessionHeaders, ToolDownloadProgress, ToolStatus, ToolsMissing, YtDlpTool, inspect_page_with, start_link_server, DownloadRequest, InspectRequest, JobAction, LinkFuture, LinkHandle, LinkHost, LinkServerConfig, PairedBrowserView, PairingRequest, LINK_PORT, DEFAULT_RESUMABLE_CONNECTIONS};
use tokio::{process::Command as TokioCommand, sync::{mpsc, oneshot, watch}};
use uuid::Uuid;

/// Build a child-process command that never shows a console window on
/// Windows. The app is windowless since Fix 5, so a console-subsystem
/// child (reg, powershell.exe, ffmpeg, explorer) would otherwise get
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
    inspect_video(&url, session.as_ref()).await.map_err(|error| error_text(&error))
}

/// Site grabber (Slice 7): fetch one page and list its media links.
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


static JOB_CONTROLS: OnceLock<Mutex<HashMap<String, watch::Sender<DownloadControl>>>> = OnceLock::new();
static RATE_LIMITER: OnceLock<Arc<GlobalRateLimiter>> = OnceLock::new();

fn job_controls() -> &'static Mutex<HashMap<String, watch::Sender<DownloadControl>>> {
    JOB_CONTROLS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// C1 (belt-and-braces): registers a job's control channel, refusing
/// when the job already has a LIVE one. A stale sender whose task ended
/// (receivers dropped — e.g. a Paused job waiting for resume) does not
/// count as live, so a resume re-registers cleanly; a second start
/// while the first task is still running is rejected instead of
/// spawning a duplicate transfer on the same target.
fn register_job_control(job_id: &str, control_tx: watch::Sender<DownloadControl>) -> Result<(), String> {
    let mut controls = match job_controls().lock() {
        Ok(controls) => controls,
        Err(poisoned) => poisoned.into_inner(),
    };
    if let Some(existing) = controls.get(job_id) {
        if !existing.is_closed() {
            return Err("This download is already running.".into());
        }
    }
    controls.insert(job_id.to_string(), control_tx);
    Ok(())
}

/// Whether a live DESKTOP download task still owns this job: its control
/// channel is registered and at least one receiver (the task) is
/// still listening. A stale sender whose task ended does not count.
/// `remove_job` consults this before deleting resume files, so
/// dropping a row can never delete the target of a running desktop
/// download. It says nothing about companion-owned (native) jobs,
/// which run in the browser with no desktop control channel — their
/// rows are guarded by `job_is_live_native` instead.
fn job_has_live_task(job_id: &str) -> bool {
    let has_live = |controls: &HashMap<String, watch::Sender<DownloadControl>>| {
        controls
            .get(job_id)
            .map(|sender| !sender.is_closed())
            .unwrap_or(false)
    };
    match job_controls().lock() {
        Ok(controls) => has_live(&controls),
        Err(poisoned) => has_live(&poisoned.into_inner()),
    }
}

/// Jobs that already finished successfully, with the time they completed.
/// `cancel_download` consults this before deleting anything: a cancel that
/// arrives after the download completed (a UI row that has not refreshed
/// yet) must not delete the finished file (D9). Entries are kept for the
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

/// P1-23: whether the DURABLE row for this job is Completed. The
/// in-memory `COMPLETED_JOBS` map only covers this app session — a
/// restart (or a completion recorded by another path) leaves the row
/// Completed in the store while the map is empty, so `cancel_download`
/// must consult the store too before deleting anything.
fn job_store_completed(job_id: &str) -> bool {
    let Some(store) = JOB_STORE.get() else { return false };
    let Ok(store) = store.lock() else { return false };
    if store.get(job_id).map(|record| matches!(record.state, JobState::Completed)).unwrap_or(false) {
        return true;
    }
    if let Some(bare) = job_id.strip_prefix("native-") {
        return store.get(bare).map(|record| matches!(record.state, JobState::Completed)).unwrap_or(false);
    }
    false
}

/// Durable job database (Slice 5): one `jobs.json` in the app-data
/// directory, holding every desktop job (and a mirror of browser-started
/// jobs). Initialized in `setup`; if the app-data directory is
/// unavailable the store stays unset and every helper below becomes a
/// no-op — downloads still work in memory and the frontend's local
/// history still covers the UI, just without backend durability.
static JOB_STORE: OnceLock<Mutex<JobStore>> = OnceLock::new();

/// Runs `f` with the job store when it exists. A failed write must
/// never break a download, so errors stay non-fatal — but they are no
/// longer silent: every store call reports its result through
/// `note_job_store`, and a missing store or a poisoned lock is logged
/// once here. The checkpoint files on disk remain the resume mechanism
/// either way.
fn with_job_store<F: FnOnce(&mut JobStore)>(f: F) {
    let Some(store) = JOB_STORE.get() else {
        if !JOB_STORE_UNAVAILABLE_LOGGED.swap(true, Ordering::Relaxed) {
            eprintln!("ThunderLoad job store: unavailable (app data directory could not be opened); downloads continue without backend durability");
        }
        return;
    };
    let Ok(mut store) = store.lock() else {
        if !JOB_STORE_LOCK_LOGGED.swap(true, Ordering::Relaxed) {
            eprintln!("ThunderLoad job store: lock poisoned; job history will not be saved for this run");
        }
        return;
    };
    f(&mut store);
}

/// The last job-store write failure, if any. A failed write never
/// breaks a download, but it must not be silent either: `note_job_store`
/// records it here so the frontend can surface it (see
/// `get_job_store_error`). The stderr line for the same failure comes
/// from the engine's `persist` funnel (one line per failed persist),
/// not from here, so a single failed write is logged exactly once.
#[derive(Debug, Clone, Serialize)]
struct JobStoreError {
    operation: String,
    message: String,
    at_ms: u64,
}

static LAST_JOB_STORE_ERROR: OnceLock<Mutex<Option<JobStoreError>>> = OnceLock::new();

fn last_job_store_error() -> &'static Mutex<Option<JobStoreError>> {
    LAST_JOB_STORE_ERROR.get_or_init(|| Mutex::new(None))
}

// One line per failure mode, not one per call: a persistently broken
// store would otherwise spam the log on every progress tick.
static JOB_STORE_UNAVAILABLE_LOGGED: AtomicBool = AtomicBool::new(false);
static JOB_STORE_LOCK_LOGGED: AtomicBool = AtomicBool::new(false);

/// Records the result of one job-store write. On failure it remembers
/// the last failure for `get_job_store_error`, so a persistently
/// failing `jobs.json` (disk full, permissions, locked file) is
/// diagnosable instead of invisible. It deliberately does NOT log:
/// the engine's `persist` funnel already writes the one stderr line
/// for the failed write, and a second line here would log every
/// failure twice. The result is returned unchanged, so call sites keep
/// their existing control flow and a failed write still never breaks a
/// download.
fn note_job_store<T>(operation: &str, result: std::io::Result<T>) -> std::io::Result<T> {
    if let Err(error) = &result {
        if let Ok(mut last) = last_job_store_error().lock() {
            *last = Some(JobStoreError {
                operation: operation.to_string(),
                message: error.to_string(),
                at_ms: thunderload_engine::now_ms(),
            });
        }
    }
    result
}

/// The stored browser session for one job, if it handed one off.
/// Desktop-started jobs have none; a desktop resume of a browser-started
/// job reuses the stored handoff (Slice 4 handover path). The session
/// never leaves the Rust side — `get_jobs` strips it before returning
/// rows to the frontend, and it is never logged.
fn job_session(job_id: &str) -> Option<SessionHeaders> {
    let store = JOB_STORE.get()?;
    let store = store.lock().ok()?;
    if let Some(session) = store.get(job_id).and_then(|record| record.session.clone()) {
        return Some(session);
    }
    if let Some(bare) = job_id.strip_prefix("native-") {
        return store.get(bare).and_then(|record| record.session.clone());
    }
    None
}

/// Whether the durable row for this job is a live recording, if the
/// store knows it. A live recording's partial file IS the recording:
/// it is never deleted by a cancel and never re-recorded over. Unknown
/// jobs (no row yet) report false, which is the safe VOD behaviour.
/// Browser-started rows are mirrored under the companion's own id
/// (no "native-" prefix), while the frontend calls back with the
/// prefixed id — check both, so the guard holds whichever row exists.
fn job_is_live(job_id: &str) -> bool {
    let Some(store) = JOB_STORE.get() else { return false };
    let Ok(store) = store.lock() else { return false };
    if store.get(job_id).map(|record| record.live).unwrap_or(false) {
        return true;
    }
    if let Some(bare) = job_id.strip_prefix("native-") {
        return store.get(bare).map(|record| record.live).unwrap_or(false);
    }
    false
}

/// Whether a cancel that finds no live task may delete the target's
/// files. A live recording's partial file is never deleted, and a
/// finished file is never deleted (D9) — only a paused/failed VOD
/// job's checkpoint goes.
fn cancel_may_delete_target(is_live: bool, completed: bool) -> bool {
    !is_live && !completed
}

/// The durable row's stored target for one job, if the store knows it.
/// Same id lookup as `job_session`/`job_is_live` (prefixed id, then the
/// bare companion id), so a frontend-supplied path can be checked
/// against the target the backend itself reserved — the frontend must
/// never be able to point a delete at an arbitrary path.
fn job_target_path(job_id: &str) -> Option<PathBuf> {
    let store = JOB_STORE.get()?;
    let store = store.lock().ok()?;
    if let Some(target) = store.get(job_id).and_then(|record| record.target_path.clone()) {
        return Some(PathBuf::from(target));
    }
    if let Some(bare) = job_id.strip_prefix("native-") {
        return store.get(bare).and_then(|record| record.target_path.clone()).map(PathBuf::from);
    }
    None
}

/// Whether the durable row for this job is a companion-owned job whose
/// companion may still be writing to its files. Only a row in a
/// companion-live state counts — Downloading, Paused or Failed, the
/// same live set `dismiss_native_download` and the poll's staleness
/// flip use. Once the companion is gone the row is Interrupted (the
/// poll flips it after 45 s without a heartbeat; startup flips a
/// Downloading row) or Cancelled, and the M-20 delete may proceed:
/// origin alone never changes when the companion dies, so an
/// origin-wide guard would skip the delete forever and let the next
/// startup's orphan import resurrect the files as a fresh Interrupted
/// job. A Queued native row cannot arise — the host never writes a
/// Queued status, and the mirror maps any unknown status to Failed,
/// which is in the live set — so Queued needs no entry here. The
/// exact-id row wins when one exists: after handover the row is
/// Desktop under the prefixed id, but a concurrent poll can re-insert
/// a bare Native mirror row, and the bare fallback must not let that
/// stale mirror guard the handed-over row. The bare id is consulted
/// only when the exact-id lookup misses. Same id lookup shape as
/// `job_target_path`, with exact-id preference.
fn job_is_live_native(job_id: &str) -> bool {
    let Some(store) = JOB_STORE.get() else { return false };
    let Ok(store) = store.lock() else { return false };
    let record = store.get(job_id).or_else(|| {
        job_id.strip_prefix("native-").and_then(|bare| store.get(bare))
    });
    match record {
        Some(record) if record.origin == JobOrigin::Native => matches!(
            record.state,
            JobState::Downloading | JobState::Paused | JobState::Failed
        ),
        _ => false,
    }
}

/// Whether a finish path that found a cancel waiting may delete the
/// task's own reserved target. The target here is the task's, not a
/// frontend-supplied path, but the same guards apply: never a live
/// recording, never a finished file, and never a path that escaped the
/// download directory. M-21: "finished" is consulted in both the
/// in-memory map and the durable store, mirroring `cancel_download` —
/// the map only covers this app session, so a store row already
/// Completed (restart, mirror/handover race, a second writer) while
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

/// Reports the final outcome of a desktop download task.
/// `cancelled_while_finishing` is the control channel's value read after
/// the engine call returned: a cancel that arrived while the download was
/// finishing must not delete a completed file (D9), but it does turn a
/// Paused/Error finish into Cancelled so no checkpoint is left behind.
/// Completed always wins — the file is whole, so a racing cancel is
/// ignored and the completion event is what the UI sees.
async fn finish_desktop_download(
    app: &tauri::AppHandle,
    job_id: &str,
    target: &Path,
    result: Result<DownloadOutcome, String>,
    cancelled_while_finishing: bool,
) {
    match result {
        Ok(DownloadOutcome::Completed) => {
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
            if let Ok(mut controls) = job_controls().lock() { controls.remove(job_id); }
        }
        Ok(DownloadOutcome::Paused) if cancelled_while_finishing => {
            // MC5: same guard as cancel_download — the target is the
            // task's own, but a live recording or a finished file must
            // still never be deleted from a finish path.
            if finish_may_delete_target(job_id, target) {
                delete_desktop_resume_files(target).await;
            }
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(job_id, JobState::Cancelled, Some("Cancelled"), None));
            });
            emit_job_event(app, "download-cancelled", json!({ "jobId": job_id }));
            if let Ok(mut controls) = job_controls().lock() { controls.remove(job_id); }
        }
        Ok(DownloadOutcome::Paused) => {
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(job_id, JobState::Paused, Some("Paused · partial file saved"), None));
                let _ = note_job_store("refresh_segments", store.refresh_segments(job_id));
            });
            emit_job_event(app, "download-paused", json!({ "jobId": job_id, "targetPath": target.to_string_lossy() }));
        }
        Ok(DownloadOutcome::Cancelled) => {
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(job_id, JobState::Cancelled, Some("Cancelled"), None));
            });
            emit_job_event(app, "download-cancelled", json!({ "jobId": job_id }));
            if let Ok(mut controls) = job_controls().lock() { controls.remove(job_id); }
        }
        Err(_error) if cancelled_while_finishing => {
            // MC5: same guard as the Paused arm above.
            if finish_may_delete_target(job_id, target) {
                delete_desktop_resume_files(target).await;
            }
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(job_id, JobState::Cancelled, Some("Cancelled"), None));
            });
            emit_job_event(app, "download-cancelled", json!({ "jobId": job_id }));
            if let Ok(mut controls) = job_controls().lock() { controls.remove(job_id); }
        }
        Err(error) => {
            let error_text = error.clone();
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(
                    job_id,
                    JobState::Failed,
                    Some("Transfer interrupted · partial data kept"),
                    Some(&error_text),
                ));
                let _ = note_job_store("refresh_segments", store.refresh_segments(job_id));
            });
            emit_job_event(app, "download-error", json!({ "jobId": job_id, "error": error, "targetPath": target.to_string_lossy() }));
            if let Ok(mut controls) = job_controls().lock() { controls.remove(job_id); }
        }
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

// P3: only the Windows scheduler path calls this — on other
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

/// Re-arms a recurring schedule after one occurrence fired (M-11).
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
    let mut store = store.lock().map_err(|error| error.to_string())?;
    store
        .advance_schedule(&job_id, fired_at_ms)
        .map_err(|error| error.to_string())
}

/// Records a failed scheduled start for a recurring series (M-11).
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
    let mut store = store.lock().map_err(|error| error.to_string())?;
    store
        .note_schedule_failure(&job_id)
        .map_err(|error| error.to_string())
}

/// Re-queues a recurring job whose occurrence finished (M-11).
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
    let mut store = store.lock().map_err(|error| error.to_string())?;
    store
        .requeue_recurring(&job_id)
        .map_err(|error| error.to_string())
}

#[tauri::command]
async fn pause_download(job_id: String) -> Result<(), String> {
    let controls = job_controls().lock().map_err(|_| "Download control lock is unavailable")?;
    let sender = controls.get(&job_id).ok_or_else(|| "This download is not active. Resume it from the queue.".to_string())?;
    sender.send(DownloadControl::Paused).map_err(|_| "The download has already stopped. Resume it from the queue.".to_string())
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

/// P1-20: a frontend-supplied resume target is only trusted inside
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
async fn cancel_download(job_id: String, target_path: String, app: tauri::AppHandle) -> Result<(), String> {
    // MC5: a poisoned control lock must not abort the cancel before the
    // state flip — recover the guard and carry on. The lock guards a
    // map, not the download itself; losing it must never strand the UI
    // on "Cancelling".
    let sender = match job_controls().lock() {
        Ok(mut controls) => controls.remove(&job_id),
        Err(poisoned) => poisoned.into_inner().remove(&job_id),
    };
    let actively_running = sender.map(|sender| sender.send(DownloadControl::Cancelled).is_ok()).unwrap_or(false);
    if !actively_running {
        // D9: the task already finished. If it completed, the target is a
        // finished file and must not be deleted — the completion event
        // already told (or will tell) the UI, so there is nothing to flip
        // and nothing to emit. This is the one early return that stays:
        // flipping a Completed row to Cancelled would corrupt it.
        // P1-23: the in-memory map only covers this app session — the
        // durable row may already be Completed after a restart, so
        // consult the store too.
        if job_completed(&job_id) || job_store_completed(&job_id) {
            return Ok(());
        }
        // M-20: the delete target is the row's stored target — the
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
        // A companion-owned row in a live state (Downloading/Paused/
        // Failed) is still being written by the browser — with no
        // desktop control channel, neither Completed guard nor
        // `job_has_live_task` can see it, so the stored target must
        // not be deleted here. Once the row is Interrupted the
        // companion is gone and the delete proceeds — that is the
        // sanctioned path for clearing a dead companion's orphaned
        // files. The guard covers the file delete only; the row
        // flip below still runs.
        if cancel_may_delete_target(job_is_live(&job_id), false) && !job_is_live_native(&job_id) {
            if let Some(target) = delete_target {
                if is_within_download_dir(&target) {
                    // Item 4: the task may have completed between the
                    // job_completed check above and this delete. If it
                    // did, the target is a finished file: delete
                    // nothing, leave the row Completed, and emit no
                    // cancel for it. (P1-23: the durable row counts
                    // here too, not just the in-memory map.)
                    if job_completed(&job_id) || job_store_completed(&job_id) {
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
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS download URLs are supported".into());
    }
    let name = safe_filename(&filename, "download.bin");
    let target = match target_path {
        // P1-20: a resume target comes from the frontend — refuse it
        // when it points outside the download directory.
        Some(path) => validated_resume_target(&path)?,
        None => reserve_download_path(&default_download_dir().join(&name)).await.map_err(|error| error.to_string())?,
    };
    // Slice 7b (Gemini claim 7): the setting is real now — the queue
    // passes the user's choice in and the engine segments the file at
    // that count (1..=16 clamped inside). Before this slice the value
    // was dropped here and the engine always used 8.
    let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
    // C1: refuse a second live task for the same job — the
    // frontend dispatcher guards this too, but the backend is the
    // last line of defence against a double start.
    register_job_control(&job_id, control_tx)?;
    // Record the job in the durable store (Slice 5) so a restart
    // restores it — Downloading rows are flipped to Interrupted on the
    // next startup and resumed from the checkpoint.
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::Direct, Some(&target));
    record.scheduled_at_ms = scheduled_at;
    // The connections this job started with, recorded in the durable
    // row so a resume after an app restart keeps the original count
    // instead of silently taking the live setting. The dispatcher
    // passes the recorded count back on resume (or the live setting
    // for a job with none recorded yet), so this is refreshed on
    // every (re)start.
    record.connections = Some(connections);
    with_job_store(|store| {
        let _ = note_job_store("start_job", store.start_job(record));
    });
    // A desktop resume of a browser-started job reuses the stored
    // handoff; a desktop-started job has none (None).
    let session = job_session(&job_id);
    // Keep a second receiver alive in the task until the outcome is
    // reported: a cancel that arrives while the download is finishing
    // still reaches a live receiver, so `cancel_download` never falls into
    // its cleanup branch for a job that just completed (D9).
    let transition_rx = control_rx.clone();

    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let limit = rate_limiter();
    let task_target = target.clone();
    // P2: the progress task drains a buffered channel — after the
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
        let cancelled_while_finishing = *transition_rx.borrow() == DownloadControl::Cancelled;
        finish_desktop_download(&app_for_task, &job_for_task, &task_target, result.map_err(|error| error_text(&error)), cancelled_while_finishing).await;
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
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS playlist URLs are supported".into());
    }
    // Slice 4 (Gemini claim 4): the HLS selection travels with the job.
    // `url` is the MASTER playlist URL (the frontend passes videoUrl);
    // the chosen variant's identity is its media playlist URL, which the
    // frontend stores in representationId — HLS variants carry no
    // representation id of their own. Empty strings mean "no choice".
    // Built here, before the Slice 7c extension probe below, because
    // the probe needs it (Rust locals are not hoisted — E0425 if used
    // before this definition).
    let selection = HlsSelection {
        media_url: representation_id.clone().filter(|value| !value.trim().is_empty()),
        audio_group: audio_representation_id.clone().filter(|value| !value.trim().is_empty()),
    };
    // Slice 7c (Gemini claim 6): resolve the container extension first
    // (ts for plain TS playlists, mp4 for fMP4) so the reserved target
    // gets the right name — reserving from the caller's filename alone
    // misnamed every TS stream as .mp4. Mirrors start_dash_download
    // and the native host's video.download path. The session is loaded
    // up front because the fresh-job extension probe needs it.
    //
    // P1-19: the control channel is registered and the job recorded
    // BEFORE the probe below. A Cancel during the probe then finds a
    // live control (so cancel_download routes through it instead of
    // flipping a row this start overwrites), and the start aborts
    // after the probe instead of writing to disk. The record carries
    // no target yet — the probe decides the name — and is corrected
    // below once the target is reserved.
    let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
    register_job_control(&job_id, control_tx)?;
    let mut record = JobRecord::new_desktop(&job_id, &safe_filename(&filename, "video.mp4"), &url, JobKind::Hls, None);
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = representation_id.clone();
    record.audio_representation_id = audio_representation_id.clone();
    with_job_store(|store| {
        let _ = note_job_store("start_job", store.start_job(record));
    });
    let session = job_session(&job_id);
    let name = match target_path {
        Some(_) => safe_filename(&filename, "video.mp4"),
        None => {
            match hls_output_extension(&url, &selection, session.as_ref()).await {
                Ok(extension) => with_extension(&safe_filename(&filename, "video.mp4"), &extension),
                Err(error) => {
                    // The probe failed: no task exists, so drop the
                    // pre-probe control and record instead of leaving
                    // a Downloading row behind.
                    let error_text = error.to_string();
                    if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_id); }
                    with_job_store(|store| {
                        let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Failed, Some("Could not start"), Some(&error_text)));
                    });
                    return Err(error_text);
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
        Err(error_text) => {
            if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_id); }
            with_job_store(|store| {
                let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Failed, Some("Could not start"), Some(&error_text)));
            });
            return Err(error_text);
        }
    };
    // P1-19: a Cancel that landed during the probe already flipped
    // the control to Cancelled — abort before spawning anything, so
    // no bytes are written. The row flips to Cancelled and the event
    // fires here; the frontend's dispatcher ignores this exact error
    // instead of marking the row Failed.
    if *control_rx.borrow() == DownloadControl::Cancelled {
        if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_id); }
        with_job_store(|store| {
            let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Cancelled, Some("Cancelled"), None));
        });
        emit_job_event(&app, "download-cancelled", json!({ "jobId": job_id }));
        return Err("Download cancelled before it started.".into());
    }
    // Correct the pre-probe record with the reserved target and the
    // probed name, so a resume finds the checkpoint under this target.
    with_job_store(|store| {
        if let Some(mut stored) = store.get(&job_id).cloned() {
            stored.target_path = Some(target.to_string_lossy().to_string());
            stored.name = name.clone();
            let _ = note_job_store("upsert", store.upsert(stored));
        }
    });
    // The session was loaded up front for the extension probe above;
    // it is the stored browser handoff for a desktop resume (None for
    // desktop jobs).
    // Keep a second receiver alive in the task until the outcome is
    // reported: a cancel that arrives while the download is finishing
    // still reaches a live receiver, so `cancel_download` never falls into
    // its cleanup branch for a job that just completed (D9).
    let transition_rx = control_rx.clone();
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // P2: stop the progress task the moment the transfer is done, so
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
        let cancelled_while_finishing = *transition_rx.borrow() == DownloadControl::Cancelled;
        finish_desktop_download(&app_for_task, &job_for_task, &task_target, result.map_err(|error| error_text(&error)), cancelled_while_finishing).await;
    });
    Ok(target.to_string_lossy().to_string())
}

/// Slice 6: a live HLS recording. Mirrors start_hls_download, but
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
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS playlist URLs are supported".into());
    }
    let raw = safe_filename(&filename, "video.ts");
    // Slice 7c (Gemini claim 9): only a known media extension is
    // replaced, so "my.video" keeps its name ("my.video.ts").
    let name = with_extension(&raw, "ts");
    let selection = HlsSelection {
        media_url: representation_id.clone().filter(|value| !value.trim().is_empty()),
        audio_group: audio_representation_id.clone().filter(|value| !value.trim().is_empty()),
    };
    let target = match target_path {
        // P1-20: a resume target comes from the frontend — refuse it
        // when it points outside the download directory.
        Some(path) => validated_resume_target(&path)?,
        None => reserve_download_path(&default_download_dir().join(&name)).await.map_err(|error| error.to_string())?,
    };
    let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
    // C1: refuse a second live task for the same job — the
    // frontend dispatcher guards this too, but the backend is the
    // last line of defence against a double start.
    register_job_control(&job_id, control_tx)?;
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::Hls, Some(&target));
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = representation_id.clone();
    record.audio_representation_id = audio_representation_id.clone();
    // Slice 6 fix (MAJOR): a live recording's durable row carries the
    // live flag, so cancel_download can tell it apart from a VOD job
    // and get_jobs can return it to the frontend.
    record.live = true;
    with_job_store(|store| {
        let _ = note_job_store("start_job", store.start_job(record));
    });
    let session = job_session(&job_id);
    let transition_rx = control_rx.clone();
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // P2: stop the progress task the moment the transfer is done, so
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
        let cancelled_while_finishing = *transition_rx.borrow() == DownloadControl::Cancelled;
        // The shared finish helper deletes the target when a cancel
        // lands while the job is finishing — for a live recording
        // that would delete the recording itself, so the live finish
        // is inline here: every terminal state keeps the partial file.
        match result.map_err(|error| error_text(&error)) {
            Ok(DownloadOutcome::Completed) => {
                mark_job_completed(&job_for_task, &task_target);
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(&job_for_task, JobState::Completed, Some(&format!("Saved · {}", task_target.to_string_lossy())), None));
                });
                emit_job_event(&app_for_task, "download-complete", json!({ "jobId": job_for_task, "path": task_target.to_string_lossy() }));
                if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_for_task); }
            }
            Ok(DownloadOutcome::Paused) if cancelled_while_finishing => {
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(&job_for_task, JobState::Cancelled, Some("Recording stopped · partial file kept"), None));
                });
                emit_job_event(&app_for_task, "download-cancelled", json!({ "jobId": job_for_task }));
                if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_for_task); }
            }
            Ok(DownloadOutcome::Paused) => {
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(&job_for_task, JobState::Paused, Some("Paused · partial recording kept"), None));
                });
                emit_job_event(&app_for_task, "download-paused", json!({ "jobId": job_for_task, "targetPath": task_target.to_string_lossy() }));
            }
            Ok(DownloadOutcome::Cancelled) => {
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(&job_for_task, JobState::Cancelled, Some("Recording stopped · partial file kept"), None));
                });
                emit_job_event(&app_for_task, "download-cancelled", json!({ "jobId": job_for_task }));
                if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_for_task); }
            }
            Err(error) => {
                let error_text = error.clone();
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(&job_for_task, JobState::Failed, Some("Transfer interrupted · partial data kept"), Some(&error_text)));
                });
                emit_job_event(&app_for_task, "download-error", json!({ "jobId": job_for_task, "error": error, "targetPath": task_target.to_string_lossy() }));
                if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_for_task); }
            }
        }
    });
    Ok(target.to_string_lossy().to_string())
}

/// Slice 6: a one-shot subtitle download. A direct subtitle file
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
    // Slice 7c (Gemini claim 9): only a known extension is replaced,
    // so "my.video" keeps its name ("my.video.vtt").
    let name = with_extension(&raw, "vtt");
    let target = reserve_download_path(&default_download_dir().join(&name)).await.map_err(|error| error.to_string())?;
    let saved = download_hls_subtitles(&playlist_url, &target, None, rate_limiter()).await.map_err(|error| error_text(&error))?;
    Ok(saved.to_string_lossy().to_string())
}

/// Chromium-family browsers vs Firefox: the native-messaging manifest
/// differs (allowed_origins vs allowed_extensions) and so does the
/// extension-ID format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NativeBrowserFamily {
    Chromium,
    Firefox,
}

fn native_browser_family(browser: &str) -> Option<NativeBrowserFamily> {
    match browser {
        // Slice 7c (Gemini claim 11): Opera is a Chromium browser —
        // the extension ZIP is Chromium-compatible and the install
        // script already registers its native-messaging key — so it
        // maps to the Chromium family, instead of being rejected here.
        // P1-15: Vivaldi likewise — the Chromium ZIP runs in Vivaldi
        // and register-native-host.ps1 already registers its own
        // Vivaldi key, so the desktop app registers it too instead of
        // offering it nowhere. Opera, on Windows, shares Chrome's
      // registry key and manifest (see `windows_native_registry_path`
      // and `register_native_host`); on Linux/macOS it keeps its own
      // manifest dir below.
        "chrome" | "chromium" | "edge" | "brave" | "opera" | "vivaldi" => {
            Some(NativeBrowserFamily::Chromium)
        }
        "firefox" => Some(NativeBrowserFamily::Firefox),
        _ => None,
    }
}

fn is_braced_guid(extension_id: &str) -> bool {
    // A Firefox add-on ID may be a GUID in braces:
    // {xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx} (38 chars).
    let bytes = extension_id.as_bytes();
    if bytes.len() != 38 || bytes[0] != b'{' || bytes[37] != b'}' {
        return false;
    }
    const HYPHENS: [usize; 4] = [9, 14, 19, 24];
    bytes[1..37].iter().enumerate().all(|(index, &byte)| {
        let position = index + 1;
        if HYPHENS.contains(&position) {
            byte == b'-'
        } else {
            byte.is_ascii_hexdigit()
        }
    })
}

fn is_valid_firefox_addon_id(extension_id: &str) -> bool {
    // P0-5 (Gemini cross-check): a Chromium extension ID (exactly
    // 32 chars a–p) is never a Firefox add-on ID — it would register
    // a manifest Firefox can never match. Reject it explicitly, the
    // same rule as register-native-host.ps1.
    if extension_id.len() == 32 && extension_id.chars().all(|ch| ('a'..='p').contains(&ch)) {
        return false;
    }
    // Otherwise a braced GUID, or an email-like ID of at most 128
    // chars (letters, digits and @ . _ + -).
    is_braced_guid(extension_id)
        || (!extension_id.is_empty()
            && extension_id.len() <= 128
            && extension_id
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || "@._+-".contains(ch)))
}

fn validate_native_extension_id(
    family: NativeBrowserFamily,
    extension_id: &str,
) -> Result<(), String> {
    match family {
        NativeBrowserFamily::Firefox => {
            if !is_valid_firefox_addon_id(extension_id) {
                Err("Enter the exact Firefox add-on ID.".into())
            } else {
                Ok(())
            }
        }
        NativeBrowserFamily::Chromium => {
            if extension_id.len() != 32 || !extension_id.chars().all(|ch| ('a'..='p').contains(&ch))
            {
                Err("Chromium extension IDs must be exactly 32 characters (a–p).".into())
            } else {
                Ok(())
            }
        }
    }
}

/// The native-messaging manifest, identical on every platform; only the
/// install location differs (Windows registry, browser config dirs
/// elsewhere). Chrome docs:
/// https://developer.chrome.com/docs/extensions/develop/concepts/native-messaging
/// Firefox docs:
/// https://developer.mozilla.org/en-US/docs/Mozilla/Add-ons/WebExtensions/Native_messaging
fn native_host_manifest(
    family: NativeBrowserFamily,
    extension_id: &str,
    host_path: &Path,
) -> Value {
    let mut manifest = match family {
        NativeBrowserFamily::Chromium => {
            native_host_manifest_chromium(&[chrome_extension_origin(extension_id)], host_path)
        }
        NativeBrowserFamily::Firefox => {
            json!({"name":"com.thunderload.host","description":"ThunderLoad local download engine","type":"stdio","allowed_extensions":[extension_id]})
        }
    };
    // Native messaging manifests must contain the absolute executable path.
    manifest["path"] = json!(host_path.to_string_lossy().to_string());
    manifest
}

/// One Chrome-extension origin string for a validated extension ID.
fn chrome_extension_origin(extension_id: &str) -> String {
    format!("chrome-extension://{extension_id}/")
}

/// Chromium native-messaging manifest allowlisting several extension
/// IDs. Chrome and Opera share one Windows registry key (see
/// `windows_native_registry_path`), so they share the manifest behind
/// it and the manifest must allowlist both of their IDs — a manifest
/// with a single origin is what made the last registration win.
fn native_host_manifest_chromium(origins: &[String], host_path: &Path) -> Value {
    json!({"name":"com.thunderload.host","description":"ThunderLoad local download engine","type":"stdio","allowed_origins":origins,"path":host_path.to_string_lossy().to_string()})
}

/// Whether this browser registers through the shared Chrome Windows
/// registry key (and therefore the shared manifest behind it).
/// Windows-only in production; the tests below exercise the merge.
#[cfg(any(target_os = "windows", test))]
fn is_chrome_key_browser(browser: &str) -> bool {
    matches!(browser, "chrome" | "opera")
}

/// Path of the one manifest behind the shared Chrome registry key, in
/// the Windows install dir. It keeps Chrome's name: it is the file the
/// Chrome key has always pointed at for Chrome.
#[cfg(target_os = "windows")]
fn chrome_key_manifest_path(install_dir: &Path) -> PathBuf {
    install_dir.join("chrome-native-host.json")
}

/// `allowed_origins` already recorded in a manifest file on disk, if
/// the file exists and parses; anything else reads as "no origins yet".
/// Never fails: a corrupt or missing file simply contributes nothing.
/// Used by the shared-manifest merge and by registration discovery,
/// so it is available on every platform, not only Windows.
fn manifest_allowed_origins(manifest_path: &Path) -> Vec<String> {
    let text = match std::fs::read_to_string(manifest_path) {
        Ok(text) => text,
        Err(_) => return Vec::new(),
    };
    let manifest: Value = match serde_json::from_str(&text) {
        Ok(manifest) => manifest,
        Err(_) => return Vec::new(),
    };
    manifest["allowed_origins"]
        .as_array()
        .map(|origins| {
            origins
                .iter()
                .filter_map(|origin| origin.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// `allowed_extensions` already recorded in a manifest file on disk, if
/// the file exists and parses; anything else reads as "no IDs yet".
/// The Firefox counterpart of `manifest_allowed_origins`, used by
/// registration discovery. Never fails.
fn manifest_allowed_extensions(manifest_path: &Path) -> Vec<String> {
    let text = match std::fs::read_to_string(manifest_path) {
        Ok(text) => text,
        Err(_) => return Vec::new(),
    };
    let manifest: Value = match serde_json::from_str(&text) {
        Ok(manifest) => manifest,
        Err(_) => return Vec::new(),
    };
    manifest["allowed_extensions"]
        .as_array()
        .map(|ids| {
            ids.iter()
                .filter_map(|id| id.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The extension ID carried by one Chromium `allowed_origins` entry
/// (`chrome-extension://<id>/`), or `None` when the entry is not a
/// well-formed Chromium origin. Used by registration discovery.
fn chromium_id_from_origin(origin: &str) -> Option<String> {
    let id = origin
        .strip_prefix("chrome-extension://")?
        .strip_suffix('/')?;
    if id.len() == 32 && id.chars().all(|ch| ('a'..='p').contains(&ch)) {
        Some(id.to_string())
    } else {
        None
    }
}

/// Extension IDs recorded in one manifest file on disk, for the browser
/// that manifest belongs to. Never fails: a missing or corrupt file
/// simply contributes nothing.
fn manifest_extension_ids(manifest_path: &Path, family: NativeBrowserFamily) -> Vec<String> {
    match family {
        NativeBrowserFamily::Chromium => manifest_allowed_origins(manifest_path)
            .into_iter()
            .filter_map(|origin| chromium_id_from_origin(&origin))
            .collect(),
        NativeBrowserFamily::Firefox => manifest_allowed_extensions(manifest_path),
    }
}

/// Record one discovered registration, unless the ID is invalid for
/// that browser or the same browser and ID were already recorded.
fn push_discovered(found: &mut Vec<DiscoveredNativeHost>, browser: &str, extension_id: String) {
    let Some(family) = native_browser_family(browser) else {
        return;
    };
    if validate_native_extension_id(family, &extension_id).is_err() {
        return;
    }
    if found
        .iter()
        .any(|item| item.browser == browser && item.extension_id == extension_id)
    {
        return;
    }
    found.push(DiscoveredNativeHost {
        browser: browser.to_string(),
        extension_id,
    });
}

/// The previous extension ID worth pruning from the shared
/// Chrome-key manifest: the browser's old ID, when it is set and
/// differs from the ID being registered now. Anything else prunes
/// nothing (see `merged_chrome_key_origins`): an empty previous ID
/// means the browser was never saved, and the current ID is already
/// in the merge, so passing it would drop the ID just registered.
fn previous_extension_id_to_prune<'a>(previous: Option<&'a str>, current: &str) -> Option<&'a str> {
    previous
        .map(str::trim)
        .filter(|previous| !previous.is_empty() && *previous != current)
}

/// Merged `allowed_origins` for the shared Chrome-key manifest: the
/// origin being registered now, plus every origin already recorded in
/// the shared manifest and in the pre-fix per-browser Opera manifest
/// (the only place a pre-fix Opera registration recorded its ID).
/// Sorted and de-duplicated, so registering the same IDs again writes
/// byte-identical content — the startup re-register is a no-op in
/// effect, and a run that only knows one browser's ID never drops the
/// other's.
///
/// `prune_extension_id` is the browser's previous extension ID, when
/// the user changed it: that origin is dropped from the merge, so a
/// changed ID stops accumulating stale origins in the shared manifest.
/// The caller must only pass a previous ID no other browser still uses
/// (the frontend checks the saved IDs); the shared manifest alone
/// cannot tell which browser an origin belongs to, so the backend
/// trusts the caller here. Passing the ID being registered now, or
/// `None`, prunes nothing.
/// Windows-only in production; the tests below exercise the merge.
#[cfg(any(target_os = "windows", test))]
fn merged_chrome_key_origins(
    shared_manifest_path: &Path,
    legacy_opera_manifest_path: &Path,
    extension_id: &str,
    prune_extension_id: Option<&str>,
) -> Vec<String> {
    let mut origins = vec![chrome_extension_origin(extension_id)];
    origins.extend(manifest_allowed_origins(shared_manifest_path));
    origins.extend(manifest_allowed_origins(legacy_opera_manifest_path));
    if let Some(previous) = prune_extension_id {
        if previous != extension_id {
            let stale = chrome_extension_origin(previous);
            origins.retain(|origin| origin != &stale);
        }
    }
    origins.sort();
    origins.dedup();
    origins
}

/// `path` recorded in a manifest file on disk, if the file exists and
/// parses; anything else reads as "no host recorded". Never fails: a
/// corrupt or missing file simply contributes nothing.
/// Windows-only in production; the tests below exercise the removal.
#[cfg(any(target_os = "windows", test))]
fn manifest_host_path(manifest_path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(manifest_path).ok()?;
    let manifest: Value = serde_json::from_str(&text).ok()?;
    manifest["path"].as_str().map(str::to_string)
}

/// `allowed_origins` of a manifest minus one extension's origin, sorted
/// and de-duplicated. The shared Chrome-key manifest cannot tell which
/// browser an origin belongs to, so callers must only remove an origin
/// no other connected browser still uses — `unregister_native_host`
/// checks the browsers that stay connected (see
/// `chrome_key_origin_must_stay`) before calling this.
/// Windows-only in production; the tests below exercise the removal.
#[cfg(any(target_os = "windows", test))]
fn remove_chrome_key_origin(manifest_path: &Path, extension_id: &str) -> Vec<String> {
    let drop = chrome_extension_origin(extension_id);
    let mut origins: Vec<String> = manifest_allowed_origins(manifest_path)
        .into_iter()
        .filter(|origin| origin != &drop)
        .collect();
    origins.sort();
    origins.dedup();
    origins
}

/// Whether the removed browser's origin must stay in the shared
/// Chrome-key manifest: only when another still-connected browser that
/// registers through the same shared key (Chrome or Opera on Windows)
/// uses the same extension ID. Every other same-ID case has its own
/// registration — two browsers loading the same unpacked folder get the
/// same Chromium extension ID, but Edge, Brave, Vivaldi and Firefox
/// each have their own key and manifest — so the removed browser's
/// registration must go. The frontend cannot make this call: it does
/// not know the platform or the shared-key layout, and a same ID alone
/// says nothing about sharing.
/// Windows-only in production; the tests below exercise the decision.
#[cfg(any(target_os = "windows", test))]
fn chrome_key_origin_must_stay(
    browser: &str,
    extension_id: &str,
    remaining_browsers: &[ConnectedBrowser],
) -> bool {
    is_chrome_key_browser(browser)
        && remaining_browsers.iter().any(|other| {
            let other_browser = other.browser.trim().to_ascii_lowercase();
            is_chrome_key_browser(&other_browser) && other.extension_id.trim() == extension_id
        })
}

/// Where a browser looks for native-messaging manifests (Linux).
#[cfg(target_os = "linux")]
fn native_manifest_dir(browser: &str, home: &Path) -> Option<PathBuf> {
    let dir = match browser {
        "chrome" => home.join(".config/google-chrome/NativeMessagingHosts"),
        "chromium" => home.join(".config/chromium/NativeMessagingHosts"),
        "edge" => home.join(".config/microsoft-edge/NativeMessagingHosts"),
        "brave" => home.join(".config/BraveSoftware/Brave-Browser/NativeMessagingHosts"),
        "opera" => home.join(".config/opera/NativeMessagingHosts"),
        "vivaldi" => home.join(".config/vivaldi/NativeMessagingHosts"),
        "firefox" => home.join(".mozilla/native-messaging-hosts"),
        _ => return None,
    };
    Some(dir)
}

/// Where a browser looks for native-messaging manifests (macOS).
#[cfg(target_os = "macos")]
fn native_manifest_dir(browser: &str, home: &Path) -> Option<PathBuf> {
    let support = home.join("Library/Application Support");
    let dir = match browser {
        "chrome" => support.join("Google/Chrome/NativeMessagingHosts"),
        "chromium" => support.join("Chromium/NativeMessagingHosts"),
        "edge" => support.join("Microsoft Edge/NativeMessagingHosts"),
        "brave" => support.join("BraveSoftware/Brave-Browser/NativeMessagingHosts"),
        "opera" => support.join("com.operasoftware.Opera/NativeMessagingHosts"),
        "vivaldi" => support.join("Vivaldi/NativeMessagingHosts"),
        "firefox" => support.join("Mozilla/NativeMessagingHosts"),
        _ => return None,
    };
    Some(dir)
}

/// Windows registry key for one browser's native-messaging host.
/// Chromium has a family but no Windows registry path here, so it maps
/// to None and callers reject it with the same message as before.
#[cfg(target_os = "windows")]
fn windows_native_registry_path(browser: &str) -> Option<&'static str> {
    match browser {
        "chrome" => Some(r"HKCU\Software\Google\Chrome\NativeMessagingHosts\com.thunderload.host"),
        "edge" => Some(r"HKCU\Software\Microsoft\Edge\NativeMessagingHosts\com.thunderload.host"),
        "brave" => Some(
            r"HKCU\Software\BraveSoftware\Brave-Browser\NativeMessagingHosts\com.thunderload.host",
        ),
        // H9: Opera is Chromium-based and reads Chrome's native-messaging
        // key — there is no working "Opera Software" key. Registering
        // Opera under its own key wrote a value no Opera build ever
        // reads. It shares Chrome's key — and therefore the one manifest
        // behind it (see `register_native_host`): the shared manifest
        // allowlists BOTH browsers' extension IDs, so registering one
        // no longer overwrites the other's registration.
        "opera" => Some(r"HKCU\Software\Google\Chrome\NativeMessagingHosts\com.thunderload.host"),
        // P1-15: Vivaldi has its own key (same one the install script
        // registers and the uninstaller removes), so unlike Opera it
        // never collides with Chrome's slot.
        "vivaldi" => Some(r"HKCU\Software\Vivaldi\NativeMessagingHosts\com.thunderload.host"),
        "firefox" => Some(r"HKCU\Software\Mozilla\NativeMessagingHosts\com.thunderload.host"),
        _ => None,
    }
}

/// Same check, gated on the host binary the current build ships: when
/// `expected_host` is given, the manifest must point at exactly that
/// hash-named file, not merely at a file that exists — otherwise an
/// update leaves the browser running the old host binary (the stale-host
/// defect). `check_native_host` always passes `Some` and fails closed
/// when the bundled binary cannot be read, so an unverifiable manifest
/// never counts as registered. `None` keeps the old "any existing file"
/// behaviour and is test-only: no production caller passes it (the old
/// un-gated wrapper is gone, so the fail-open path is unreachable
/// outside tests).
fn native_host_manifest_matches_expected(
    manifest_path: &Path,
    family: NativeBrowserFamily,
    extension_id: &str,
    expected_host: Option<&Path>,
) -> bool {
    let text = match std::fs::read_to_string(manifest_path) {
        Ok(text) => text,
        Err(_) => return false,
    };
    let manifest: Value = match serde_json::from_str(&text) {
        Ok(manifest) => manifest,
        Err(_) => return false,
    };
    let authorised = match family {
        NativeBrowserFamily::Chromium => {
            manifest["allowed_origins"]
                .as_array()
                .map_or(false, |origins| {
                    origins.iter().any(|origin| {
                        origin.as_str() == Some(&format!("chrome-extension://{extension_id}/"))
                    })
                })
        }
        NativeBrowserFamily::Firefox => manifest["allowed_extensions"]
            .as_array()
            .map_or(false, |ids| {
                ids.iter().any(|id| id.as_str() == Some(extension_id))
            }),
    };
    if !authorised {
        return false;
    }
    manifest["path"].as_str().map_or(false, |host| {
        let host_path = Path::new(host);
        if !host_path.is_file() {
            return false;
        }
        if let Some(expected) = expected_host {
            if cfg!(target_os = "windows") {
                return host.eq_ignore_ascii_case(&expected.to_string_lossy());
            }
            return host_path == expected;
        }
        true
    })
}

/// Content hash of the bundled native-host binary (FNV-1a, 64-bit).
/// The installed copy is named after its content — `thunderload-host-<hash>.exe`
/// — so re-installing the same binary never rewrites its file, and a new
/// binary never overwrites the file a running host executes from.
///
/// A tiny hand-rolled hash is deliberate: the desktop crate has no hash
/// dependency, and this value is only a filename discriminator (the
/// byte-for-byte comparison in `install_native_host_binary` is the real
/// identity check). `DefaultHasher` must NOT be used here: it is randomly
/// seeded, so the filename would change on every launch.
fn native_host_content_hash(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

/// Installed file name for one host binary version.
fn native_host_binary_name(hash: &str, windows: bool) -> String {
    if windows {
        format!("thunderload-host-{hash}.exe")
    } else {
        format!("thunderload-host-{hash}")
    }
}

/// Display name for the browser in user-facing messages.
fn native_browser_display_name(browser: &str) -> &str {
    match browser {
        "chrome" => "Google Chrome",
        "chromium" => "Chromium",
        "edge" => "Microsoft Edge",
        "brave" => "Brave",
        "opera" => "Opera",
        "vivaldi" => "Vivaldi",
        "firefox" => "Firefox",
        _ => browser,
    }
}

/// The one user-facing message for a locked host file, or `None` when the
/// raw OS error is not a sharing violation. Pure (takes the raw code, not
/// the `io::Error`) so it is unit-testable on any platform: Windows reports
/// a locked executable as raw OS error 32 (`ERROR_SHARING_VIOLATION`);
/// the raw code is logged by the caller and never shown to the user.
fn native_host_locked_message(raw_os_error: Option<i32>, browser: &str) -> Option<String> {
    if raw_os_error != Some(32) {
        return None;
    }
    Some(format!(
        "The native host is still running. Close {} completely and try again.",
        native_browser_display_name(browser)
    ))
}

/// Maps an install failure to the message the user sees. A sharing
/// violation becomes an action ("close the browser and retry"); anything
/// else keeps the existing "Could not install native host: …" wording.
/// The raw error is also logged so the exact OS failure is not lost.
fn describe_host_install_error(error: &std::io::Error, browser: &str) -> String {
    eprintln!("[ThunderLoad] native host install failed: {error}");
    native_host_locked_message(error.raw_os_error(), browser)
        .unwrap_or_else(|| format!("Could not install native host: {error}"))
}

/// Installs the bundled native-host binary into `install_dir` and returns
/// the path the browser manifest must point at.
///
/// Windows locks a running executable's file against writes, so the old
/// code — `fs::copy` over a fixed `thunderload-host.exe` — failed with
/// "The process cannot access the file because it is being used by another
/// process. (os error 32)" whenever Chrome already had the host running
/// (the extension holds a persistent `connectNative` port, so the host
/// runs for as long as the browser is open). Re-registering the same
/// version therefore failed even though nothing needed to change.
///
/// This installs content-addressed instead:
/// - identical bytes already installed → no write at all, no lock failure;
/// - different bytes → a new `thunderload-host-<hash>` file, so the file a
///   running host executes from is never overwritten (killing the host is
///   deliberately avoided: it is the download engine for browser jobs,
///   and killing it mid-download would abort in-flight downloads; Chrome
///   spawns a fresh host on the extension's next connect anyway).
///
/// Stale installs are deliberately left in place, never deleted: another
/// browser's manifest may still point at an older version (each browser
/// re-registers on its own schedule), and deleting its file would break
/// that browser until the next app start. An orphaned install is inert —
/// one ~2.5 MB file per host-binary change — and the manifest is the only
/// thing that decides which one runs.
fn install_native_host_binary(
    source: &Path,
    install_dir: &Path,
    browser: &str,
) -> Result<PathBuf, String> {
    let bytes = std::fs::read(source)
        .map_err(|error| format!("Could not read native host binary: {error}"))?;
    std::fs::create_dir_all(install_dir).map_err(|error| error.to_string())?;
    let dest = install_dir.join(native_host_binary_name(
        &native_host_content_hash(&bytes),
        cfg!(target_os = "windows"),
    ));
    if let Ok(installed) = std::fs::read(&dest) {
        if installed == bytes {
            return Ok(dest);
        }
    }
    std::fs::write(&dest, &bytes).map_err(|error| describe_host_install_error(&error, browser))?;
    Ok(dest)
}

#[tauri::command]
async fn register_native_host(
    browser: String,
    extension_id: String,
    previous_extension_id: Option<String>,
    app: tauri::AppHandle,
) -> Result<String, String> {
    let browser = browser.trim().to_ascii_lowercase();
    let extension_id = extension_id.trim();
    // The previous ID for this browser, when the user changed it. The
    // frontend passes it only when no other user-saved Chrome-key
    // browser still uses that ID, so the shared Chrome-key manifest
    // can drop the stale origin instead of accumulating it (see
    // `merged_chrome_key_origins`). Other browsers write a fresh
    // single-origin manifest, so they need no pruning.
    let previous_extension_id =
        previous_extension_id_to_prune(previous_extension_id.as_deref(), extension_id);
    #[cfg(target_os = "windows")]
    {
        let family = native_browser_family(&browser)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        validate_native_extension_id(family, extension_id)?;
        let registry_path = windows_native_registry_path(&browser)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        let resource_dir = app.path().resource_dir().map_err(|error| error.to_string())?;
        let source = resource_dir.join("native-host").join("thunderload-host.exe");
        if !source.is_file() {
            return Err(format!("Native host binary was not found: {}", source.display()));
        }
        let local_app_data = std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from).ok_or_else(|| "LOCALAPPDATA is not available.".to_string())?;
        let install_dir = local_app_data.join("ThunderLoad").join("native-host");
        let host_path = install_native_host_binary(&source, &install_dir, &browser)?;
        // P0-4 (Gemini cross-check): Chrome and Opera share one Windows
        // registry key, so they must share the one manifest behind it.
        // Before this fix each wrote its own single-origin manifest and
        // pointed the same key at it, so the last registration won and
        // the startup re-register flipped the key on every launch. The
        // shared manifest merges both browsers' extension IDs; the
        // pre-fix per-browser Opera manifest is folded in (its origins
        // move into the shared file) and then removed, since nothing
        // points at it any more. Other browsers keep their own manifest.
        let legacy_opera_manifest = install_dir.join("opera-native-host.json");
        let (manifest, manifest_path) = if is_chrome_key_browser(&browser) {
            let shared_path = chrome_key_manifest_path(&install_dir);
            let origins = merged_chrome_key_origins(
                &shared_path,
                &legacy_opera_manifest,
                extension_id,
                previous_extension_id,
            );
            (
                native_host_manifest_chromium(&origins, &host_path),
                shared_path,
            )
        } else {
            (
                native_host_manifest(family, extension_id, &host_path),
                install_dir.join(format!("{browser}-native-host.json")),
            )
        };
        let bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| error.to_string())?;
        std::fs::write(&manifest_path, bytes).map_err(|error| format!("Could not write native host manifest: {error}"))?;
        let reg_output = hidden_command("reg").args([
            "add", registry_path, "/ve", "/t", "REG_SZ", "/d",
            manifest_path.to_string_lossy().as_ref(), "/f"
        ]).output().map_err(|error| format!("Could not register native host in Windows: {error}"))?;
        if !reg_output.status.success() {
            let detail = String::from_utf8_lossy(&reg_output.stderr).trim().to_string();
            return Err(if detail.is_empty() {
                "Windows refused to register the ThunderLoad native host.".into()
            } else {
                format!("Windows refused to register the ThunderLoad native host: {detail}")
            });
        }
        if is_chrome_key_browser(&browser) {
            // Only once the shared manifest is written AND the key
            // points at it: the pre-fix Opera manifest is dead from
            // here on, and leaving it would look like a live
            // registration to anyone (or any old build) reading the
            // install dir.
            let _ = std::fs::remove_file(&legacy_opera_manifest);
        }
        Ok(format!("{browser} native host registered. Restart the browser. The extension already has the permission it needs and connects on its own."))
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        // Each browser writes its own single-origin manifest here, so
        // a changed ID already drops the old one; there is nothing to
        // prune from a shared file.
        let _ = previous_extension_id;
        let family = native_browser_family(&browser)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        validate_native_extension_id(family, extension_id)?;
        let home = home_dir()?;
        let manifest_dir = native_manifest_dir(&browser, &home)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        // The bundled resource keeps the Windows file name
        // (thunderload-host.exe): on Linux/macOS the build copies the
        // platform binary to that resource name, and registration installs
        // it under its native name.
        let resource_dir = app
            .path()
            .resource_dir()
            .map_err(|error| error.to_string())?;
        let source = resource_dir
            .join("native-host")
            .join("thunderload-host.exe");
        if !source.is_file() {
            return Err(format!(
                "Native host binary was not found: {}",
                source.display()
            ));
        }
        let install_dir = app
            .path()
            .app_data_dir()
            .map_err(|error| error.to_string())?
            .join("native-host");
        let host_path = install_native_host_binary(&source, &install_dir, &browser)?;
        std::fs::set_permissions(&host_path, std::fs::Permissions::from_mode(0o755))
            .map_err(|error| error.to_string())?;
        let manifest = native_host_manifest(family, extension_id, &host_path);
        let manifest_path = manifest_dir.join("com.thunderload.host.json");
        std::fs::create_dir_all(&manifest_dir).map_err(|error| error.to_string())?;
        let bytes = serde_json::to_vec_pretty(&manifest).map_err(|error| error.to_string())?;
        std::fs::write(&manifest_path, bytes)
            .map_err(|error| format!("Could not write native host manifest: {error}"))?;
        Ok(format!("{browser} native host registered. Restart the browser. The extension already has the permission it needs and connects on its own."))
    }
    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        let _ = (browser, extension_id, previous_extension_id, app);
        Err("Browser native-host setup is not supported on this platform.".into())
    }
}

/// Path the manifest must point at for the bundled host binary: the
/// content-addressed install path for the binary this build ships
/// (same `native_host_content_hash` + `native_host_binary_name` as
/// `install_native_host_binary`, so the check and the install agree on
/// the file name). Returns `None` when the bundled binary cannot be
/// located or read — callers fail closed on `None` (report not
/// registered) instead of falling back to "any existing host file
/// counts", which is exactly how a stale host survived updates.
fn expected_native_host_path(app: &tauri::AppHandle, install_dir: &Path) -> Option<PathBuf> {
    let source = app
        .path()
        .resource_dir()
        .ok()?
        .join("native-host")
        .join("thunderload-host.exe");
    let bytes = std::fs::read(&source).ok()?;
    Some(install_dir.join(native_host_binary_name(
        &native_host_content_hash(&bytes),
        cfg!(target_os = "windows"),
    )))
}

/// Compare two Windows paths the way the registry check needs:
/// separators, case and a trailing separator do not matter: a
/// stored value that names the same file in a different form is
/// still the same registration.
fn normalize_windows_path(path: &str) -> String {
    path.trim()
        .replace('/', "\\")
        .trim_end_matches('\\')
        .to_ascii_lowercase()
}

fn same_windows_path(a: &str, b: &str) -> bool {
    normalize_windows_path(a) == normalize_windows_path(b)
}

/// Whether the native host is currently registered for this browser and
/// extension ID. The desktop checks this on startup so it can
/// re-register silently when a saved ID exists but the registration
/// went missing (browser reset, registry cleaner, moved install).
/// Windows: the registry key must exist and point at the manifest file
/// on disk. Other platforms: the manifest file in the browser's
/// NativeMessagingHosts directory must authorise this ID. A manifest
/// naming a different ID never counts as registered.
#[tauri::command]
async fn check_native_host(
    browser: String,
    extension_id: String,
    app: tauri::AppHandle,
) -> Result<bool, String> {
    let browser = browser.trim().to_ascii_lowercase();
    let extension_id = extension_id.trim();
    #[cfg(target_os = "windows")]
    {
        let family = native_browser_family(&browser)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        validate_native_extension_id(family, extension_id)?;
        let registry_path = windows_native_registry_path(&browser)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        let local_app_data = std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .ok_or_else(|| "LOCALAPPDATA is not available.".to_string())?;
        let install_dir = local_app_data.join("ThunderLoad").join("native-host");
        // Hash gate: the manifest must point at the host binary this
        // build ships. The old hash-named file still exists after an
        // update, so "points at a file" alone would keep the browser
        // on the stale host. An unreadable bundled binary fails
        // closed — report not registered, so startup re-registers
        // (and surfaces the real install error) instead of trusting
        // a manifest that cannot be verified.
        let expected_host = match expected_native_host_path(&app, &install_dir) {
            Some(path) => path,
            None => return Ok(false),
        };
        // P0-4: Chrome and Opera share one registry key and one manifest
        // behind it, so both check the shared file — checking a
        // per-browser file here is what made the startup loop
        // re-register (and flip the key) on every launch.
        let manifest_path = if is_chrome_key_browser(&browser) {
            install_dir.join("chrome-native-host.json")
        } else {
            install_dir.join(format!("{browser}-native-host.json"))
        };
        if !native_host_manifest_matches_expected(
            &manifest_path,
            family,
            extension_id,
            Some(&expected_host),
        ) {
            return Ok(false);
        }
        // Query the registry via PowerShell with explicit UTF-8 output
        // so non-ASCII Windows usernames match reliably; fall back to
        // `reg query` when PowerShell itself is unavailable.
        let ps_key = registry_path.replacen(r"HKCU\", r"HKCU:\", 1);
        let ps_cmd = format!(
            "[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false); (Get-ItemProperty -LiteralPath '{}' -Name '(default)' -ErrorAction Stop).'(default)'",
            ps_key.replace('\'', "''")
        );
        let ps_exe = std::env::var_os("SystemRoot")
            .map(PathBuf::from)
            .map(|root| root.join("System32").join("WindowsPowerShell").join("v1.0").join("powershell.exe"))
            .filter(|p| p.is_file())
            .unwrap_or_else(|| PathBuf::from("powershell.exe"));
        let output = hidden_command(&ps_exe)
            .args(["-NoProfile", "-NonInteractive", "-Command", &ps_cmd])
            .output();
        let wanted = manifest_path.to_string_lossy().to_string();
        if let Ok(out) = output {
            if out.status.success() {
                let actual = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if same_windows_path(&actual, &wanted) {
                    return Ok(true);
                }
                // A PowerShell value that does not match is not the
                // last word: fall through to `reg query` below
                // instead of reporting "not registered" on one
                // strict comparison (a stored value in a different
                // form, or a PowerShell output quirk, used to fail
                // this check even though the host was registered).
            }
        }
        let fallback = hidden_command("reg")
            .args(["query", registry_path, "/ve"])
            .output()
            .map_err(|error| format!("Could not read native host registration: {error}"))?;
        let stdout_lower = String::from_utf8_lossy(&fallback.stdout).to_ascii_lowercase();
        let wanted_normalized = normalize_windows_path(&wanted);
        Ok(fallback.status.success()
            && stdout_lower
                .lines()
                .any(|line| normalize_windows_path(line).ends_with(&wanted_normalized)))
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let family = native_browser_family(&browser)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        validate_native_extension_id(family, extension_id)?;
        let home = home_dir()?;
        let manifest_dir = native_manifest_dir(&browser, &home)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        // Same hash gate as Windows (see above): the manifest must
        // point at the host binary this build ships, and an unreadable
        // bundled binary fails closed instead of trusting the manifest.
        let install_dir = app
            .path()
            .app_data_dir()
            .map_err(|error| error.to_string())?
            .join("native-host");
        let expected_host = match expected_native_host_path(&app, &install_dir) {
            Some(path) => path,
            None => return Ok(false),
        };
        Ok(native_host_manifest_matches_expected(
            &manifest_dir.join("com.thunderload.host.json"),
            family,
            extension_id,
            Some(&expected_host),
        ))
    }
    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        let _ = (browser, extension_id, app);
        Err("Browser native-host setup is not supported on this platform.".into())
    }
}

/// One browser registration found on disk, as the Settings UI reports
/// it: the browser id and the extension ID its manifest authorises.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DiscoveredNativeHost {
    browser: String,
    extension_id: String,
}

/// One manifest file discovery reads, and the browsers it registers.
/// Most manifests belong to one browser; the shared Chrome-key
/// manifest registers both Chrome and Opera, because Opera reads
/// Chrome's key and the shared file cannot tell which of them an
/// origin belongs to (see `discover_native_host_ids`).
#[cfg(any(target_os = "windows", target_os = "linux", target_os = "macos", test))]
struct DiscoveryManifest {
    browsers: &'static [&'static str],
    path: PathBuf,
    family: NativeBrowserFamily,
}

/// Manifests discovery reads on Windows: one per browser in the
/// install dir, plus the shared Chrome-key manifest (both Chrome and
/// Opera) and the pre-fix per-browser Opera manifest (Opera only).
#[cfg(target_os = "windows")]
fn discovery_manifests_windows(install_dir: &Path) -> Vec<DiscoveryManifest> {
    vec![
        DiscoveryManifest {
            browsers: &["edge"],
            path: install_dir.join("edge-native-host.json"),
            family: NativeBrowserFamily::Chromium,
        },
        DiscoveryManifest {
            browsers: &["brave"],
            path: install_dir.join("brave-native-host.json"),
            family: NativeBrowserFamily::Chromium,
        },
        DiscoveryManifest {
            browsers: &["vivaldi"],
            path: install_dir.join("vivaldi-native-host.json"),
            family: NativeBrowserFamily::Chromium,
        },
        DiscoveryManifest {
            browsers: &["firefox"],
            path: install_dir.join("firefox-native-host.json"),
            family: NativeBrowserFamily::Firefox,
        },
        DiscoveryManifest {
            browsers: &["chrome", "opera"],
            path: install_dir.join("chrome-native-host.json"),
            family: NativeBrowserFamily::Chromium,
        },
        DiscoveryManifest {
            browsers: &["opera"],
            path: install_dir.join("opera-native-host.json"),
            family: NativeBrowserFamily::Chromium,
        },
    ]
}

/// Manifests discovery reads on Linux/macOS: each browser's own file
/// in its NativeMessagingHosts directory. No Chromium here: the
/// Settings UI offers no Chromium browser (see NATIVE_BROWSERS in
/// App.tsx), so a discovered Chromium ID would become a hidden saved
/// entry the gate checks forever and the user can never remove
/// through the UI. The install script registers no Chromium browser
/// either; Chromium stays a valid family for the extension package
/// only (see `save_extension_file`).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn discovery_manifests_unix(home: &Path) -> Vec<DiscoveryManifest> {
    let mut manifests = Vec::new();
    for browser in ["chrome", "edge", "brave", "opera", "vivaldi", "firefox"] {
        let Some(family) = native_browser_family(browser) else {
            continue;
        };
        let Some(dir) = native_manifest_dir(browser, home) else {
            continue;
        };
        let browsers: &'static [&'static str] = match browser {
            "chrome" => &["chrome"],
            "edge" => &["edge"],
            "brave" => &["brave"],
            "opera" => &["opera"],
            "vivaldi" => &["vivaldi"],
            "firefox" => &["firefox"],
            _ => continue,
        };
        manifests.push(DiscoveryManifest {
            browsers,
            path: dir.join("com.thunderload.host.json"),
            family,
        });
    }
    manifests
}

/// Extension IDs found in the given manifests, in Settings
/// (NATIVE_BROWSERS) order: the discovery core of
/// `discover_native_host_ids`, split out so tests can drive it with
/// manifests on disk instead of a live install dir. A missing, corrupt
/// or invalid manifest simply contributes nothing.
#[cfg(any(target_os = "windows", target_os = "linux", target_os = "macos", test))]
fn discover_native_host_ids_from(manifests: &[DiscoveryManifest]) -> Vec<DiscoveredNativeHost> {
    let mut found: Vec<DiscoveredNativeHost> = Vec::new();
    for manifest in manifests {
        for id in manifest_extension_ids(&manifest.path, manifest.family) {
            for browser in manifest.browsers {
                push_discovered(&mut found, browser, id.clone());
            }
        }
    }
    // The Settings list renders in NATIVE_BROWSERS order; keep the
    // discovery result in that same order so the merge is stable.
    let rank = |browser: &str| match browser {
        "chrome" => 0,
        "edge" => 1,
        "brave" => 2,
        "opera" => 3,
        "vivaldi" => 4,
        "firefox" => 5,
        _ => 6,
    };
    found.sort_by_key(|item| (rank(&item.browser), item.browser.clone()));
    found
}

/// Browsers registered on disk by any path, not only by this desktop
/// app. The install script (`register-native-host.ps1`) writes the
/// same manifests and registry keys the desktop app writes, but the
/// desktop app used to know only the IDs saved in its own Settings:
/// a script-installed browser was never checked or repaired by the
/// startup gate, so a browser reset or a host update silently broke
/// it until the user pasted the ID into Settings. Discovery reads the
/// IDs back out of the manifests on disk, so the frontend can persist
/// them and the gate can verify and repair them like any other.
///
/// Windows: the per-browser manifests in the install dir, plus the
/// shared Chrome-key manifest. Chrome and Opera share that one
/// manifest and it cannot tell which of them an origin belongs to, so
/// each shared origin is reported for both: Opera reads Chrome's key,
/// so an origin in the shared manifest genuinely registers Opera too,
/// and re-registering both is a merge no-op. The pre-fix per-browser
/// Opera manifest, when it still exists, is Opera only.
/// Linux/macOS: each browser's own manifest in its
/// NativeMessagingHosts directory. A missing, corrupt or invalid
/// manifest simply contributes nothing; discovery never fails the
/// gate, it only adds what it can prove.
#[tauri::command]
async fn discover_native_host_ids(
    app: tauri::AppHandle,
) -> Result<Vec<DiscoveredNativeHost>, String> {
    let _ = &app;
    let mut found: Vec<DiscoveredNativeHost> = Vec::new();
    #[cfg(target_os = "windows")]
    {
        if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA").map(PathBuf::from) {
            let install_dir = local_app_data.join("ThunderLoad").join("native-host");
            found = discover_native_host_ids_from(&discovery_manifests_windows(&install_dir));
        }
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        if let Ok(home) = home_dir() {
            found = discover_native_host_ids_from(&discovery_manifests_unix(&home));
        }
    }
    Ok(found)
}

/// One browser that stays connected, as the Settings UI reports it:
/// the browser id and the extension ID it was connected with.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectedBrowser {
    browser: String,
    extension_id: String,
}

/// What `unregister_native_host` did. The frontend needs more than a
/// message: when the registration genuinely has to stay — another
/// still-connected browser shares it — the UI must say so instead of
/// claiming the browser was fully removed.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UnregisterResult {
    message: String,
    registration_kept: bool,
}

/// Removes one browser's native-host registration: the manifest entry
/// and the registry key (Windows) or the manifest file (Linux/macOS).
/// The host binary itself is never removed — another connected browser
/// may still use it — and neither are the tools or the user's downloads.
/// Chrome and Opera share one Windows registry key and one manifest, so
/// removing one of them only drops its origin from the shared manifest;
/// the key and the manifest go away only when no origin is left — unless
/// another still-connected Chrome-key browser uses the same extension
/// ID, in which case the origin (and the key and manifest behind it)
/// must stay. The caller passes the browsers that stay connected so the
/// backend can make that call: it knows the platform and the shared-key
/// layout, and the frontend cannot tell a genuinely shared registration
/// from two browsers that merely loaded the same unpacked folder (same
/// extension ID, separate registrations). An unparseable shared manifest
/// reads as no origins (see `manifest_allowed_origins`), so a corrupt
/// file also loses its key here — the startup re-register rewrites it
/// from the remaining browser's saved ID. Removing a registration that
/// is already gone succeeds: a missing key or manifest is not an error.
#[tauri::command]
async fn unregister_native_host(
    browser: String,
    extension_id: String,
    remaining_browsers: Vec<ConnectedBrowser>,
) -> Result<UnregisterResult, String> {
    let browser = browser.trim().to_ascii_lowercase();
    let extension_id = extension_id.trim();
    #[cfg(target_os = "windows")]
    {
        validate_native_extension_id(
            native_browser_family(&browser).ok_or_else(|| {
                "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string()
            })?,
            extension_id,
        )?;
        let registry_path = windows_native_registry_path(&browser)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        let local_app_data = std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .ok_or_else(|| "LOCALAPPDATA is not available.".to_string())?;
        let install_dir = local_app_data.join("ThunderLoad").join("native-host");
        if is_chrome_key_browser(&browser) {
            // Shared manifest: drop only this browser's origin — unless
            // another still-connected Chrome-key browser uses the same
            // extension ID, in which case the origin must stay.
            if chrome_key_origin_must_stay(&browser, extension_id, &remaining_browsers) {
                return Ok(UnregisterResult {
                    message: format!(
                        "{browser} native host registration kept for another connected browser."
                    ),
                    registration_kept: true,
                });
            }
            let shared_path = chrome_key_manifest_path(&install_dir);
            let remaining = remove_chrome_key_origin(&shared_path, extension_id);
            if remaining.is_empty() {
                let _ = std::fs::remove_file(&shared_path);
                delete_registry_key(registry_path)?;
            } else {
                // The manifest still authorises other origins, so it
                // must be rewritten — a manifest with origins but no
                // recorded host path is damaged (the app always writes
                // one), and silently leaving it would keep this
                // browser's origin authorised. Fail instead: closing
                // and reopening ThunderLoad repairs the manifest from
                // the remaining browser's saved ID.
                let host = manifest_host_path(&shared_path).ok_or_else(|| {
                    "The shared browser manifest is damaged (no host path recorded), so the registration was left in place. Close and reopen ThunderLoad to repair it, then try removing this browser again.".to_string()
                })?;
                let manifest = native_host_manifest_chromium(&remaining, Path::new(&host));
                let bytes =
                    serde_json::to_vec_pretty(&manifest).map_err(|error| error.to_string())?;
                std::fs::write(&shared_path, bytes)
                    .map_err(|error| format!("Could not write native host manifest: {error}"))?;
            }
        } else {
            let manifest_path = install_dir.join(format!("{browser}-native-host.json"));
            let _ = std::fs::remove_file(&manifest_path);
            delete_registry_key(registry_path)?;
        }
        Ok(UnregisterResult {
            message: format!("{browser} native host unregistered."),
            registration_kept: false,
        })
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        validate_native_extension_id(
            native_browser_family(&browser).ok_or_else(|| {
                "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string()
            })?,
            extension_id,
        )?;
        // Every browser has its own manifest dir here, so the browsers
        // that stay connected never share this one's registration.
        let _ = &remaining_browsers;
        let home = home_dir()?;
        let manifest_dir = native_manifest_dir(&browser, &home)
            .ok_or_else(|| "Choose Chrome, Edge, Brave, Opera, Vivaldi or Firefox.".to_string())?;
        let _ = std::fs::remove_file(manifest_dir.join("com.thunderload.host.json"));
        Ok(UnregisterResult {
            message: format!("{browser} native host unregistered."),
            registration_kept: false,
        })
    }
    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        let _ = (browser, extension_id, remaining_browsers);
        Err("Browser native-host setup is not supported on this platform.".into())
    }
}

/// Deletes one Windows registry key. `reg delete` exits 1 when the key
/// is already gone — that is not a failure. Any other non-zero exit is.
#[cfg(target_os = "windows")]
fn delete_registry_key(registry_path: &str) -> Result<(), String> {
    let status = hidden_command("reg")
        .args(["delete", registry_path, "/f"])
        .status()
        .map_err(|error| format!("Could not remove native host registration: {error}"))?;
    match status.code() {
        Some(0) | Some(1) => Ok(()),
        _ => Err("Windows refused to remove the ThunderLoad native host registration.".into()),
    }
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
    // resource_dir pattern used by register_native_host.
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
    // P1-19: the control channel is registered and the job recorded
    // BEFORE the probe below — a Cancel during the probe then finds a
    // live control, and the start aborts after the probe instead of
    // writing to disk. The record carries no target yet and is
    // corrected below once the target is reserved.
    let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
    register_job_control(&job_id, control_tx)?;
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::Dash, None);
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = Some(representation_id.clone());
    record.audio_representation_id = audio_representation_id.clone();
    with_job_store(|store| {
        let _ = note_job_store("start_job", store.start_job(record));
    });
    let session = job_session(&job_id);
    // Resume reuses the paused job's target so the on-disk DASH checkpoint
    // is found; a fresh job resolves the manifest first so the reserved
    // target gets the right extension (webm for a video-only WebM track),
    // then reserves it. The target path is returned (like start_download)
    // so the frontend learns it at start and can offer Pause/Cancel while
    // the job is running.
    let target = match target_path {
        // P1-20: a resume target comes from the frontend — refuse it
        // when it points outside the download directory.
        Some(path) => match validated_resume_target(&path) {
            Ok(target) => target,
            Err(error_text) => {
                // The resume target failed validation: no task exists,
                // so drop the pre-probe control and mark the job Failed
                // instead of leaving a stuck Downloading row behind.
                if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_id); }
                with_job_store(|store| {
                    let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Failed, Some("Could not start"), Some(&error_text)));
                });
                return Err(error_text);
            }
        },
        None => {
            let extension = match dash_output_extension(&url, &representation_id, audio_representation_id.as_deref(), session.as_ref()).await {
                Ok(extension) => extension,
                Err(error) => {
                    // The probe failed: no task exists, so drop the
                    // pre-probe control and record instead of leaving
                    // a Downloading row behind.
                    let error_text = error.to_string();
                    if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_id); }
                    with_job_store(|store| {
                        let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Failed, Some("Could not start"), Some(&error_text)));
                    });
                    return Err(error_text);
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
                    let error_text = error.to_string();
                    if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_id); }
                    with_job_store(|store| {
                        let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Failed, Some("Could not start"), Some(&error_text)));
                    });
                    return Err(error_text);
                }
            }
        }
    };
    // P1-19: a Cancel that landed during the probe already flipped
    // the control to Cancelled — abort before spawning anything, so
    // no bytes are written. The row flips to Cancelled and the event
    // fires here; the frontend's dispatcher ignores this exact error
    // instead of marking the row Failed.
    if *control_rx.borrow() == DownloadControl::Cancelled {
        if let Ok(mut controls) = job_controls().lock() { controls.remove(&job_id); }
        with_job_store(|store| {
            let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Cancelled, Some("Cancelled"), None));
        });
        emit_job_event(&app, "download-cancelled", json!({ "jobId": job_id }));
        return Err("Download cancelled before it started.".into());
    }
    // Correct the pre-probe record with the reserved target (and, for
    // a fresh job, the probed extension in the name), so a resume
    // finds the checkpoint under this target.
    with_job_store(|store| {
        if let Some(mut stored) = store.get(&job_id).cloned() {
            stored.target_path = Some(target.to_string_lossy().to_string());
            stored.name = target.file_name().and_then(|value| value.to_str()).unwrap_or(&name).to_string();
            let _ = note_job_store("upsert", store.upsert(stored));
        }
    });
    // Keep a second receiver alive in the task until the outcome is
    // reported: a cancel that arrives while the download is finishing
    // still reaches a live receiver, so `cancel_download` never falls into
    // its cleanup branch for a job that just completed (D9).
    let transition_rx = control_rx.clone();
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // P2: stop the progress task the moment the transfer is done, so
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
        let cancelled_while_finishing = *transition_rx.borrow() == DownloadControl::Cancelled;
        finish_desktop_download(&app_for_task, &job_for_task, &task_target, result.map_err(|error| error_text(&error)), cancelled_while_finishing).await;
    });
    Ok(target.to_string_lossy().to_string())
}

// --- Slice 3: yt-dlp routing for YouTube/social pages (option b) ---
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
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err("Only HTTP and HTTPS page URLs are supported".into());
    }
    if format_selector.trim().is_empty() {
        return Err("Pick a format first".into());
    }
    let name = safe_filename(&filename, "video.mp4");
    // Resume reuses the paused job's target so yt-dlp finds its .part
    // files; a fresh job reserves a new target, as before.
    let target = match target_path {
        // P1-20: a resume target comes from the frontend — refuse it
        // when it points outside the download directory.
        Some(path) => validated_resume_target(&path)?,
        None => reserve_download_path(&default_download_dir().join(&name)).await.map_err(|error| error.to_string())?,
    };
    let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
    // C1: refuse a second live task for the same job — the
    // frontend dispatcher guards this too, but the backend is the
    // last line of defence against a double start.
    register_job_control(&job_id, control_tx)?;
    let mut record = JobRecord::new_desktop(&job_id, &name, &url, JobKind::YtDlp, Some(&target));
    record.scheduled_at_ms = scheduled_at;
    record.representation_id = Some(format_selector.clone());
    with_job_store(|store| {
        let _ = note_job_store("start_job", store.start_job(record));
    });
    let session = job_session(&job_id);
    let transition_rx = control_rx.clone();
    let job_for_task = job_id.clone();
    let app_for_task = app.clone();
    let task_target = target.clone();
    // P2: stop the progress task the moment the transfer is done, so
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
        let cancelled_while_finishing = *transition_rx.borrow() == DownloadControl::Cancelled;
        match result {
            Ok((outcome, produced)) => {
                // On completion report the produced path; on pause/cancel
                // there is none and the reserved target (whose stem names
                // the .part files) is the right path.
                let report_target = produced.unwrap_or_else(|| task_target.clone());
                finish_desktop_download(&app_for_task, &job_for_task, &report_target, Ok(outcome), cancelled_while_finishing).await;
            }
            Err(error) => {
                finish_desktop_download(&app_for_task, &job_for_task, &task_target, Err(error.to_string()), cancelled_while_finishing).await;
            }
        }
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
/// Routed through ensure_tool, not download_tool: a second tap when
/// the tool is already present no-ops instead of re-downloading 23 MB
/// / 41 MB (and on Windows renaming over a running binary fails).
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
    let path = ensure_tool(tool, Some(progress_tx)).await.map_err(|error| error.to_string())?;
    Ok(path.to_string_lossy().to_string())
}

#[tauri::command]
async fn check_ytdlp_update() -> Result<String, String> {
    engine_check_ytdlp_update().await.map_err(|error| error.to_string())
}

/// Open the official release page for one tool in the default browser.
/// The manual alternative: the user downloads the file themselves and
/// drops it in the tools folder, and ThunderLoad picks it up.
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
    // P1-20: exit code 0 alone proves nothing — any binary can exit 0.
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

#[tauri::command]
async fn get_native_downloads() -> Result<Vec<Value>, String> {
    let directory = default_download_dir().join(".native-jobs");
    if !tokio::fs::try_exists(&directory).await.unwrap_or(false) {
        return Ok(Vec::new());
    }
    let mut entries = tokio::fs::read_dir(&directory).await.map_err(|error| error.to_string())?;
    let mut jobs = Vec::new();
    while let Some(entry) = entries.next_entry().await.map_err(|error| error.to_string())? {
        if entry.path().extension().and_then(|value| value.to_str()) != Some("json") { continue; }
        // M-23: a dismissed job's state file can reappear after the
        // delete — a companion state save already in flight when the
        // dismiss deleted the file. The poll must not mirror it back
        // into the queue, or the delete silently un-deletes itself.
        // The id is the file stem, so this skips it before any read
        // or rewrite; the stale-prune below removes its store row.
        if entry
            .path()
            .file_stem()
            .and_then(|stem| stem.to_str())
            .map(native_dismissed)
            .unwrap_or(false)
        {
            continue;
        }
        let content = match tokio::fs::read_to_string(entry.path()).await {
            Ok(content) => content,
            Err(_) => continue,
        };
        if let Ok(mut job) = serde_json::from_str::<Value>(&content) {
            let status = job.get("status").and_then(Value::as_str).unwrap_or("");
            let updated = job.get("updatedAt").and_then(Value::as_u64).unwrap_or(0);
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default().as_millis() as u64;
            // M-24: the companion refreshes live jobs every ten
            // seconds, but a stale heartbeat is only evidence of
            // silence, not proof the companion exited — a suspended
            // laptop, a loaded machine, or a companion paused >45 s
            // produces the same signal. The poll must not rewrite the
            // companion-owned file to `Interrupted` on silence alone:
            // that flip made the job handover-eligible while the
            // companion might still be writing the same target. Record
            // the silence desktop-side only, as a derived flag on the
            // mirrored row — the file's own status, detail, error and
            // timestamp stay exactly as the companion wrote them, and
            // the mirror below keeps the live state. Only the
            // companion itself may write `Interrupted` (its disconnect
            // path), and only that status authorises a handover; a
            // silent job is taken over only through the explicit
            // `handover_silent_native_download` command.
            if native_job_is_silent(status, updated, now) {
                if let Some(object) = job.as_object_mut() {
                    object.insert("companionSilent".to_string(), json!(true));
                }
            }
            jobs.push(job);
        }
    }
    jobs.sort_by_key(|job| std::cmp::Reverse(job.get("createdAt").and_then(Value::as_u64).unwrap_or(0)));
    // Slice 5: mirror browser-started jobs into the durable store, so
    // the database records every job, not just desktop ones. The native
    // host owns the state files — the store only mirrors them. Rows whose
    // state file was dismissed are pruned below (only when the file is
    // really gone; a corrupt-but-present file keeps its row) — except
    // M-23 tombstoned rows, whose resurrected file must not keep them.
    let native_ids: Vec<String> = jobs
        .iter()
        .filter_map(|job| job.get("id").and_then(Value::as_str).map(str::to_string))
        .collect();
    with_job_store(|store| mirror_native_records(store, &jobs));
    let mut stale: Vec<String> = Vec::new();
    if let Some(store) = JOB_STORE.get() {
        if let Ok(store) = store.lock() {
            for row in store.all() {
                if row.origin == JobOrigin::Native && !native_ids.contains(&row.id) {
                    stale.push(row.id.clone());
                }
            }
        }
    }
    for id in stale {
        // M-23: a tombstoned row is pruned even though its state file
        // is present — the file is a resurrected write of a job the
        // user dismissed, not a live job.
        if native_dismissed(&id)
            || !tokio::fs::try_exists(directory.join(format!("{id}.json")))
                .await
                .unwrap_or(true)
        {
            with_job_store(|store| {
                let _ = note_job_store("remove", store.remove(&id));
            });
        }
    }
    // F1: the native state files carry the browser session, but the
    // frontend must never see it — strip it here. (The mirror upsert
    // above already read it into the store, and the state files on disk
    // keep it.) `get_jobs` strips it the same way.
    for job in &mut jobs {
        if let Some(object) = job.as_object_mut() {
            object.remove("session");
        }
    }
    Ok(jobs)
}

/// Mirrors browser-started jobs from parsed native state files into the
/// durable store. Split out of `get_native_downloads` so the mirror pass
/// itself is unit-testable: the Tauri command owns the filesystem reads,
/// this owns the store writes.
fn mirror_native_records(store: &mut JobStore, jobs: &[Value]) {
    for job in jobs {
        if let Some(mut record) = native_value_to_record(job) {
            if let Some(existing) = store.get(&record.id) {
                if existing.origin == JobOrigin::Desktop {
                    continue;
                }
                // A live row's session carries over when the state file
                // has none (an unauthenticated job never had one) — but
                // never into a terminal row. A Failed job is terminal
                // too: its row must not re-inherit the session from its
                // live phase, or the bearer session sits in the store
                // past the job's lifetime. (`upsert` also strips it, so
                // this guard is the mirror's own half of the rule.)
                if record.session.is_none() && existing.session.is_some()
                    && !matches!(
                        record.state,
                        JobState::Completed | JobState::Failed | JobState::Cancelled
                    )
                {
                    record.session = existing.session.clone();
                }
            }
            let _ = note_job_store("upsert", store.upsert(record));
        }
    }
}

/// Converts one native-host state file (a JSON `Value`) into a job-store
/// row. The native host is the owner of these files; the store only
/// mirrors them, so unknown/missing fields fall back to safe defaults
/// instead of dropping the job.
fn native_value_to_record(job: &Value) -> Option<JobRecord> {
    let id = job.get("id")?.as_str()?.to_string();
    let kind = match job.get("kind").and_then(Value::as_str) {
        Some("hls") => JobKind::Hls,
        Some("dash") => JobKind::Dash,
        Some("ytdlp") => JobKind::YtDlp,
        _ => JobKind::Direct,
    };
    let state = match job.get("status").and_then(Value::as_str) {
        Some("Downloading") => JobState::Downloading,
        Some("Paused") => JobState::Paused,
        Some("Completed") => JobState::Completed,
        Some("Failed") => JobState::Failed,
        Some("Interrupted") => JobState::Interrupted,
        Some("Cancelled") => JobState::Cancelled,
        _ => JobState::Failed,
    };
    let target_path = job.get("targetPath").and_then(Value::as_str).map(str::to_string);
    let now = thunderload_engine::now_ms();
    // The browser session the host stored in the state file, if any.
    // Parsed and re-validated against the job URL; anything malformed
    // or for another origin is dropped (the download then proceeds
    // without it and an authenticated server fails visibly).
    let url = job.get("url").and_then(Value::as_str).unwrap_or("");
    let session = job.get("session")
        .and_then(|value| serde_json::from_value::<SessionHeaders>(value.clone()).ok())
        .filter(|session| session.validate(url).is_ok());
    Some(JobRecord {
        id,
        name: job.get("name").and_then(Value::as_str).unwrap_or("Browser download").to_string(),
        url: url.to_string(),
        kind,
        // Slice 6 fix (MAJOR): the host stores live in the state file,
        // and the mirror must carry it — otherwise a browser-started
        // live recording comes back as a VOD row and its target is not
        // protected from cancel/delete.
        live: job.get("live").and_then(Value::as_bool).unwrap_or(false),
        // Native state files carry no start-time connection count; a
        // handed-over job records its own when the dispatcher starts
        // it, so the mirror row stays unset until then.
        connections: None,
        origin: JobOrigin::Native,
        state,
        downloaded: job.get("downloaded").and_then(Value::as_u64).unwrap_or(0),
        total: job.get("total").and_then(Value::as_u64),
        percent: job.get("percent").and_then(Value::as_f64),
        segments_done: job.get("segmentsDone").and_then(Value::as_u64),
        segments_total: job.get("segmentsTotal").and_then(Value::as_u64),
        checkpoint_path: target_path
            .as_ref()
            .map(|target| partial_download_metadata_path(Path::new(target)).to_string_lossy().to_string()),
        target_path,
        representation_id: job.get("representationId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| job.get("formatSelector").and_then(Value::as_str).filter(|s| !s.is_empty()))
            .map(str::to_string),
        audio_representation_id: job.get("audioRepresentationId").and_then(Value::as_str).map(str::to_string),
        scheduled_at_ms: None,
        // Browser-started jobs never carry a recurring schedule;
        // recurrence is a desktop scheduler feature (M-11), so the
        // mirror row is one-shot like its scheduled_at_ms above.
        recurrence: None,
        recurrence_weekday: None,
        recurrence_end_ms: None,
        recurrence_max_retries: None,
        recurrence_retries: 0,
        session,
        detail: job.get("detail").and_then(Value::as_str).unwrap_or("Started from browser extension").to_string(),
        error: job.get("error").and_then(Value::as_str).map(str::to_string),
        created_at_ms: job.get("createdAt").and_then(Value::as_u64).unwrap_or(now),
        updated_at_ms: job.get("updatedAt").and_then(Value::as_u64).unwrap_or(now),
    })
}

/// All durable jobs (desktop + browser-started mirror), newest first.
/// The frontend seeds its queue from this on startup; browser-started
/// rows keep flowing through the `get_native_downloads` poll as well.
#[tauri::command]
async fn get_jobs() -> Vec<JobRecord> {
    // The session (browser cookies) is stripped here: it lives only in
    // jobs.json on the user's machine and in Rust memory, never in the
    // JS runtime.
    match JOB_STORE.get() {
        Some(store) => store.lock().map(|store| {
            store.all().iter().map(|row| {
                let mut row = row.clone();
                row.session = None;
                row
            }).collect()
        }).unwrap_or_default(),
        None => Vec::new(),
    }
}

/// The last job-store write failure, if any — the read path for the
/// in-memory record `note_job_store` keeps. The frontend can poll this
/// after a download (or on startup) and warn that history is not being
/// saved, instead of the failure staying invisible. `None` means no
/// write has failed since launch.
#[tauri::command]
async fn get_job_store_error() -> Option<JobStoreError> {
    last_job_store_error().lock().ok().and_then(|last| last.clone())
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
/// not know yet are inserted (migration for pre-Slice-5 history and for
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
    #[serde(default)]
    representation_id: Option<String>,
    #[serde(default)]
    audio_representation_id: Option<String>,
    #[serde(default)]
    detail: String,
    #[serde(default)]
    error: Option<String>,
    /// A live HLS recording (Slice 6 fix): carried so a live row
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
    /// Recurring schedule (M-11), carried like `live` so a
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
    // Recurring schedule (M-11): only a known word becomes a series,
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
    with_job_store(|store| {
        store_available = true;
        for job in jobs {
            if store.get(&job.id).is_some() {
                continue;
            }
            let id = job.id.clone();
            let record = sync_job_to_record(job);
            // A failed write must reach the caller: the old Ok(added)
            // counted only successes, so a refused upsert looked like a
            // row the store already knew and the job lived only in
            // memory. The write itself still never breaks a download —
            // this only reports it.
            if note_job_store("upsert", store.upsert(record)).is_ok() {
                added += 1;
            } else {
                failed.push(id);
            }
        }
    });
    if !store_available {
        return Err(
            "The job history is not available, so nothing was saved for the next startup.".into(),
        );
    }
    Ok(SyncJobsResult { added, failed })
}

/// Deletes one durable row (used when the user removes a job from the
/// queue). M-20: the row removal also deletes the row's stored resume
/// files. The frontend's remove path calls `cancel_download` first,
/// but if that call failed or was skipped the checkpoint and partial
/// would survive the row removal and the next startup's orphan import
/// would resurrect the job as brand-new. The delete is guarded the
/// same way a cancel's is: never a live recording's partial, never a
/// finished file (clearing finished jobs must keep the download),
/// never a path outside the download directory, and never while a
/// live task still owns the job. A companion-owned (native) row is
/// exempt only while its companion may still be writing —
/// Downloading, Paused or Failed; once the row is Interrupted or
/// Cancelled the companion is gone and the delete proceeds, so a dead
/// companion's orphaned files cannot survive the row removal and be
/// resurrected by the next startup's orphan import.
#[tauri::command]
async fn remove_job(job_id: String) -> Result<(), String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let completed = job_completed(&job_id) || job_store_completed(&job_id);
    // A companion-owned row's files belong to the native host, which
    // may still be writing to them in the browser with no desktop
    // control channel for `job_has_live_task` to see — never delete
    // them while the row is in a companion-live state;
    // `dismiss_native_download` is their removal path. Once the row
    // is Interrupted or Cancelled the companion is gone (the host
    // writes Interrupted on disconnect, or the user takes a silent
    // job over explicitly — a stale heartbeat alone never flips it),
    // so the M-20 delete proceeds. Dropping the row itself is fine
    // either way.
    if cancel_may_delete_target(job_is_live(&job_id), completed)
        && !job_has_live_task(&job_id)
        && !job_is_live_native(&job_id)
    {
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
        // failure — remove() reports Ok(false) for an unknown id, and
        // there is nothing to resurrect then.
        if note_job_store("remove", store.remove(&job_id)).is_err() {
            remove_failed = true;
        }
    });
    if !store_available {
        return Err("The job history is not available, so the job could not be removed.".into());
    }
    if remove_failed {
        return Err("The job could not be removed from the job history.".into());
    }
    Ok(())
}

/// Marks a queued job Cancelled in the store. Only queued rows change.
/// C2: once `start_job` has run the row is Downloading, not Queued —
/// cancelling it through here would leave a live task running while the
/// row says Cancelled, so a started job is REFUSED (Err) and must go
/// through `cancel_download` instead. A missing row is still Ok: the
/// frontend already flipped locally and there is nothing to refuse.
#[tauri::command]
async fn cancel_queued_job(job_id: String) -> Result<(), String> {
    if !valid_scheduler_job_id(&job_id) {
        return Err("Invalid job identifier.".into());
    }
    let mut refused = false;
    with_job_store(|store| {
        match store.get(&job_id).map(|job| job.state) {
            Some(JobState::Queued) => {
                let _ = note_job_store("update_state", store.update_state(&job_id, JobState::Cancelled, Some("Cancelled"), None));
            }
            Some(_) => refused = true,
            None => {}
        }
    });
    if refused {
        return Err("This download has already started — cancel it from the queue instead.".into());
    }
    Ok(())
}

/// Renames with a short retry for transient Windows sharing locks
/// (antivirus/indexer holding the destination). The destination is
/// removed ONLY after a rename has actually failed — and only once,
/// on the first attempt — so a persistently failing rename never
/// deletes the old file: the previous control file / mirror JSON
/// survives and the caller reports the error instead.
async fn rename_with_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    let mut last_err = None;
    for attempt in 0..8u64 {
        match tokio::fs::rename(from, to).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                last_err = Some(err);
                // Windows rename fails while the destination exists
                // under a sharing lock; clear it once so the retry
                // has a clean target. Never pre-delete: until this
                // point the old file is untouched.
                #[cfg(target_os = "windows")]
                if attempt == 0 && to.exists() {
                    let _ = tokio::fs::remove_file(to).await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
            }
        }
    }
    Err(last_err.unwrap_or_else(|| std::io::Error::new(std::io::ErrorKind::Other, "rename failed")))
}

/// Writes one control word (`pause`, `resume` or `cancel`) for a
/// browser-started job, atomically via tmp+rename, so the companion's
/// watcher picks it up within ~250 ms. Shared by `control_native_download`
/// and `dismiss_native_download`.
async fn write_native_control_file(directory: &std::path::Path, job_id: &str, action: &str) -> Result<(), String> {
    tokio::fs::create_dir_all(directory).await.map_err(|error| error.to_string())?;
    let command_path = directory.join(format!("{job_id}.control"));
    let temporary = directory.join(format!("{job_id}.{}.control.tmp", Uuid::new_v4()));
    tokio::fs::write(&temporary, action.as_bytes()).await.map_err(|error| error.to_string())?;
    if let Err(error) = rename_with_retry(&temporary, &command_path).await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(error.to_string());
    }
    Ok(())
}

#[tauri::command]
async fn control_native_download(job_id: String, action: String) -> Result<(), String> {
    if job_id.is_empty() || job_id.len() > 64
        || !job_id.chars().all(|character| character.is_ascii_alphanumeric() || character == '-') {
        return Err("Invalid browser download identifier.".into());
    }
    if !["pause", "resume", "cancel"].contains(&action.as_str()) {
        return Err("Unknown native download control action.".into());
    }
    let directory = default_download_dir().join(".native-jobs");
    let job_path = directory.join(format!("{job_id}.json"));
    let bytes = tokio::fs::read(&job_path).await
        .map_err(|_| "The browser download record is no longer available.".to_string())?;
    let job: Value = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    let status = job.get("status").and_then(Value::as_str).unwrap_or("");
    let allowed = match action.as_str() {
        "pause" => status == "Downloading",
        "resume" => status == "Paused" || status == "Failed",
        "cancel" => status == "Downloading" || status == "Paused" || status == "Failed",
        _ => false,
    };
    if !allowed {
        return Err(format!("Cannot {action} a browser download while it is {status}."));
    }

    write_native_control_file(&directory, &job_id, &action).await?;
    Ok(())
}

/// How long a dismiss (and a silent takeover) waits for the companion
/// to answer a control file, and how often it re-reads the state file
/// while waiting. The companion picks a control file up within ~250 ms
/// (its own watcher interval), so 5 s is generous. A companion that
/// answered recently and never confirms within the wait is plainly
/// alive and did not stop in time — the dismiss fails instead and the
/// job stays in the queue for a retry. A companion silent for over
/// 45 s that never confirms is a different case (M-24): the files may
/// go, but only with the control left on disk as a standing order.
const NATIVE_DISMISS_WAIT: Duration = Duration::from_secs(5);
const NATIVE_DISMISS_POLL: Duration = Duration::from_millis(100);

/// A heartbeat older than this means the companion has gone silent —
/// not that it is gone (M-24: silence is only evidence the companion
/// has not heartbeated). The poll, the dismiss, and the silent
/// takeover all read this one constant so the paths cannot drift
/// apart.
const NATIVE_COMPANION_STALE_AFTER: Duration = Duration::from_secs(45);

/// Native jobs the user dismissed, by bare id. A dismiss records its
/// id here BEFORE deleting the state file: a companion state save
/// already in flight can land after the delete and recreate
/// `{id}.json` — without this set the next `get_native_downloads`
/// poll would mirror the job straight back into the queue, a delete
/// that silently un-deletes. The poll skips tombstoned ids and prunes
/// their store rows, so a resurrected file is inert on disk and never
/// shown again. Entries live for the app session (like
/// `COMPLETED_JOBS`); a restart re-mirrors a resurrected file once,
/// and the next dismiss re-records it.
static DISMISSED_NATIVE_IDS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn dismissed_native_ids() -> &'static Mutex<HashSet<String>> {
    DISMISSED_NATIVE_IDS.get_or_init(|| Mutex::new(HashSet::new()))
}

fn mark_native_dismissed(job_id: &str) {
    if let Ok(mut ids) = dismissed_native_ids().lock() {
        ids.insert(job_id.to_string());
    }
}

fn unmark_native_dismissed(job_id: &str) {
    if let Ok(mut ids) = dismissed_native_ids().lock() {
        ids.remove(job_id);
    }
}

fn native_dismissed(job_id: &str) -> bool {
    dismissed_native_ids().lock().map(|ids| ids.contains(job_id)).unwrap_or(false)
}

/// Whether a live native job's heartbeat is stale enough to treat its
/// companion as silent. Silence is not proof the companion is gone
/// (M-24) — only that it has not heartbeated for over
/// `NATIVE_COMPANION_STALE_AFTER`. No `updatedAt` at all counts as
/// fresh — the job was only just written — and a clock that puts `now`
/// before the heartbeat never counts as stale.
fn native_heartbeat_stale(updated_at_ms: u64, now_ms: u64) -> bool {
    updated_at_ms > 0
        && now_ms.saturating_sub(updated_at_ms) > NATIVE_COMPANION_STALE_AFTER.as_millis() as u64
}

/// Whether a live native job has gone quiet long enough to suspect its
/// companion, from the facts the poll already has. Only live statuses
/// (`Downloading`, `Paused`, `Failed`) can be silent: a terminal
/// status needs no heartbeat, so however old its timestamp is, it is
/// not silence. Pure so the rule is unit-testable without the desktop
/// app: the poll annotates the mirrored row from this, and never
/// touches the companion's file on its say-so.
fn native_job_is_silent(status: &str, updated_at_ms: u64, now_ms: u64) -> bool {
    ["Downloading", "Paused", "Failed"].contains(&status)
        && native_heartbeat_stale(updated_at_ms, now_ms)
}

/// What a dismiss may do with the companion's files, decided from the
/// facts the command has already established. `DeleteFiles` means the
/// companion confirmed the cancel, or never owned the job — so no later
/// companion save can resurrect it. `DeleteFilesLeaveCancel` means the
/// companion was told to cancel but never confirmed, and its heartbeat
/// has been silent for over 45 s: the files may go, but the cancel
/// control file stays on disk as a standing order, so a companion that
/// wakes later reads it and stops instead of carrying on with a job
/// the user dismissed. `KeepFiles` means the job stays exactly as it
/// is and the message tells the user why, so the dismiss can be
/// retried instead of silently un-deleting itself. Pure so the rule is
/// unit-testable without the desktop app: the command establishes the
/// four inputs and acts on the outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NativeDismissDecision {
    DeleteFiles,
    DeleteFilesLeaveCancel,
    KeepFiles(&'static str),
}

fn native_dismiss_decision(
    status: Option<&str>,
    heartbeat_stale: bool,
    control_write_ok: bool,
    confirmed_cancelled: bool,
) -> NativeDismissDecision {
    // No live owner — no state file, or a terminal status — means
    // nothing can resurrect the job, so the files may go whatever the
    // other inputs say.
    let live = matches!(status, Some("Downloading") | Some("Paused") | Some("Failed"));
    if !live {
        return NativeDismissDecision::DeleteFiles;
    }
    // The companion confirmed the cancel: it stopped and removed the
    // partial, so the files may go.
    if confirmed_cancelled {
        return NativeDismissDecision::DeleteFiles;
    }
    // The companion was never told to stop — nothing was sent, so
    // deleting would leave a live companion writing with no standing
    // order. Keep every file.
    if !control_write_ok {
        return NativeDismissDecision::KeepFiles(
            "Could not tell the browser companion to stop this download, so it was not dismissed. Try again.",
        );
    }
    // M-24: told, but no confirmation. A stale heartbeat is only
    // evidence of silence, not proof the companion is gone — so the
    // files may go only with the cancel left on disk as a standing
    // order (see `DeleteFilesLeaveCancel`). A companion that answered
    // recently is plainly alive and did not stop in time: keep the
    // files for a retry.
    if heartbeat_stale {
        return NativeDismissDecision::DeleteFilesLeaveCancel;
    }
    NativeDismissDecision::KeepFiles(
        "The browser download did not stop in time — it is still running, so it was not dismissed. Try again.",
    )
}

#[tauri::command]
async fn dismiss_native_download(job_id: String) -> Result<(), String> {
    if job_id.is_empty() || job_id.len() > 64
        || !job_id.chars().all(|character| character.is_ascii_alphanumeric() || character == '-') {
        return Err("Invalid browser download identifier.".into());
    }
    let directory = default_download_dir().join(".native-jobs");
    let job_path = directory.join(format!("{job_id}.json"));
    // D10 (M-23): if the companion may still own this job (Downloading/
    // Paused/Failed), its task is alive — possibly waiting in its
    // pause/retry loop, heartbeating the state file every ten seconds.
    // Ask it to cancel through the control file and wait until it
    // records Cancelled before deleting the state file; deleting first
    // would let the companion's next state save resurrect the job in
    // the desktop queue. The control write is CHECKED now, not
    // ignored: if the companion was never told to stop, nothing is
    // deleted. And if the companion never confirms within
    // `NATIVE_DISMISS_WAIT`, the dismiss FAILS and every file stays —
    // the job stays in the queue for a retry instead of silently
    // un-deleting itself. M-24: a heartbeat stale for more than 45
    // seconds is only evidence of silence, not proof the companion is
    // gone, so a stale live job goes through the same cancel handshake
    // instead of skipping it — the files go only if the cancel was
    // told and the companion stayed silent through the wait, and then
    // the cancel control file stays on disk as a standing order, so a
    // companion that wakes later reads it and stops. Interrupted/
    // Completed/Cancelled jobs have no live owner and their files are
    // deleted immediately.
    let mut decision = NativeDismissDecision::DeleteFiles;
    if let Ok(bytes) = tokio::fs::read(&job_path).await {
        if let Ok(job) = serde_json::from_slice::<Value>(&bytes) {
            let status = job.get("status").and_then(Value::as_str);
            let updated = job.get("updatedAt").and_then(Value::as_u64).unwrap_or(0);
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default().as_millis() as u64;
            let stale = native_heartbeat_stale(updated, now);
            if matches!(status, Some("Downloading") | Some("Paused") | Some("Failed")) {
                // The companion may still own this job — live or only
                // silent (M-24) — so it must be told, and it must
                // confirm. A failed control write is logged and ends
                // the cancel attempt here — the wait below only runs
                // when the companion was actually told.
                let control_write_ok = match write_native_control_file(&directory, &job_id, "cancel").await {
                    Ok(()) => true,
                    Err(error) => {
                        eprintln!("ThunderLoad dismiss: could not write cancel control for {job_id}: {error}");
                        false
                    }
                };
                let mut confirmed = false;
                if control_write_ok {
                    let deadline = Instant::now() + NATIVE_DISMISS_WAIT;
                    loop {
                        let cancelled = tokio::fs::read(&job_path).await.ok()
                            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                            .and_then(|job| job.get("status").and_then(Value::as_str).map(str::to_string))
                            .map(|status| status == "Cancelled")
                            .unwrap_or(false);
                        if cancelled {
                            confirmed = true;
                            break;
                        }
                        if Instant::now() >= deadline { break; }
                        tokio::time::sleep(NATIVE_DISMISS_POLL).await;
                    }
                }
                decision = native_dismiss_decision(status, stale, control_write_ok, confirmed);
            }
        }
    }
    match decision {
        NativeDismissDecision::KeepFiles(message) => Err(message.to_string()),
        decision => {
            // Record the dismissal BEFORE deleting: a companion state
            // save already in flight can recreate the file after the
            // delete, and the poll must not mirror it back.
            mark_native_dismissed(&job_id);
            // M-24: a stale companion that never confirmed the cancel
            // keeps its standing order — the control file stays on
            // disk, so a companion that wakes later reads it and stops
            // instead of carrying on with a dismissed job.
            let leave_control = matches!(decision, NativeDismissDecision::DeleteFilesLeaveCancel);
            let mut paths = vec![
                directory.join(format!("{job_id}.json")),
                directory.join(format!("{job_id}.control.tmp")),
            ];
            if !leave_control {
                paths.push(directory.join(format!("{job_id}.control")));
            }
            for path in paths {
                match tokio::fs::remove_file(path).await {
                    Ok(()) => {},
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
                    Err(error) => {
                        // The delete failed, so the job is not really
                        // dismissed: lift the tombstone, or the poll
                        // would hide a job whose state file is still
                        // there and the user could never dismiss it.
                        unmark_native_dismissed(&job_id);
                        return Err(error.to_string());
                    }
                }
            }
            Ok(())
        }
    }
}

/// Hands an interrupted native-host download over to the desktop engine:
/// flips its durable JOB_STORE origin to `JobOrigin::Desktop` BEFORE
/// deleting `.native-jobs/{bare_id}.json`, so the row survives while the
/// file still exists.
///
/// Only a job whose state file says `Interrupted` may be handed over:
/// that status is the proof the companion no longer owns the job — the
/// host itself writes it when it exits (its disconnect path). The poll
/// never writes it (M-24): a heartbeat stale for over 45 s is only
/// evidence of silence, so a merely-silent job stays live and is
/// refused here; taking one over needs the explicit
/// `handover_silent_native_download` command. A live companion
/// (`Downloading`, `Paused`, `Failed`, or any other non-terminal
/// status) still owns the job, and an unknown id has no state file at
/// all — both are refused before anything is touched, so a refused
/// handover never deletes the state or control files and never reports
/// success. The frontend already gates handover to `Interrupted` rows;
/// this is the backend enforcing the same rule as the last line of
/// defence.
///
/// Ordering note: flipping the row before deleting the file does NOT
/// guarantee no fresh `Native` row ever appears under the bare id. A
/// poll that read the state file before the delete can still mirror a
/// `Native` row afterwards — in particular when the caller passed the
/// `native-`-prefixed id, the flip stores the desktop row under the
/// prefixed id and removes the old bare row, so the poll's mirror finds
/// no desktop row to skip and re-inserts a bare `Native` row. The
/// handover therefore sweeps a `Native`-origin row under the bare id
/// away after deleting the files (only while the state file is still
/// gone, and only a `Native` row — the handed-over `Desktop` row is
/// never touched). Native ids are UUIDs that are never reused, so that
/// row can only be the stale mirror of this job, not a new download.
/// A poll already mid-flight at that exact moment can still re-insert
/// one afterwards; the next poll prunes it because the file is gone,
/// so the duplicate is transient at worst.
/// Finishes a native handover once the caller has established the
/// companion no longer owns the job: flips the durable store row to
/// `JobOrigin::Desktop` BEFORE deleting the companion files, then
/// sweeps a stale `Native` mirror row — the ordering
/// `handover_native_download` has always used (see its doc comment for
/// why the flip comes first and why the sweep exists). `leave_control`
/// keeps `{bare_id}.control` on disk: the silent takeover uses it for
/// a pause order the companion has not confirmed yet, so a companion
/// that wakes later reads it and parks instead of writing the target
/// again.
async fn complete_native_handover(
    job_id: &str,
    bare_id: &str,
    directory: &Path,
    leave_control: bool,
) -> Result<(), String> {
    let job_path = directory.join(format!("{bare_id}.json"));
    with_job_store(|store| {
        if let Some(mut record) = store.get(job_id).or_else(|| store.get(bare_id)).cloned() {
            let old_id = record.id.clone();
            record.id = job_id.to_string();
            record.origin = JobOrigin::Desktop;
            record.state = JobState::Queued;
            record.detail = "Recovering browser checkpoint in desktop engine".to_string();
            record.error = None;
            // The record is cloned as-is, so its stored browser session
            // survives the flip — an authenticated resume needs it.
            // The old row is removed only after the re-identified row
            // is safely stored: if the save fails, the original row
            // must survive, or the download is lost with no record.
            if note_job_store("upsert", store.upsert(record)).is_ok() && old_id != job_id {
                let _ = note_job_store("remove", store.remove(&old_id));
            }
        }
    });
    let mut paths = vec![
        job_path.clone(),
        directory.join(format!("{bare_id}.control.tmp")),
    ];
    if !leave_control {
        paths.push(directory.join(format!("{bare_id}.control")));
    }
    for path in paths {
        match tokio::fs::remove_file(path).await {
            Ok(()) => {},
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
            Err(error) => return Err(error.to_string()),
        }
    }
    // B-01: sweep a stale `Native` mirror row under the bare id that a
    // concurrent poll re-inserted after the flip removed the old row
    // (see the ordering note on `handover_native_download`). Only while
    // the state file is still gone, and only a `Native`-origin row —
    // the handed-over `Desktop` row under this id (bare-id caller) or
    // under the prefixed id is never touched.
    if !tokio::fs::try_exists(&job_path).await.unwrap_or(true) {
        with_job_store(|store| {
            if store.get(bare_id).map(|record| record.origin == JobOrigin::Native).unwrap_or(false) {
                let _ = note_job_store("remove", store.remove(bare_id));
            }
        });
    }
    Ok(())
}

#[tauri::command]
async fn handover_native_download(job_id: String) -> Result<(), String> {
    let bare_id = job_id.strip_prefix("native-").unwrap_or(&job_id);
    if bare_id.is_empty() || bare_id.len() > 64
        || !bare_id.chars().all(|character| character.is_ascii_alphanumeric() || character == '-') {
        return Err("Invalid browser download identifier.".into());
    }
    let directory = default_download_dir().join(".native-jobs");
    let job_path = directory.join(format!("{bare_id}.json"));
    // B-01: the state file is the only proof of who owns this job, so
    // read it FIRST. A missing or unparseable file, a live status, or a
    // terminal-but-finished status all refuse here — before the store
    // is touched and before any file is deleted.
    let status = tokio::fs::read(&job_path).await.ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|job| job.get("status").and_then(Value::as_str).map(str::to_string));
    thunderload_engine::native_handover_decision(status.as_deref()).map_err(str::to_string)?;
    complete_native_handover(&job_id, bare_id, &directory, false).await
}

/// The `status` and `updatedAt` of a native state file: `(status,
/// updated_at_ms)`, or `(None, 0)` when the file is missing,
/// unparseable, or carries no usable status.
async fn read_native_job_state(job_path: &Path) -> (Option<String>, u64) {
    let job = tokio::fs::read(job_path).await.ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
    match job {
        Some(job) => (
            job.get("status").and_then(Value::as_str).map(str::to_string),
            job.get("updatedAt").and_then(Value::as_u64).unwrap_or(0),
        ),
        None => (None, 0),
    }
}

/// Whether a silent native job may be taken over on the user's explicit
/// say-so, decided from the facts the command has already established.
/// `Proceed` means the job is live but its companion has been silent
/// for over 45 s — the user, who knows whether the browser closed or
/// crashed, is the one making the call, not the desktop guessing from
/// silence. `Refuse` means the companion may still own the job, or
/// there is nothing to take over. Pure so the rule is unit-testable
/// without the desktop app.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NativeSilentHandoverDecision {
    Proceed,
    Refuse(&'static str),
}

fn native_silent_handover_decision(
    status: Option<&str>,
    heartbeat_stale: bool,
) -> NativeSilentHandoverDecision {
    let live = matches!(status, Some("Downloading") | Some("Paused") | Some("Failed"));
    if !live {
        return NativeSilentHandoverDecision::Refuse(match status {
            Some("Interrupted") => "The browser download already stopped, so use the ordinary handover for it.",
            Some("Completed") => "The browser download is already completed, so there is nothing to hand over.",
            Some("Cancelled") => "The browser download was cancelled in the browser, so there is nothing to hand over.",
            _ => "The browser download is unknown — no browser state was found for this download.",
        });
    }
    // A live job whose companion answered recently is plainly still
    // owned: silence has not even begun, so no explicit takeover may
    // touch it.
    if !heartbeat_stale {
        return NativeSilentHandoverDecision::Refuse(
            "The browser companion answered recently, so it still owns this download.",
        );
    }
    NativeSilentHandoverDecision::Proceed
}

/// Takes over a browser download whose companion has gone silent, on
/// the user's explicit say-so — the M-24 path for a job the ordinary
/// handover must refuse. Silence alone never authorises this: the
/// state file must show a live status (`Downloading`, `Paused`,
/// `Failed`) with a heartbeat stale for over 45 s, and the user is the
/// one deciding the companion is gone (they know whether the browser
/// closed or crashed), not the desktop guessing from silence.
///
/// A `Downloading` job may still be writing the target, so the
/// companion is first asked to pause through the control file and the
/// command waits up to `NATIVE_DISMISS_WAIT` for it to record
/// `Paused` — a running companion answers within ~250 ms (its own
/// watcher interval). If it confirms, it has stopped writing and the
/// takeover proceeds. If it never answers, the takeover still proceeds
/// on the user's explicit say-so, but the pause control file is LEFT
/// on disk as a standing order: a companion that wakes later (a
/// suspended laptop, not a dead one) reads it before it writes again
/// and parks instead. `Paused`/`Failed` jobs are already parked and
/// write nothing, so no pause is needed for them. If the state file
/// changes to anything else while waiting (the companion cancelled,
/// finished, or marked it `Interrupted` itself), the takeover is
/// refused and nothing is touched.
///
/// Residual risk, stated plainly: a companion suspended at the moment
/// of takeover wakes with its in-memory job intact. The standing pause
/// order stops it writing, but if something later sends it a `resume`
/// for this id (the browser extension still lists the job), it would
/// resume writing the same target the desktop engine is now writing.
/// Only the user's explicit takeover of a silent job opens that
/// window; the ordinary handover (companion-written `Interrupted`)
/// never does.
#[tauri::command]
async fn handover_silent_native_download(job_id: String) -> Result<(), String> {
    let bare_id = job_id.strip_prefix("native-").unwrap_or(&job_id);
    if bare_id.is_empty() || bare_id.len() > 64
        || !bare_id.chars().all(|character| character.is_ascii_alphanumeric() || character == '-') {
        return Err("Invalid browser download identifier.".into());
    }
    let directory = default_download_dir().join(".native-jobs");
    let job_path = directory.join(format!("{bare_id}.json"));
    // The state file is the only proof of who owns this job, so read
    // it FIRST — before the store is touched and before any file is
    // deleted.
    let (status, updated) = read_native_job_state(&job_path).await;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default().as_millis() as u64;
    let stale = native_heartbeat_stale(updated, now);
    match native_silent_handover_decision(status.as_deref(), stale) {
        NativeSilentHandoverDecision::Proceed => {}
        NativeSilentHandoverDecision::Refuse(message) => return Err(message.to_string()),
    }
    let status = status.as_deref().unwrap_or("");
    // A Downloading job may still be writing the target: ask the
    // companion to pause and wait for it to record Paused. The control
    // write is fail-closed — if the companion cannot even be told to
    // pause, nothing is taken over.
    let mut pause_confirmed = false;
    if status == "Downloading" {
        write_native_control_file(&directory, bare_id, "pause").await.map_err(|error| {
            format!("Could not tell the browser companion to pause this download: {error}. Nothing was taken over.")
        })?;
        let deadline = Instant::now() + NATIVE_DISMISS_WAIT;
        loop {
            let (current, _) = read_native_job_state(&job_path).await;
            match current.as_deref() {
                Some("Paused") => {
                    pause_confirmed = true;
                    break;
                }
                Some("Downloading") => {
                    if Instant::now() >= deadline {
                        break;
                    }
                    tokio::time::sleep(NATIVE_DISMISS_POLL).await;
                }
                Some(other) => {
                    return Err(format!(
                        "The browser download changed while it was being taken over (now {other}), so nothing was taken over."
                    ));
                }
                None => {
                    return Err("The browser download record is no longer available, so nothing was taken over.".to_string());
                }
            }
        }
    }
    // The companion is silent and (for a Downloading job) either
    // confirmed the pause or ignored it through the whole wait. The
    // user explicitly asked for this takeover, so proceed — but if the
    // pause was never confirmed, leave the pause control file on disk
    // as a standing order, and tombstone the id either way, so a
    // companion that wakes later and recreates the state file never
    // mirrors the job back into the queue.
    mark_native_dismissed(bare_id);
    let leave_control = status == "Downloading" && !pause_confirmed;
    if let Err(error) = complete_native_handover(&job_id, bare_id, &directory, leave_control).await
    {
        // The takeover failed partway — the tombstone would hide a job
        // whose state file is still there, so lift it.
        unmark_native_dismissed(bare_id);
        return Err(error);
    }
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
// same progress events, same pause/cancel. The old native host path
// is untouched and keeps working in parallel.

static LINK_HANDLE: OnceLock<LinkHandle> = OnceLock::new();
static LINK_ERROR: OnceLock<String> = OnceLock::new();
static PENDING_PAIRINGS: OnceLock<Mutex<HashMap<String, oneshot::Sender<bool>>>> =
    OnceLock::new();

fn pending_pairings() -> &'static Mutex<HashMap<String, oneshot::Sender<bool>>> {
    PENDING_PAIRINGS.get_or_init(|| Mutex::new(HashMap::new()))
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

/// Builds the browser session for one link request, mirroring the
/// native host: the top-level referer wins, the bundle is validated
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

/// The yt-dlp format selector for a link download, with the same
/// M-34 collapse the native host applies: a given formatSelector
/// passes through untouched (the fallback chain depends on it), an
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
                    pending.insert(id.clone(), sender);
                }
                Err(_) => return false,
            }
            let _guard = PairingPromptGuard { id: id.clone(), app: app.clone() };
            let _ = app.emit(
                "link-pairing-request",
                json!({
                    "id": id,
                    "browser": request.browser,
                    "extensionVersion": request.extension_version,
                }),
            );
            // Bring the window forward: a pairing prompt nobody
            // sees would just time out in the extension.
            if let Some(window) = app.get_webview_window("main") {
                let _ = window.show();
                let _ = window.set_focus();
            }
            receiver.await.unwrap_or(false)
        })
    }

    fn inspect(&self, request: InspectRequest) -> LinkFuture<'_, Result<Value, String>> {
        Box::pin(async move {
            let InspectRequest { kind, url, referer, generic, session } = request;
            let session = link_session(session, &url, referer);
            if kind == "video" {
                let variants = inspect_video(&url, session.as_ref())
                    .await
                    .map_err(|error| error_text(&error))?;
                Ok(json!({ "variants": variants }))
            } else {
                match inspect_page_with(&url, session.as_ref(), generic).await {
                    Ok(inspected) => Ok(json!({
                        "title": inspected.title,
                        "variants": inspected.variants,
                        "generic": inspected.generic,
                    })),
                    Err(error) => {
                        if let Some(missing) = error.downcast_ref::<ToolsMissing>() {
                            let tools: Vec<&str> =
                                missing.tools.iter().map(|tool| tool.id()).collect();
                            Ok(json!({
                                "title": null,
                                "variants": [],
                                "generic": generic,
                                "toolsMissing": tools,
                            }))
                        } else {
                            Err(error_text(&error))
                        }
                    }
                }
            }
        })
    }

    fn start_download(
        &self,
        request: DownloadRequest,
    ) -> LinkFuture<'_, Result<String, String>> {
        let app = self.app.clone();
        Box::pin(async move {
            let kind = request.kind.clone();
            let url = request.target_url().to_string();
            let session = link_session(request.session.clone(), &url, request.referer.clone());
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
            // Store the browser session on the row before starting:
            // start_job preserves an existing row's session and the
            // start commands load it back through job_session, the
            // same handoff a desktop resume of a browser job uses.
            let stored_session_row = session.is_some();
            if let Some(session) = session {
                let job_kind = match kind.as_str() {
                    "hls" => JobKind::Hls,
                    "dash" => JobKind::Dash,
                    "ytdlp" => JobKind::YtDlp,
                    _ => JobKind::Direct,
                };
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
            // Computed before the start so the frontend row can
            // carry it as its representationId: a UI resume re-runs
            // the identical selector chain.
            let selector = link_format_selector(
                request.format_selector.clone(),
                request.representation_id.clone(),
                request.audio_representation_id.clone(),
            );
            let started = match kind.as_str() {
                "hls" => {
                    start_hls_download(
                        job_id.clone(),
                        url.clone(),
                        request.representation_id.clone(),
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
                    // it Failed, which also clears the session.
                    if stored_session_row {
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
                    return Err(error);
                }
            };
            // The frontend owns the queue table; tell it a job it
            // did not start itself now exists so progress events
            // have a row to land on. The row carries the target and
            // representation ids so a later UI pause/resume/cancel
            // behaves exactly like a desktop-started job.
            let representation_id = if kind == "ytdlp" {
                Some(selector)
            } else {
                request.representation_id.clone()
            };
            let _ = app.emit(
                "link-job-started",
                json!({
                    "jobId": job_id,
                    "name": safe_filename(&filename, default_name),
                    "url": url,
                    "kind": kind,
                    "targetPath": target_path,
                    "representationId": representation_id,
                    "audioRepresentationId": request.audio_representation_id.clone(),
                    "connections": connections,
                }),
            );
            Ok(job_id)
        })
    }

    fn list_jobs(&self) -> LinkFuture<'_, Value> {
        Box::pin(async move {
            // Same rows get_jobs returns, session stripped: cookies
            // never leave the Rust side, not even to a paired
            // extension.
            let rows = match JOB_STORE.get() {
                Some(store) => store
                    .lock()
                    .map(|store| {
                        store
                            .all()
                            .iter()
                            .map(|row| {
                                let mut row = row.clone();
                                row.session = None;
                                row
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            serde_json::to_value(rows).unwrap_or_else(|_| json!([]))
        })
    }

    fn control_job(
        &self,
        job_id: String,
        action: JobAction,
    ) -> LinkFuture<'_, Result<(), String>> {
        let app = self.app.clone();
        Box::pin(async move {
            match action {
                JobAction::Pause => pause_download(job_id).await,
                JobAction::Cancel => {
                    let target = job_target_path(&job_id)
                        .map(|path| path.to_string_lossy().to_string())
                        .unwrap_or_default();
                    cancel_download(job_id, target, app).await
                }
                JobAction::Resume => resume_link_job(&job_id, app).await,
            }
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
            .ok_or_else(|| "Job history is unavailable".to_string())?;
        let store = store
            .lock()
            .map_err(|_| "Job history is unavailable".to_string())?;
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
    let connections = record
        .connections
        .unwrap_or(DEFAULT_RESUMABLE_CONNECTIONS)
        .clamp(1, 16);
    let target_path = record.target_path.clone();
    match record.kind {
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
            .await?;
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
            .await?;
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
            .await?;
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
            .await?;
        }
    }
    // Tell the frontend the job is running again: without this the
    // row keeps saying Paused while the backend downloads, and a UI
    // resume would queue a second start the backend refuses.
    let kind = match record.kind {
        JobKind::Direct => "direct",
        JobKind::Hls => "hls",
        JobKind::Dash => "dash",
        JobKind::YtDlp => "ytdlp",
    };
    let _ = app.emit(
        "link-job-started",
        json!({
            "jobId": job_id,
            "name": record.name,
            "url": record.url,
            "kind": kind,
            "targetPath": record.target_path,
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
        .remove(&id);
    match sender {
        Some(sender) => sender
            .send(allow)
            .map_err(|_| "That pairing request already ended".to_string()),
        None => Err("That pairing request already ended".to_string()),
    }
}

/// Slice 3: the thunderload:// protocol. The installer registers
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

fn main() {
    let app = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        // C7: one running instance. A second launch (scheduled wake,
        // double-clicked installer shortcut, file association) hands
        // off to the instance already running instead of opening a
        // second window with its own queue — the running window is
        // shown and focused.
        .plugin(tauri_plugin_single_instance::init(|app, argv, _cwd| {
            // Slice 3: a thunderload://open launch lands here
            // when the app is already running; it focuses this
            // instance and never starts a second window or link
            // server. Unknown protocol paths are ignored.
            if protocol_launch_focuses(&argv) {
                bring_main_window_forward(app);
            }
        }))
        .setup(|app| {
            if let Ok(config_dir) = app.path().app_config_dir() {
                if let Ok(value) = std::fs::read_to_string(config_dir.join("ffmpeg.path")) {
                    let value = value.trim();
                    if !value.is_empty() { thunderload_engine::set_ffmpeg_override(Some(PathBuf::from(value))); }
                }
                if let Ok(value) = std::fs::read_to_string(config_dir.join("speed-limit.bytes")) {
                    if let Ok(limit) = value.trim().parse::<u64>() { rate_limiter().set_limit(limit); }
                }
            }
            // Slice 5: open the durable job database in the app-data
            // directory (never next to the downloads). Jobs that were
            // Downloading when the app last exited become Interrupted and
            // resumable; checkpoint files with no row are imported as
            // Interrupted jobs. A failure here only loses durability for
            // this run — the frontend's local history still covers the UI.
            // M-22: an unavailable app-data directory used to leave the
            // store unset with no trace at all, so every later
            // `with_job_store` write vanished silently. Log it once here
            // instead of on every call.
            match app.path().app_data_dir() {
                Ok(data_dir) => {
                    let _ = std::fs::create_dir_all(&data_dir);
                    let (mut store, note) = JobStore::load(&data_dir.join(store_file_name()), Duration::from_secs(5));
                    if let Some(note) = note {
                        eprintln!("ThunderLoad job store: {note}");
                    }
                    match store.mark_interrupted_on_startup() {
                        Ok(0) => {}
                        Ok(count) => eprintln!("ThunderLoad job store: {count} interrupted download(s) recovered"),
                        Err(error) => eprintln!("ThunderLoad job store: could not mark interrupted jobs: {error}"),
                    }
                    // M-11: recurring series whose occurrence finished
                    // while the app was closed go back to the queue for
                    // their next run (and series that ended meanwhile
                    // lose their schedule). Heals the gap where the app
                    // closed between an occurrence finishing and the
                    // frontend re-queueing it.
                    match store.requeue_finished_recurring() {
                        Ok(0) => {}
                        Ok(count) => eprintln!("ThunderLoad job store: {count} recurring download(s) re-queued for their next run"),
                        Err(error) => eprintln!("ThunderLoad job store: could not re-queue recurring jobs: {error}"),
                    }
                    match store.import_orphans(&default_download_dir()) {
                        Ok(imported) if !imported.is_empty() => {
                            eprintln!("ThunderLoad job store: imported {} orphaned checkpoint(s)", imported.len())
                        }
                        Ok(_) => {}
                        Err(error) => eprintln!("ThunderLoad job store: orphan import failed: {error}"),
                    }
                    let _ = JOB_STORE.set(Mutex::new(store));
                }
                Err(error) => eprintln!(
                    "ThunderLoad job store: app data directory unavailable, running without durable job history: {error}"
                ),
            }
            // ThunderLink: the local server the browser extension
            // connects to directly (127.0.0.1 only, pairing token).
            // A bind failure (port already taken) is recorded for
            // Settings instead of crashing the app; the old native
            // host path keeps working either way.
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
        .invoke_handler(tauri::generate_handler![inspect_video_url, grab_page_media, crawl_site_media, start_download, pause_download, cancel_download, set_speed_limit, schedule_app_wake, cancel_app_wake, advance_schedule, note_schedule_failure, requeue_recurring_job, start_hls_download, start_hls_live_download, download_subtitles, start_dash_download, inspect_ytdlp_url, start_ytdlp_download, get_ytdlp_tools_status, ensure_ytdlp_tool, check_ytdlp_update, open_ytdlp_release_page, open_tools_folder, get_ffmpeg_path, set_ffmpeg_path, get_native_downloads, control_native_download, dismiss_native_download, handover_native_download, handover_silent_native_download, register_native_host, check_native_host, discover_native_host_ids, unregister_native_host, open_download_folder, save_extension_file, get_jobs, get_job_store_error, job_is_saved, sync_jobs, remove_job, cancel_queued_job, get_link_status, revoke_link_browser, link_pairing_decision])
        .build(tauri::generate_context!())
        .expect("error while running ThunderLoad desktop app");
    app.run(|_app_handle, _event| {
        // Slice 3, macOS: protocol URLs arrive as an Opened
        // event, not as a launch argument. Only the bare and
        // open URLs bring the window forward; anything else is
        // ignored, exactly as on Windows and Linux.
        #[cfg(target_os = "macos")]
        if let tauri::RunEvent::Opened { urls } = _event {
            if urls.iter().any(|url| is_open_protocol_url(url.as_str())) {
                bring_main_window_forward(_app_handle);
            }
        }
    });
}

#[cfg(test)]
mod protocol_tests {
    use super::{is_open_protocol_url, is_protocol_url, protocol_launch_focuses};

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
mod native_host_tests {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use super::discovery_manifests_unix;
    use super::{
        chrome_extension_origin, chrome_key_origin_must_stay, chromium_id_from_origin,
        describe_host_install_error, discover_native_host_ids_from, install_native_host_binary,
        is_chrome_key_browser, manifest_allowed_extensions, manifest_allowed_origins,
        manifest_extension_ids, manifest_host_path, merged_chrome_key_origins,
        native_browser_family, native_host_binary_name, native_host_content_hash,
        native_host_locked_message, native_host_manifest, native_host_manifest_chromium,
        native_host_manifest_matches_expected, previous_extension_id_to_prune, push_discovered,
        remove_chrome_key_origin, validate_native_extension_id, ConnectedBrowser,
        DiscoveredNativeHost, DiscoveryManifest, NativeBrowserFamily,
    };
    use serde_json::json;
    use std::path::Path;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    use std::path::PathBuf;

    #[test]
    fn browser_family_maps_chromium_and_firefox() {
        assert_eq!(
            native_browser_family("chrome"),
            Some(NativeBrowserFamily::Chromium)
        );
        assert_eq!(
            native_browser_family("chromium"),
            Some(NativeBrowserFamily::Chromium)
        );
        assert_eq!(
            native_browser_family("edge"),
            Some(NativeBrowserFamily::Chromium)
        );
        assert_eq!(
            native_browser_family("brave"),
            Some(NativeBrowserFamily::Chromium)
        );
        assert_eq!(
            native_browser_family("firefox"),
            Some(NativeBrowserFamily::Firefox)
        );
        assert_eq!(native_browser_family("safari"), None);
        // Slice 7c (Gemini claim 11): Opera is Chromium — the
        // extension ZIP and the native-messaging manifest format are
        // the same as Chrome's.
        assert_eq!(
            native_browser_family("opera"),
            Some(NativeBrowserFamily::Chromium)
        );
        // P1-15: Vivaldi is Chromium too — same ZIP, same manifest
        // format, its own registry key / manifest dir below.
        assert_eq!(
            native_browser_family("vivaldi"),
            Some(NativeBrowserFamily::Chromium)
        );
        assert_eq!(native_browser_family(""), None);
    }

    #[test]
    fn extension_id_rules_match_the_windows_command() {
        // Chromium IDs: exactly 32 chars a–p.
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop"
        )
        .is_ok());
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnopq"
        )
        .is_err());
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnoq"
        )
        .is_err());
        // Firefox IDs: 1–128 chars, alphanumerics plus @._+-
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Firefox,
            "thunderload@example.com"
        )
        .is_ok());
        assert!(validate_native_extension_id(NativeBrowserFamily::Firefox, "").is_err());
        assert!(validate_native_extension_id(NativeBrowserFamily::Firefox, "bad id!").is_err());
        // P0-5 (Gemini cross-check): a Chromium ID must never pass
        // as a Firefox ID, and a braced GUID is a valid Firefox ID.
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Firefox,
            "abcdefghijklmnopabcdefghijklmnop"
        )
        .is_err());
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Firefox,
            "{12345678-1234-4abc-8def-1234567890ab}"
        )
        .is_ok());
        // Malformed GUIDs stay rejected: wrong length, non-hex digit.
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Firefox,
            "{12345678-1234-1234-1234-12345678901}"
        )
        .is_err());
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Firefox,
            "{zzzzzzzz-1234-1234-1234-123456789012}"
        )
        .is_err());
        // Length cap still applies (129 chars rejected, 128 accepted).
        assert!(
            validate_native_extension_id(NativeBrowserFamily::Firefox, &"a".repeat(129)).is_err()
        );
        assert!(
            validate_native_extension_id(NativeBrowserFamily::Firefox, &"a".repeat(128)).is_ok()
        );
        // The Chromium arm is unchanged and stays strict: a braced
        // GUID is not a Chromium ID.
        assert!(validate_native_extension_id(
            NativeBrowserFamily::Chromium,
            "{12345678-1234-4abc-8def-1234567890ab}"
        )
        .is_err());
    }

    #[test]
    fn manifest_shape_is_chromium_or_firefox() {
        let chromium = native_host_manifest(
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop",
            Path::new("/home/u/.local/share/com.thunderload.desktop/native-host/thunderload-host"),
        );
        assert_eq!(chromium["name"], "com.thunderload.host");
        assert_eq!(chromium["type"], "stdio");
        assert_eq!(
            chromium["allowed_origins"][0],
            "chrome-extension://abcdefghijklmnopabcdefghijklmnop/"
        );
        assert_eq!(
            chromium["path"],
            "/home/u/.local/share/com.thunderload.desktop/native-host/thunderload-host"
        );
        let firefox = native_host_manifest(
            NativeBrowserFamily::Firefox,
            "thunderload@example.com",
            Path::new("/opt/thunderload-host"),
        );
        assert_eq!(firefox["allowed_extensions"][0], "thunderload@example.com");
        assert_eq!(firefox["path"], "/opt/thunderload-host");
        assert!(firefox.get("allowed_origins").is_none());
    }

    #[test]
    fn manifest_match_needs_the_same_id_and_a_real_host() {
        let dir = std::env::temp_dir().join("thunderload-native-host-check-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let host = dir.join("thunderload-host");
        std::fs::write(&host, b"fake-host").unwrap();
        let manifest_path = dir.join("com.thunderload.host.json");
        let manifest = native_host_manifest(
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop",
            &host,
        );
        std::fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
        assert!(native_host_manifest_matches_expected(
            &manifest_path,
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop",
            Some(&host)
        ));
        // A different extension ID is not authorised by this manifest.
        assert!(!native_host_manifest_matches_expected(
            &manifest_path,
            NativeBrowserFamily::Chromium,
            "ponmlkjihgfedcbaponmlkjihgfedcba",
            Some(&host)
        ));
        // A manifest pointing at a deleted host is not a live registration.
        std::fs::remove_file(&host).unwrap();
        assert!(!native_host_manifest_matches_expected(
            &manifest_path,
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop",
            Some(&host)
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn manifest_match_is_gated_on_the_expected_host() {
        // The stale-host defect: after an update the old hash-named
        // binary still exists, so a manifest pointing at it passes the
        // "file exists" check — the gate must reject it unless it
        // points at the binary the current build ships.
        let dir = std::env::temp_dir().join("thunderload-native-host-gate-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let old_host = dir.join("thunderload-host-0000000000000001");
        let new_host = dir.join("thunderload-host-0000000000000002");
        std::fs::write(&old_host, b"old-host").unwrap();
        std::fs::write(&new_host, b"new-host").unwrap();
        let manifest_path = dir.join("com.thunderload.host.json");
        std::fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&native_host_manifest(
                NativeBrowserFamily::Chromium,
                "abcdefghijklmnopabcdefghijklmnop",
                &old_host,
            ))
            .unwrap(),
        )
        .unwrap();
        assert!(!native_host_manifest_matches_expected(
            &manifest_path,
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop",
            Some(&new_host),
        ));
        // Pointing at the expected binary passes the gate.
        std::fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&native_host_manifest(
                NativeBrowserFamily::Chromium,
                "abcdefghijklmnopabcdefghijklmnop",
                &new_host,
            ))
            .unwrap(),
        )
        .unwrap();
        assert!(native_host_manifest_matches_expected(
            &manifest_path,
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop",
            Some(&new_host),
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chrome_key_browsers_share_the_chrome_key() {
        assert!(is_chrome_key_browser("chrome"));
        assert!(is_chrome_key_browser("opera"));
        assert!(!is_chrome_key_browser("edge"));
        assert!(!is_chrome_key_browser("brave"));
        assert!(!is_chrome_key_browser("chromium"));
        assert!(!is_chrome_key_browser("firefox"));
    }

    #[test]
    fn chrome_key_merge_keeps_both_browsers_origins() {
        // P0-4: Chrome and Opera share one Windows registry key, so the
        // manifest behind it must allowlist both extension IDs — and
        // re-registering one browser must never drop the other's.
        let dir = std::env::temp_dir().join("thunderload-chrome-key-merge-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Pre-fix state: Chrome registered its own manifest, Opera its own.
        let shared = dir.join("chrome-native-host.json");
        let legacy_opera = dir.join("opera-native-host.json");
        std::fs::write(
            &shared,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &["chrome-extension://abcdefghijklmnopabcdefghijklmnop/".to_string()],
                Path::new("C:\\host\\thunderload-host.exe"),
            ))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            &legacy_opera,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &["chrome-extension://ponmlkjihgfedcbaponmlkjihgfedcba/".to_string()],
                Path::new("C:\\host\\thunderload-host.exe"),
            ))
            .unwrap(),
        )
        .unwrap();
        // Re-registering Chrome must keep Opera's origin, not drop it.
        let merged = merged_chrome_key_origins(
            &shared,
            &legacy_opera,
            "abcdefghijklmnopabcdefghijklmnop",
            None,
        );
        assert_eq!(
            merged,
            vec![
                "chrome-extension://abcdefghijklmnopabcdefghijklmnop/".to_string(),
                "chrome-extension://ponmlkjihgfedcbaponmlkjihgfedcba/".to_string(),
            ]
        );
        // Registering Opera (whose ID lived only in the legacy file)
        // must keep Chrome's origin too.
        let merged = merged_chrome_key_origins(
            &shared,
            &legacy_opera,
            "ponmlkjihgfedcbaponmlkjihgfedcba",
            None,
        );
        assert_eq!(merged.len(), 2);
        // A manifest built from the merged origins authorises both IDs.
        let host = dir.join("thunderload-host");
        std::fs::write(&host, b"fake-host").unwrap();
        let manifest_path = dir.join("merged-native-host.json");
        std::fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(&merged, &host)).unwrap(),
        )
        .unwrap();
        assert!(native_host_manifest_matches_expected(
            &manifest_path,
            NativeBrowserFamily::Chromium,
            "abcdefghijklmnopabcdefghijklmnop",
            Some(&host)
        ));
        assert!(native_host_manifest_matches_expected(
            &manifest_path,
            NativeBrowserFamily::Chromium,
            "ponmlkjihgfedcbaponmlkjihgfedcba",
            Some(&host)
        ));
        // Merging the merged manifest again is stable — the startup
        // re-register writes the same origins, so it is a no-op.
        let merged_again = merged_chrome_key_origins(
            &manifest_path,
            &legacy_opera,
            "abcdefghijklmnopabcdefghijklmnop",
            None,
        );
        assert_eq!(merged_again, merged);
        // A missing or corrupt manifest contributes no origins.
        assert!(manifest_allowed_origins(&dir.join("does-not-exist.json")).is_empty());
        let corrupt = dir.join("corrupt.json");
        std::fs::write(&corrupt, b"{not json").unwrap();
        assert!(manifest_allowed_origins(&corrupt).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chrome_key_merge_prunes_the_replaced_id() {
        // m14: changing one browser's extension ID used to leave the
        // old origin allowlisted forever, because the merge only ever
        // added origins. Passing the previous ID drops it, while the
        // other browser's origin survives.
        let dir = std::env::temp_dir().join("thunderload-chrome-key-prune-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let shared = dir.join("chrome-native-host.json");
        let legacy_opera = dir.join("opera-native-host.json");
        let old_chrome = "abcdefghijklmnopabcdefghijklmnop";
        let opera = "ponmlkjihgfedcbaponmlkjihgfedcba";
        let new_chrome = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        std::fs::write(
            &shared,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &[
                    chrome_extension_origin(old_chrome),
                    chrome_extension_origin(opera),
                ],
                Path::new("C:\\host\\thunderload-host.exe"),
            ))
            .unwrap(),
        )
        .unwrap();
        // Chrome changes its ID: the old Chrome origin goes, Opera's stays.
        let merged =
            merged_chrome_key_origins(&shared, &legacy_opera, new_chrome, Some(old_chrome));
        assert_eq!(
            merged,
            vec![
                chrome_extension_origin(new_chrome),
                chrome_extension_origin(opera),
            ]
        );
        // Pruning the ID being registered now, or an unknown ID, drops
        // nothing: a re-register is still a no-op.
        let merged =
            merged_chrome_key_origins(&shared, &legacy_opera, old_chrome, Some(old_chrome));
        assert_eq!(
            merged,
            vec![
                chrome_extension_origin(old_chrome),
                chrome_extension_origin(opera),
            ]
        );
        let merged = merged_chrome_key_origins(
            &shared,
            &legacy_opera,
            new_chrome,
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        assert_eq!(merged.len(), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discovery_reads_ids_from_manifests_and_drops_bad_ones() {
        // M10: the IDs a manifest authorises are what discovery
        // reports, in either format; anything malformed is ignored
        // instead of becoming a saved ID.
        assert_eq!(
            chromium_id_from_origin("chrome-extension://abcdefghijklmnopabcdefghijklmnop/"),
            Some("abcdefghijklmnopabcdefghijklmnop".to_string())
        );
        assert_eq!(
            chromium_id_from_origin("chrome-extension://not-an-id/"),
            None
        );
        assert_eq!(chromium_id_from_origin("https://example.com/"), None);
        let dir = std::env::temp_dir().join("thunderload-discovery-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let chrome_manifest = dir.join("chrome-native-host.json");
        std::fs::write(
            &chrome_manifest,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &[
                    "chrome-extension://abcdefghijklmnopabcdefghijklmnop/".to_string(),
                    "chrome-extension://bad/".to_string(),
                ],
                Path::new("C:\\host\\thunderload-host.exe"),
            ))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest_extension_ids(&chrome_manifest, NativeBrowserFamily::Chromium),
            vec!["abcdefghijklmnopabcdefghijklmnop".to_string()]
        );
        assert!(manifest_extension_ids(
            &dir.join("does-not-exist.json"),
            NativeBrowserFamily::Chromium
        )
        .is_empty());
        let firefox_manifest = dir.join("firefox-native-host.json");
        std::fs::write(
            &firefox_manifest,
            serde_json::to_vec_pretty(&json!({
                "name": "com.thunderload.host",
                "description": "ThunderLoad local download engine",
                "type": "stdio",
                "allowed_extensions": ["thunderload@example.com"],
                "path": "C:\\host\\thunderload-host.exe",
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest_extension_ids(&firefox_manifest, NativeBrowserFamily::Firefox),
            vec!["thunderload@example.com".to_string()]
        );
        assert_eq!(
            manifest_allowed_extensions(&firefox_manifest),
            vec!["thunderload@example.com".to_string()]
        );
        // Recording drops duplicates and IDs that are invalid for the
        // browser, so a corrupt manifest can never seed a bad saved ID.
        let mut found: Vec<DiscoveredNativeHost> = Vec::new();
        push_discovered(
            &mut found,
            "chrome",
            "abcdefghijklmnopabcdefghijklmnop".to_string(),
        );
        push_discovered(
            &mut found,
            "chrome",
            "abcdefghijklmnopabcdefghijklmnop".to_string(),
        );
        push_discovered(&mut found, "chrome", "bad".to_string());
        push_discovered(&mut found, "firefox", "thunderload@example.com".to_string());
        push_discovered(
            &mut found,
            "firefox",
            "abcdefghijklmnopabcdefghijklmnop".to_string(),
        );
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].browser, "chrome");
        assert_eq!(found[1].browser, "firefox");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn remove_chrome_key_origin_drops_only_the_named_origin() {
        // Removing one browser from the shared Chrome-key manifest must
        // keep the other browser's origin, and removing an unknown ID
        // must change nothing.
        let dir = std::env::temp_dir().join("thunderload-remove-origin-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let manifest = dir.join("chrome-native-host.json");
        let host = dir.join("thunderload-host.exe");
        std::fs::write(&host, b"fake-host").unwrap();
        let chrome = "abcdefghijklmnopabcdefghijklmnop";
        let opera = "ponmlkjihgfedcbaponmlkjihgfedcba";
        std::fs::write(
            &manifest,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &[
                    chrome_extension_origin(chrome),
                    chrome_extension_origin(opera),
                ],
                &host,
            ))
            .unwrap(),
        )
        .unwrap();
        // Removing Chrome keeps Opera's origin.
        assert_eq!(
            remove_chrome_key_origin(&manifest, chrome),
            vec![chrome_extension_origin(opera)]
        );
        // Removing Opera keeps Chrome's origin.
        assert_eq!(
            remove_chrome_key_origin(&manifest, opera),
            vec![chrome_extension_origin(chrome)]
        );
        // An ID that was never registered changes nothing.
        assert_eq!(
            remove_chrome_key_origin(&manifest, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            vec![
                chrome_extension_origin(chrome),
                chrome_extension_origin(opera),
            ]
        );
        // The recorded host path survives, so the rewritten manifest
        // still points at the same binary.
        assert_eq!(
            manifest_host_path(&manifest),
            Some(host.to_string_lossy().to_string())
        );
        assert_eq!(manifest_host_path(&dir.join("does-not-exist.json")), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chrome_key_origin_stays_only_for_a_same_id_chrome_key_survivor() {
        // The audit defect: the old frontend skipped the backend call
        // whenever ANY other browser shared the extension ID. Only a
        // still-connected Chrome-key browser (Chrome or Opera) sharing
        // the same ID keeps the origin — every other same-ID pair has
        // its own registration and must be removed.
        let staying = |browser: &str, id: &str| ConnectedBrowser {
            browser: browser.to_string(),
            extension_id: id.to_string(),
        };
        let chrome_id = "abcdefghijklmnopabcdefghijklmnop";
        let opera_id = "ponmlkjihgfedcbaponmlkjihgfedcba";
        // Chrome removed, Opera stays with the same ID: the origin stays.
        assert!(chrome_key_origin_must_stay(
            "chrome",
            chrome_id,
            &[staying("opera", chrome_id)]
        ));
        // Opera removed, Chrome stays with the same ID: the origin stays.
        assert!(chrome_key_origin_must_stay(
            "opera",
            chrome_id,
            &[staying("chrome", chrome_id)]
        ));
        // Chrome removed, Edge stays with the same ID (same unpacked
        // folder): Edge has its own key and manifest, so the origin goes.
        assert!(!chrome_key_origin_must_stay(
            "chrome",
            chrome_id,
            &[staying("edge", chrome_id)]
        ));
        // Edge removed, Brave stays with the same ID: both have their
        // own registrations, so Edge's goes.
        assert!(!chrome_key_origin_must_stay(
            "edge",
            chrome_id,
            &[staying("brave", chrome_id)]
        ));
        // Chrome removed, Opera stays with a different ID: nothing
        // shares the removed origin.
        assert!(!chrome_key_origin_must_stay(
            "chrome",
            chrome_id,
            &[staying("opera", opera_id)]
        ));
        // Chrome removed, nobody stays: the origin goes (and with it
        // the manifest and the key, once no origin is left).
        assert!(!chrome_key_origin_must_stay("chrome", chrome_id, &[]));
        // Vivaldi removed, Chrome stays with the same ID: Vivaldi has
        // its own key, so its registration goes.
        assert!(!chrome_key_origin_must_stay(
            "vivaldi",
            chrome_id,
            &[staying("chrome", chrome_id)]
        ));
        // Firefox never uses the shared manifest.
        assert!(!chrome_key_origin_must_stay(
            "firefox",
            "thunderload@example.com",
            &[staying("firefox", "thunderload@example.com")]
        ));
    }

    #[test]
    fn shared_manifest_with_origins_but_no_host_path_is_visible() {
        // MINOR 1: a manifest that parses and still authorises origins
        // but records no host path used to make the removal silently
        // succeed without rewriting it — the origin stayed authorised
        // while the UI reported the browser removed. The backend now
        // errors in that case; the precondition is pinned here.
        let dir = std::env::temp_dir().join("thunderload-no-path-manifest-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let manifest = dir.join("chrome-native-host.json");
        let chrome = "abcdefghijklmnopabcdefghijklmnop";
        let opera = "ponmlkjihgfedcbaponmlkjihgfedcba";
        std::fs::write(
            &manifest,
            serde_json::to_vec_pretty(&json!({
                "name": "com.thunderload.host",
                "description": "ThunderLoad local download engine",
                "type": "stdio",
                "allowed_origins": [
                    chrome_extension_origin(chrome),
                    chrome_extension_origin(opera),
                ],
            }))
            .unwrap(),
        )
        .unwrap();
        // Origins remain after dropping Chrome's, so the removal must
        // rewrite the manifest — but there is no host path to rewrite
        // with.
        assert_eq!(
            remove_chrome_key_origin(&manifest, chrome),
            vec![chrome_extension_origin(opera)]
        );
        assert_eq!(manifest_host_path(&manifest), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn host_content_hash_is_deterministic_and_content_sensitive() {
        assert_eq!(
            native_host_content_hash(b"thunderload-host"),
            native_host_content_hash(b"thunderload-host")
        );
        assert_ne!(
            native_host_content_hash(b"thunderload-host"),
            native_host_content_hash(b"thunderload-hosT")
        );
        // FNV-1a of empty input is the offset basis itself.
        assert_eq!(native_host_content_hash(b""), "cbf29ce484222325");
    }

    #[test]
    fn host_binary_name_keeps_the_windows_suffix() {
        assert_eq!(
            native_host_binary_name("0123456789abcdef", true),
            "thunderload-host-0123456789abcdef.exe"
        );
        assert_eq!(
            native_host_binary_name("0123456789abcdef", false),
            "thunderload-host-0123456789abcdef"
        );
    }

    #[test]
    fn locked_file_message_names_the_browser_and_the_action() {
        assert_eq!(
            native_host_locked_message(Some(32), "chrome"),
            Some(
                "The native host is still running. Close Google Chrome completely and try again."
                    .to_string()
            )
        );
        assert_eq!(
            native_host_locked_message(Some(32), "firefox"),
            Some(
                "The native host is still running. Close Firefox completely and try again."
                    .to_string()
            )
        );
        // Any other OS error is not a sharing violation: no friendly message.
        assert_eq!(native_host_locked_message(Some(2), "chrome"), None);
        assert_eq!(native_host_locked_message(None, "chrome"), None);
    }

    #[test]
    fn install_error_maps_os_error_32_to_the_close_browser_message() {
        let locked = std::io::Error::from_raw_os_error(32);
        assert_eq!(
            describe_host_install_error(&locked, "chrome"),
            "The native host is still running. Close Google Chrome completely and try again."
        );
        let other = std::io::Error::from_raw_os_error(2);
        assert!(describe_host_install_error(&other, "chrome")
            .starts_with("Could not install native host: "));
    }

    #[test]
    fn install_skips_the_write_when_the_same_bytes_are_installed() {
        // The property that fixes the reported bug: re-registering the
        // same host version must not touch the installed file at all, so
        // a running host's lock can never break it.
        let dir = std::env::temp_dir().join("thunderload-native-host-install-skip-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let source = dir.join("source.exe");
        std::fs::write(&source, b"host-bytes-v1").unwrap();
        let install_dir = dir.join("install");
        let first = install_native_host_binary(&source, &install_dir, "chrome").unwrap();
        let mtime = std::fs::metadata(&first).unwrap().modified().unwrap();
        let second = install_native_host_binary(&source, &install_dir, "chrome").unwrap();
        assert_eq!(first, second);
        assert_eq!(
            std::fs::metadata(&second).unwrap().modified().unwrap(),
            mtime,
            "identical bytes must not rewrite the installed file"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn install_versions_new_bytes_in_a_new_file() {
        let dir = std::env::temp_dir().join("thunderload-native-host-install-version-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let source = dir.join("source.exe");
        std::fs::write(&source, b"host-bytes-v1").unwrap();
        let install_dir = dir.join("install");
        let first = install_native_host_binary(&source, &install_dir, "chrome").unwrap();
        assert_eq!(std::fs::read(&first).unwrap(), b"host-bytes-v1");
        // A different binary lands in a different file; the old file is
        // never overwritten — and never deleted either: another browser's
        // manifest may still point at it, so it stays usable until that
        // browser re-registers.
        std::fs::write(&source, b"host-bytes-v2").unwrap();
        let second = install_native_host_binary(&source, &install_dir, "chrome").unwrap();
        assert_ne!(second, first);
        assert_eq!(std::fs::read(&second).unwrap(), b"host-bytes-v2");
        assert_eq!(
            std::fs::read(&first).unwrap(),
            b"host-bytes-v1",
            "the old install is left alone, bytes intact"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn install_leaves_the_legacy_unversioned_file_alone() {
        // v0.3.0/v0.3.1 installed a fixed `thunderload-host[.exe]`; the
        // versioned install supersedes it but must not delete it — a
        // manifest written by those versions still points at it, and
        // deleting it would break that browser until it re-registers.
        let dir = std::env::temp_dir().join("thunderload-native-host-install-legacy-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let source = dir.join("source.exe");
        std::fs::write(&source, b"host-bytes-v1").unwrap();
        let install_dir = dir.join("install");
        std::fs::create_dir_all(&install_dir).unwrap();
        let legacy = install_dir.join(if cfg!(target_os = "windows") {
            "thunderload-host.exe"
        } else {
            "thunderload-host"
        });
        std::fs::write(&legacy, b"legacy-host").unwrap();
        let installed = install_native_host_binary(&source, &install_dir, "chrome").unwrap();
        assert_ne!(installed, legacy);
        assert_eq!(
            std::fs::read(&legacy).unwrap(),
            b"legacy-host",
            "the legacy install is left alone, bytes intact"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_manifest_dirs_match_the_browser_docs() {
        use super::native_manifest_dir;
        let home = Path::new("/home/u");
        assert_eq!(
            native_manifest_dir("chrome", home).unwrap(),
            PathBuf::from("/home/u/.config/google-chrome/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("chromium", home).unwrap(),
            PathBuf::from("/home/u/.config/chromium/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("edge", home).unwrap(),
            PathBuf::from("/home/u/.config/microsoft-edge/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("brave", home).unwrap(),
            PathBuf::from("/home/u/.config/BraveSoftware/Brave-Browser/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("opera", home).unwrap(),
            PathBuf::from("/home/u/.config/opera/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("vivaldi", home).unwrap(),
            PathBuf::from("/home/u/.config/vivaldi/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("firefox", home).unwrap(),
            PathBuf::from("/home/u/.mozilla/native-messaging-hosts")
        );
        assert_eq!(native_manifest_dir("safari", home), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_manifest_dirs_match_the_browser_docs() {
        use super::native_manifest_dir;
        let home = Path::new("/Users/u");
        assert_eq!(
            native_manifest_dir("chrome", home).unwrap(),
            PathBuf::from(
                "/Users/u/Library/Application Support/Google/Chrome/NativeMessagingHosts"
            )
        );
        assert_eq!(
            native_manifest_dir("firefox", home).unwrap(),
            PathBuf::from("/Users/u/Library/Application Support/Mozilla/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("opera", home).unwrap(),
            PathBuf::from("/Users/u/Library/Application Support/com.operasoftware.Opera/NativeMessagingHosts")
        );
        assert_eq!(
            native_manifest_dir("vivaldi", home).unwrap(),
            PathBuf::from("/Users/u/Library/Application Support/Vivaldi/NativeMessagingHosts")
        );
        assert_eq!(native_manifest_dir("safari", home), None);
    }

    #[test]
    fn previous_extension_id_prunes_only_a_set_different_id() {
        // m4: the filter `register_native_host` applies before it
        // hands a previous ID to the shared-manifest merge: an empty
        // or unchanged previous ID must prune nothing, or the merge
        // would drop the ID being registered now.
        let current = "abcdefghijklmnopabcdefghijklmnop";
        assert_eq!(previous_extension_id_to_prune(None, current), None);
        assert_eq!(previous_extension_id_to_prune(Some(""), current), None);
        assert_eq!(previous_extension_id_to_prune(Some("   "), current), None);
        assert_eq!(previous_extension_id_to_prune(Some(current), current), None);
        assert_eq!(
            previous_extension_id_to_prune(Some("  ponmlkjihgfedcbaponmlkjihgfedcba  "), current),
            Some("ponmlkjihgfedcbaponmlkjihgfedcba")
        );
    }

    #[test]
    fn discovery_reports_shared_manifest_for_chrome_and_opera() {
        // M1: the shared Chrome-key manifest cannot tell which of
        // the two browsers an origin belongs to, so every origin in
        // it is reported for BOTH Chrome and Opera: that is what
        // makes the frontend provenance in App.tsx necessary: without
        // it a removed Opera is re-persisted from Chrome's origin.
        // This pins the discovery side of that contract, in Settings
        // order, with the pre-fix per-browser Opera manifest staying
        // Opera-only and bad origins dropped.
        let dir = std::env::temp_dir().join("thunderload-discovery-shared-test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let chrome_id = "abcdefghijklmnopabcdefghijklmnop";
        let opera_id = "ponmlkjihgfedcbaponmlkjihgfedcba";
        let host = dir.join("thunderload-host.exe");
        std::fs::write(&host, b"fake-host").unwrap();
        let shared = dir.join("chrome-native-host.json");
        std::fs::write(
            &shared,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &[
                    chrome_extension_origin(chrome_id),
                    chrome_extension_origin(opera_id),
                    "chrome-extension://bad/".to_string(),
                ],
                &host,
            ))
            .unwrap(),
        )
        .unwrap();
        let legacy_opera = dir.join("opera-native-host.json");
        std::fs::write(
            &legacy_opera,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &[chrome_extension_origin(opera_id)],
                &host,
            ))
            .unwrap(),
        )
        .unwrap();
        let edge = dir.join("edge-native-host.json");
        std::fs::write(
            &edge,
            serde_json::to_vec_pretty(&native_host_manifest_chromium(
                &[chrome_extension_origin(chrome_id)],
                &host,
            ))
            .unwrap(),
        )
        .unwrap();
        let found = discover_native_host_ids_from(&[
            DiscoveryManifest {
                browsers: &["edge"],
                path: edge,
                family: NativeBrowserFamily::Chromium,
            },
            DiscoveryManifest {
                browsers: &["chrome", "opera"],
                path: shared,
                family: NativeBrowserFamily::Chromium,
            },
            DiscoveryManifest {
                browsers: &["opera"],
                path: legacy_opera,
                family: NativeBrowserFamily::Chromium,
            },
            DiscoveryManifest {
                browsers: &["firefox"],
                path: dir.join("does-not-exist.json"),
                family: NativeBrowserFamily::Firefox,
            },
        ]);
        // Chrome and Opera each report both shared origins, Edge
        // reports its own, the legacy Opera manifest adds nothing
        // new, and the bad origin and the missing file add nothing.
        let reported: Vec<(&str, &str)> = found
            .iter()
            .map(|item| (item.browser.as_str(), item.extension_id.as_str()))
            .collect();
        assert_eq!(
            reported,
            vec![
                ("chrome", chrome_id),
                ("chrome", opera_id),
                ("edge", chrome_id),
                ("opera", chrome_id),
                ("opera", opera_id),
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn discovery_manifests_unix_never_reports_chromium() {
        // m2: Chromium has no entry in the Settings browser list, so
        // discovery must not report it: a discovered Chromium ID
        // would become a hidden saved entry the gate checks forever
        // and the user can never remove through the UI.
        let home = Path::new("/home/u");
        let browsers: Vec<&str> = discovery_manifests_unix(home)
            .iter()
            .flat_map(|manifest| manifest.browsers.iter().copied())
            .collect();
        assert_eq!(
            browsers,
            vec!["chrome", "edge", "brave", "opera", "vivaldi", "firefox"]
        );
    }
}

/// Slice 6 fix (MAJOR): a live recording's kept partial must survive
/// the desktop paths that used to destroy it — cancel must never delete
/// a live target, and a live row must keep its flag through every
/// re-seeding path (frontend sync, native mirror). These tests pin the
/// pure decision functions; the Tauri commands around them are
/// verified by the desktop's CI run (the desktop crate does not build
/// on the dev VM).
#[cfg(test)]
mod live_job_tests {
    use super::{
        cancel_may_delete_target, default_download_dir, finish_may_delete_target, job_completed,
        job_store_completed, last_job_store_error, mark_job_completed, mark_native_dismissed,
        mirror_native_records, native_dismiss_decision, native_dismissed, native_heartbeat_stale,
        native_job_is_silent, native_silent_handover_decision, native_value_to_record,
        note_job_store, sync_job_to_record, unmark_native_dismissed, with_job_store, JobKind,
        JobRecord, JobState, JobStore, NativeDismissDecision, NativeSilentHandoverDecision,
        SyncJob, JOB_STORE, Mutex, NATIVE_COMPANION_STALE_AFTER, NATIVE_DISMISS_POLL,
        NATIVE_DISMISS_WAIT,
    };
    use serde_json::json;

    #[test]
    fn cancel_never_deletes_a_live_target() {
        // Live: the partial file IS the recording — never deleted,
        // whether or not the job also completed.
        assert!(!cancel_may_delete_target(true, false));
        assert!(!cancel_may_delete_target(true, true));
        // VOD: a finished file is never deleted (D9); only a
        // paused/failed VOD job's checkpoint goes.
        assert!(!cancel_may_delete_target(false, true));
        assert!(cancel_may_delete_target(false, false));
    }

    #[test]
    fn finish_never_deletes_a_store_completed_target() {
        // M-21: the finish path must consult the durable store as well
        // as the in-memory map — a row Completed in the store while the
        // map is empty (restart, mirror/handover race, a second writer)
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
        // Store says Completed, map does not: the mirror/handover race.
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
        // Map says Completed, store does not: the original D9 case.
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
    }

    #[test]
    fn native_mirror_reads_the_live_flag() {
        let live = json!({"id": "n1", "kind": "hls", "status": "Paused", "url": "https://example.test/live.m3u8", "targetPath": "/tmp/live.ts", "live": true});
        let record = native_value_to_record(&live).expect("a live native row must convert");
        assert!(record.live, "a browser-started live recording must stay live in the mirror, or cancel deletes its target");
        let vod = json!({"id": "n2", "kind": "hls", "status": "Paused", "url": "https://example.test/vod.m3u8", "targetPath": "/tmp/video.mp4"});
        let record = native_value_to_record(&vod).expect("a VOD native row must convert");
        assert!(
            !record.live,
            "a native row without live must not come back live"
        );
    }

    #[test]
    fn mirror_pass_drops_session_for_terminal_jobs_but_keeps_it_live() {
        // A mirror pass over parsed state files: terminal rows must not
        // land a session in the store, live rows must keep theirs.
        let dir = std::env::temp_dir().join(format!(
            "thunderload-mirror-test-{}-b02",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("jobs.json");
        let (mut store, note) = JobStore::load(&path, std::time::Duration::from_secs(0));
        assert!(note.is_none(), "fresh load must not report corruption: {note:?}");
        let session = json!({
            "cookies": "session=abc; theme=dark",
            "referer": "https://example.com/page",
            "userAgent": "Mozilla/5.0 (test)",
            "origin": "https://example.com",
        });
        let state_file = |id: &str, status: &str, with_session: bool| {
            let mut job = json!({
                "id": id,
                "kind": "direct",
                "status": status,
                "url": "https://example.com/file.zip",
                "targetPath": "/tmp/file.zip",
            });
            if with_session {
                job["session"] = session.clone();
            }
            job
        };
        // The host scrubs Completed/Cancelled but not Failed: a Failed
        // state file still carrying its session is the live hole.
        mirror_native_records(
            &mut store,
            &[
                state_file("failed-1", "Failed", true),
                state_file("completed-1", "Completed", true),
                state_file("cancelled-1", "Cancelled", true),
                state_file("live-1", "Downloading", true),
                state_file("live-2", "Downloading", true),
            ],
        );
        for id in ["failed-1", "completed-1", "cancelled-1"] {
            assert_eq!(
                store.get(id).unwrap().session,
                None,
                "a {id} mirror row must not keep its bearer session"
            );
        }
        assert!(
            store.get("live-1").unwrap().session.is_some(),
            "a live Downloading row must keep its session for authenticated resume"
        );
        // A live row whose state file loses its session keeps it via the
        // carry-over — but only while live. The same row going Failed
        // must not re-inherit the session from its live phase, and a
        // session an older build already persisted is purged by the pass.
        mirror_native_records(
            &mut store,
            &[
                state_file("live-2", "Paused", false),
                state_file("live-1", "Failed", false),
            ],
        );
        assert!(
            store.get("live-2").unwrap().session.is_some(),
            "a Paused row must keep its carried-over session"
        );
        assert_eq!(
            store.get("live-1").unwrap().session,
            None,
            "a Failed row must not re-inherit its live-phase session"
        );
        let (reloaded, _) = JobStore::load(&path, std::time::Duration::from_secs(0));
        assert_eq!(
            reloaded.get("live-1").unwrap().session,
            None,
            "the purged session must stay gone on disk"
        );
        assert!(
            reloaded.get("live-2").unwrap().session.is_some(),
            "the live session must survive save/load"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn job_store_failures_are_recorded_not_swallowed() {
        // No failure has been recorded yet: a successful write records nothing.
        assert!(
            last_job_store_error().lock().unwrap().is_none(),
            "no job-store write has run yet, so no failure can be recorded"
        );
        let _ = note_job_store("upsert", Ok(()));
        assert!(
            last_job_store_error().lock().unwrap().is_none(),
            "a successful write must not record a failure"
        );
        // A failed write is recorded with its operation and error...
        let _ = note_job_store(
            "upsert",
            Err::<(), std::io::Error>(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied",
            )),
        );
        let recorded = last_job_store_error()
            .lock()
            .unwrap()
            .clone()
            .expect("a failed write must be recorded");
        assert_eq!(recorded.operation, "upsert");
        assert!(
            recorded.message.contains("denied"),
            "unexpected message: {}",
            recorded.message
        );
        assert!(recorded.at_ms > 0, "the record must carry a timestamp");
        // ...and a later success does not clear it: the last failure stays
        // visible until a newer failure replaces it.
        let _ = note_job_store("remove", Ok(true));
        assert_eq!(
            last_job_store_error().lock().unwrap().as_ref().unwrap().operation,
            "upsert",
            "a success must not clear the last recorded failure"
        );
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
        let recorded = last_job_store_error()
            .lock()
            .unwrap()
            .clone()
            .expect("a failing store write through with_job_store must be recorded");
        assert_eq!(recorded.operation, "start_job");
        assert!(
            !recorded.message.is_empty(),
            "the record must carry the save error"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dismiss_wait_poll_and_staleness_constants_are_pinned() {
        // The audit found the 5 s wait / 100 ms poll untested, and the
        // 45 s staleness threshold duplicated as a literal in two
        // places. Pin all three so a future edit changes them
        // deliberately, not by accident. The silent takeover shares
        // the same wait and poll (it asks the companion the same way),
        // so this pins its budget too.
        assert_eq!(NATIVE_DISMISS_WAIT, std::time::Duration::from_secs(5));
        assert_eq!(NATIVE_DISMISS_POLL, std::time::Duration::from_millis(100));
        assert_eq!(NATIVE_COMPANION_STALE_AFTER, std::time::Duration::from_secs(45));
    }

    #[test]
    fn dismiss_heartbeat_staleness_matches_the_poll_rule() {
        // No updatedAt at all counts as fresh — the job was only just
        // written, so the companion cannot already be gone.
        assert!(!native_heartbeat_stale(0, 1_000_000));
        // Exactly at the threshold is still fresh; one millisecond
        // past it is silent — the same boundary the poll uses for its
        // companion-silent annotation. Silence is not proof the
        // companion is gone (M-24), only that it has not heartbeated.
        assert!(!native_heartbeat_stale(1_000_000, 1_000_000 + 45_000));
        assert!(native_heartbeat_stale(1_000_000, 1_000_000 + 45_001));
        // A clock that puts now before the heartbeat never counts as
        // stale.
        assert!(!native_heartbeat_stale(1_000_000, 999_000));
    }

    #[test]
    fn dismiss_deletes_only_when_told_and_confirmed_or_silent() {
        // The rule, row by row. A live companion that was told and
        // confirmed may be deleted.
        for status in ["Downloading", "Paused", "Failed"] {
            assert_eq!(
                native_dismiss_decision(Some(status), false, true, true),
                NativeDismissDecision::DeleteFiles,
                "a live {status} job whose companion confirmed the cancel must be deletable"
            );
        }
        // M-23, first half: the control write failed, so the companion
        // was never told — deleting would let its next save resurrect
        // the job. The dismiss must keep every file and say so.
        assert!(
            matches!(
                native_dismiss_decision(Some("Downloading"), false, false, false),
                NativeDismissDecision::KeepFiles(message) if message.contains("Could not tell")
            ),
            "a dismiss whose control write failed must keep the state file"
        );
        // M-23, second half: told, but the companion never confirmed
        // within the wait — same outcome, the files stay.
        assert!(
            matches!(
                native_dismiss_decision(Some("Paused"), false, true, false),
                NativeDismissDecision::KeepFiles(message) if message.contains("did not stop in time")
            ),
            "a dismiss whose companion never confirmed must keep the state file"
        );
        // M-24: a stale heartbeat is only evidence of silence, not
        // proof the companion is gone — so a stale job whose companion
        // was never told keeps its files just like a fresh one. The
        // old rule (stale means deletable without a cancel) is gone.
        assert!(
            matches!(
                native_dismiss_decision(Some("Downloading"), true, false, false),
                NativeDismissDecision::KeepFiles(message) if message.contains("Could not tell")
            ),
            "a stale job whose companion was never told must keep the state file — silence is not proof it is gone"
        );
        // M-24: told, silent through the whole wait — the files may
        // go, but ONLY with the cancel left on disk as a standing
        // order, so a companion that wakes later reads it and stops.
        for status in ["Downloading", "Paused", "Failed"] {
            assert_eq!(
                native_dismiss_decision(Some(status), true, true, false),
                NativeDismissDecision::DeleteFilesLeaveCancel,
                "a live {status} job told to cancel but silent through the wait must be deletable only with the cancel left on disk"
            );
        }
        // No live owner — missing file, or a terminal status — means
        // nothing can resurrect the job, whatever the other inputs say.
        for status in [None, Some("Interrupted"), Some("Completed"), Some("Cancelled"), Some("")] {
            assert_eq!(
                native_dismiss_decision(status, false, false, false),
                NativeDismissDecision::DeleteFiles,
                "a job with status {status:?} has no live owner and must be deletable"
            );
        }
    }

    #[test]
    fn silent_job_is_flagged_not_flipped() {
        // M-24: silence is only evidence the companion has not
        // heartbeated. A live job past the threshold is silent; a
        // fresh one is not; a terminal job never is, however old its
        // heartbeat.
        assert!(native_job_is_silent("Downloading", 1_000_000, 1_000_000 + 45_001));
        assert!(native_job_is_silent("Paused", 1_000_000, 1_000_000 + 45_001));
        assert!(native_job_is_silent("Failed", 1_000_000, 1_000_000 + 45_001));
        assert!(!native_job_is_silent("Downloading", 1_000_000, 1_000_000 + 45_000));
        assert!(!native_job_is_silent("Downloading", 0, 1_000_000));
        assert!(!native_job_is_silent("Completed", 1_000_000, 1_000_000 + 45_001));
        assert!(!native_job_is_silent("Interrupted", 1_000_000, 1_000_000 + 45_001));
        assert!(!native_job_is_silent("Cancelled", 1_000_000, 1_000_000 + 45_001));
        // And the mirror keeps the live state for a silent job: the
        // store row must never become Interrupted on silence alone, or
        // the job would look handover-eligible while the companion may
        // still own it.
        let silent = json!({"id": "n-silent", "kind": "direct", "status": "Downloading", "url": "https://example.test/file.bin", "targetPath": "/tmp/file.bin", "updatedAt": 1_000_000, "companionSilent": true});
        let record = native_value_to_record(&silent).expect("a silent native row must convert");
        assert_eq!(
            record.state,
            JobState::Downloading,
            "a silent-but-live job must mirror as live, never Interrupted"
        );
    }

    #[test]
    fn silent_handover_needs_silence_and_an_explicit_call() {
        // M-24: only a live job whose companion has been silent for
        // over 45 s may be taken over this way — and only because the
        // user explicitly asked, never on the desktop's say-so.
        for status in ["Downloading", "Paused", "Failed"] {
            assert_eq!(
                native_silent_handover_decision(Some(status), true),
                NativeSilentHandoverDecision::Proceed,
                "a silent {status} job may be taken over on the user's explicit say-so"
            );
            assert!(
                matches!(
                    native_silent_handover_decision(Some(status), false),
                    NativeSilentHandoverDecision::Refuse(message) if message.contains("answered recently")
                ),
                "a live {status} job with a fresh heartbeat must be refused"
            );
        }
        // Interrupted already has its own handover path; everything
        // else has nothing to take over.
        assert!(
            matches!(
                native_silent_handover_decision(Some("Interrupted"), true),
                NativeSilentHandoverDecision::Refuse(message) if message.contains("ordinary handover")
            ),
            "an Interrupted job must go through the ordinary handover, not the silent one"
        );
        for status in [None, Some("Completed"), Some("Cancelled"), Some("")] {
            assert!(
                matches!(
                    native_silent_handover_decision(status, true),
                    NativeSilentHandoverDecision::Refuse(_)
                ),
                "a job with status {status:?} must be refused even when silent"
            );
        }
    }

    #[test]
    fn dismissed_ids_are_remembered_and_can_be_lifted() {
        // A unique id: the tombstone set is process-wide and tests run
        // in parallel, so no other test may observe this entry.
        let id = format!("dismiss-test-{}", std::process::id());
        assert!(!native_dismissed(&id));
        assert!(!native_dismissed("some-other-id"));
        mark_native_dismissed(&id);
        assert!(
            native_dismissed(&id),
            "a dismissed id must be remembered for the session"
        );
        assert!(!native_dismissed("some-other-id"));
        // Lifted again (the failed-delete path in the command): the id
        // must stop being treated as dismissed.
        unmark_native_dismissed(&id);
        assert!(!native_dismissed(&id));
    }
}

