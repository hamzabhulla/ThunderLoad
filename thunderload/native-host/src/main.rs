#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
// Release builds on Windows must not show a console window: Chrome spawns
// this host for native messaging, and without this attribute the host is
// built with the console subsystem, so a black console window appears
// whenever the extension connects. The native-messaging protocol talks
// over inherited stdin/stdout pipes (read_message/write_message below),
// which keep working in a windows-subsystem binary — it just gets no
// console window. Debug builds keep the console for local testing.
use anyhow::{anyhow, Result};
use std::{collections::HashMap, sync::{Arc, Mutex, OnceLock}};
use serde_json::{json, Value};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, sync::{mpsc, watch}};
use thunderload_engine::{check_ytdlp_update, dash_output_extension, dash_work_dir, default_download_dir, download_dash_resumable, download_hls_live, download_hls_resumable, download_hls_subtitles, download_page, download_url_resumable, ensure_tool, error_detail, error_text, hls_output_extension, hls_work_dir, inspect_page_with, inspect_video, partial_download_metadata_path, partial_download_path, reserve_download_path, safe_filename, set_ffmpeg_override, tool_status, tools_dir, DownloadControl, DownloadOutcome, GlobalRateLimiter, HlsSelection, SessionHeaders, ToolDownloadProgress, ToolsMissing, YtDlpTool, DEFAULT_RESUMABLE_CONNECTIONS};

const MAX_INCOMING_MESSAGE: usize = 64 * 1024 * 1024;
const MAX_OUTGOING_MESSAGE: usize = 1024 * 1024;

/// Outcome of reading one native-messaging frame from stdin.
/// `Malformed` means the frame itself was bad but the stream is
/// still in sync: the full declared body was read, only the JSON
/// was bad (or it was not an object), so the host can answer with
/// a structured error and keep reading. `Fatal` means the stream
/// can no longer be trusted: a bad size leaves the body
/// unskippable, and a cut-short body means stdin itself broke.
/// Only the error text is ever logged, never frame bytes, since a
/// frame can carry session material.
#[derive(Debug)]
enum FrameRead {
    Message(Value),
    Eof,
    Malformed(anyhow::Error),
    Fatal(anyhow::Error),
}

async fn read_message<R: tokio::io::AsyncRead + Unpin>(reader: &mut R) -> FrameRead {
    let mut header = [0_u8; 4];
    match reader.read_exact(&mut header).await {
        Ok(_) => {},
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return FrameRead::Eof,
        Err(error) => return FrameRead::Fatal(error.into()),
    }
    let length = u32::from_le_bytes(header) as usize;
    if length == 0 || length > MAX_INCOMING_MESSAGE {
        return FrameRead::Fatal(anyhow!(
            "Invalid native messaging frame size: {length} bytes (limit is {MAX_INCOMING_MESSAGE})"
        ));
    }
    let mut body = vec![0_u8; length];
    if let Err(error) = reader.read_exact(&mut body).await {
        return FrameRead::Fatal(anyhow!("Truncated native messaging frame: {error}"));
    }
    match serde_json::from_slice::<Value>(&body) {
        Ok(value) if value.is_object() => FrameRead::Message(value),
        Ok(_) => FrameRead::Malformed(anyhow!("Native messaging frame is not a JSON object")),
        Err(error) => FrameRead::Malformed(anyhow!("Malformed native messaging frame: {error}")),
    }
}

async fn write_message<W: tokio::io::AsyncWrite + Unpin>(writer: &mut W, value: &Value) -> Result<()> {
    let mut body = serde_json::to_vec(value)?;
    if body.len() > MAX_OUTGOING_MESSAGE {
        // First try deduplicating cloned `subtitles` arrays across variants[1..], keeping subtitles on variants[0].
        let mut compacted = value.clone();
        if let Some(variants) = compacted.get_mut("data").and_then(|d| d.get_mut("variants")).and_then(Value::as_array_mut) {
            for variant in variants.iter_mut().skip(1) {
                if let Some(obj) = variant.as_object_mut() {
                    obj.remove("subtitles");
                }
            }
            body = serde_json::to_vec(&compacted)?;
        }
    }
    if body.len() > MAX_OUTGOING_MESSAGE {
        let fallback = if let Some(id) = value.get("id").and_then(Value::as_str) {
            json!({ "id": id, "ok": false, "error": "Response exceeded the 1 MiB native messaging limit. This page exposed too many formats to send to the browser at once; download it from the ThunderLoad desktop app instead." })
        } else {
            // Drop oversized push event without killing stdout pipe
            return Ok(());
        };
        body = serde_json::to_vec(&fallback)?;
    }
    writer.write_all(&(body.len() as u32).to_le_bytes()).await?;
    writer.write_all(&body).await?;
    writer.flush().await?;
    Ok(())
}

/// Waits for the next incoming frame, or for the stdout writer to
/// report a write failure. The writer task is the only one that can
/// see stdout break, and the main loop blocks here, so without this
/// select the host would keep waiting for frames whose replies
/// nobody can read until the extension times out. A writer failure
/// (or the writer going away) ends the loop so main shuts down
/// promptly instead. The failure arm is checked first when both
/// are ready, so one queued frame cannot delay the shutdown.
async fn next_incoming_message(
    incoming_rx: &mut mpsc::UnboundedReceiver<Value>,
    stdout_failed_rx: &mut watch::Receiver<bool>,
) -> Option<Value> {
    loop {
        tokio::select! {
            biased;
            result = stdout_failed_rx.changed() => {
                if result.is_err() || *stdout_failed_rx.borrow() {
                    return None;
                }
            }
            message = incoming_rx.recv() => return message,
        }
    }
}

/// Error response for one native request: `error` is the plain
/// label, `detail` (when present) is the raw underlying cause from
/// the engine, capped at 500 chars. Additive only: older extensions
/// ignore the extra field, newer ones render it under the label.
fn error_response(id: &str, error: &anyhow::Error) -> Value {
    // m15: the label goes through the same error_text funnel as
    // every other failure (job errors, subtitle download), so a
    // login-gated, gone, or server-error inspect reads as the plain
    // cause instead of the raw outermost message. The raw cause
    // still rides in `detail` below.
    let mut response = json!({"id": id, "ok": false, "error": error_text(error)});
    if let Some(detail) = error_detail(error) {
        response["detail"] = json!(detail);
    }
    response
}

fn output_name(value: Option<&Value>, fallback: &str) -> String {
    safe_filename(value.and_then(Value::as_str).unwrap_or(fallback), fallback)
}

/// Mirrors the extension's `withExtension` (background.js, same
/// known-extension list): only a KNOWN media/subtitle extension is
/// replaced. A bare `file_stem()` strips whatever follows the last
/// dot, so "my.video" became "my.mp4". A name with no extension, or
/// one ending in something that is not a media extension, keeps its
/// full name and gains the extension ("my.video.mp4").
fn with_extension(name: &str, extension: &str) -> String {
    const KNOWN_FILE_EXTENSIONS: &[&str] = &[
        "mp4", "mkv", "webm", "mov", "avi", "m4v", "ts", "m2ts", "mp3", "m4a", "aac", "opus", "flac",
        "wav", "ogg", "oga", "wmv", "flv", "3gp", "m3u8", "mpd", "vtt", "srt", "ass", "ssa",
    ];
    let trimmed = name.trim_end_matches('.');
    if trimmed.is_empty() {
        return format!(".{extension}");
    }
    match trimmed.rfind('.') {
        Some(dot) if dot > 0 && KNOWN_FILE_EXTENSIONS.contains(&trimmed[dot + 1..].to_lowercase().as_str()) => {
            format!("{}.{}", &trimmed[..dot], extension)
        }
        _ => format!("{trimmed}.{extension}"),
    }
}

fn timestamp_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default().as_millis() as u64
}

/// M-33: the scheme gate every URL-taking action shares. This is the
/// exact prefix check the five download actions already inline
/// (`download.start`, `video.download`, `dash.download`,
/// `hls.subtitles.download`, `ytdlp.download`); it is factored out
/// here so the two inspect actions use the identical check and the
/// predicate itself is unit-testable. The engine re-validates with
/// the full SSRF validator downstream, so this gate only has to
/// match the five: http(s) scheme, nothing else.
fn is_http_url(url: &str) -> bool {
    url.starts_with("http://") || url.starts_with("https://")
}

/// M-34: the format selector for `ytdlp.download`, built from the
/// message's `formatSelector` or, for older callers, from the
/// `representationId` / `audioRepresentationId` pair. An empty id
/// means "no such part", not a part literally named "" — the same
/// rule the DASH handler applies to an empty audio id. The old
/// inline build did `format!("{representation}+{audio}")` whenever
/// an audio id was present, so an empty representation with audio
/// `140` produced `"+140"`: the emptiness check below it passed,
/// the malformed selector was reserved a target path, registered
/// as a job, and only yt-dlp failed it later. The empty-representation
/// case now collapses to the bare audio id, which is a valid
/// audio-only selector (`download_page` treats a bare `140` as
/// audio-only and skips the merge step), and both-empty still yields
/// "" so the handler's "No format was selected" rejection fires
/// before any path reservation or job registration. A given
/// `formatSelector` passes through untouched — the M-30 panel/popup
/// fallback chain depends on it.
fn ytdlp_format_selector(message: &Value) -> String {
    match message.get("formatSelector").and_then(Value::as_str) {
        Some(selector) if !selector.trim().is_empty() => selector.to_string(),
        _ => {
            let representation = message
                .get("representationId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let audio = message
                .get("audioRepresentationId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            match (representation.is_empty(), audio.is_empty()) {
                (false, false) => format!("{representation}+{audio}"),
                (false, true) => representation.to_string(),
                (true, false) => audio.to_string(),
                (true, true) => String::new(),
            }
        }
    }
}

/// Builds the browser session for one native job from the message's
/// `session` object plus the top-level `referer` field.
///
/// SECURITY — the handoff is a bearer credential (the browser's cookies
/// for the download URL). It is validated against the download URL here
/// (cookies only ever go to their own origin; see `SessionHeaders` in
/// the engine) and the engine re-checks the origin on every request.
/// An invalid bundle is dropped and the download proceeds without it,
/// so an authenticated server fails visibly instead of silently
/// fetching the wrong thing. The session is never logged and never
/// leaves this machine: it is stored only in the job's own state file
/// (`.native-jobs/<id>.json`, read back by the desktop handover) and
/// in the job's checkpoint / jobs.json row.
fn message_session(message: &Value, url: &str, referer: Option<String>) -> Option<SessionHeaders> {
    let mut session: SessionHeaders = message.get("session")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default();
    // The top-level referer is authoritative: it overwrites any referer
    // already in the bundle, and a non-http(s) value is ignored.
    if let Some(referer) = referer {
        if let Some(with) = SessionHeaders::with_referer(Some(referer.as_str())) {
            session.referer = with.referer;
        }
    }
    if session.validate(url).is_err() {
        return None;
    }
    if session.is_empty() {
        return None;
    }
    Some(session)
}

async fn wait_native_job_control(
    receiver: &mut watch::Receiver<DownloadControl>,
    state: &mut Value,
    consume_pending_change: bool,
) -> Option<DownloadControl> {
    if consume_pending_change {
        if receiver.changed().await.is_err() { return None; }
        match *receiver.borrow() {
            DownloadControl::Running => return Some(DownloadControl::Running),
            DownloadControl::Cancelled => return Some(DownloadControl::Cancelled),
            DownloadControl::Paused => {}
        }
    } else if *receiver.borrow() == DownloadControl::Cancelled {
        return Some(DownloadControl::Cancelled);
    }
    let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(10));
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                state["updatedAt"] = json!(timestamp_ms());
                let _ = save_native_job_state(state).await;
            }
            changed = receiver.changed() => {
                if changed.is_err() { return None; }
                match *receiver.borrow() {
                    DownloadControl::Running => return Some(DownloadControl::Running),
                    DownloadControl::Cancelled => return Some(DownloadControl::Cancelled),
                    DownloadControl::Paused => {}
                }
            }
        }
    }
}

async fn save_native_job_state(state: &Value) -> Result<()> {
    let root = default_download_dir().join(".native-jobs");
    tokio::fs::create_dir_all(&root).await?;
    let id = safe_filename(state.get("id").and_then(Value::as_str).unwrap_or("job"), "job");
    let destination = root.join(format!("{id}.json"));
    let temporary = root.join(format!("{id}.{}.json.tmp", uuid::Uuid::new_v4().simple()));
    let status = state.get("status").and_then(Value::as_str);
    // MC2: the browser session is the resume credential. Scrub it only
    // on the two truly-terminal states — Completed (nothing left to
    // resume) and Cancelled (the checkpoint was deleted). Interrupted
    // and Failed jobs keep it: the desktop mirrors the state file into
    // JobStore on every poll (get_native_downloads → native_value_to_record
    // → upsert, a full replace), so scrubbing here would wipe the stored
    // handoff there too and a resume would lose its cookies. Paused
    // keeps it as well (a live Paused recording is terminal but its
    // session is harmless to keep; the scrub is about resume, not pause).
    let scrub_session = matches!(status, Some("Completed" | "Cancelled"));
    let bytes = if scrub_session {
        let mut scrubbed = state.clone();
        if let Some(obj) = scrubbed.as_object_mut() {
            obj.remove("session");
        }
        serde_json::to_vec(&scrubbed)?
    } else {
        serde_json::to_vec(state)?
    };
    #[cfg(unix)]
    {
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&temporary)
            .await?;
        file.write_all(&bytes).await?;
        file.flush().await?;
    }
    #[cfg(not(unix))]
    {
        tokio::fs::write(&temporary, &bytes).await?;
    }
    // Atomic replace: rename over the destination in one step (this
    // replaces the file on Windows and Unix alike). The old code
    // removed the destination first, leaving a microsecond window in
    // which the desktop's 1.5 s poll saw the file missing and dropped
    // the native items for one cycle (Gemini claim 13 flicker).
    #[cfg(target_os = "windows")]
    {
        let mut last_err = None;
        for delay in [0_u64, 20, 50, 100, 200] {
            if delay > 0 { tokio::time::sleep(std::time::Duration::from_millis(delay)).await; }
            match tokio::fs::rename(&temporary, &destination).await {
                Ok(()) => { last_err = None; break; }
                Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied || matches!(err.raw_os_error(), Some(5) | Some(32)) => { last_err = Some(err); }
                Err(err) => { let _ = tokio::fs::remove_file(&temporary).await; return Err(err.into()); }
            }
        }
        if let Some(err) = last_err {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(err.into());
        }
    }
    #[cfg(not(target_os = "windows"))]
    {
        if let Err(err) = tokio::fs::rename(&temporary, &destination).await {
            let _ = tokio::fs::remove_file(&temporary).await;
            return Err(err.into());
        }
    }
    Ok(())
}

async fn load_native_job_state(id: &str, fallback: Value) -> Value {
    let safe_id = safe_filename(id, "job");
    let path = default_download_dir().join(".native-jobs").join(format!("{safe_id}.json"));
    match tokio::fs::read(path).await {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or(fallback),
        Err(_) => fallback,
    }
}

fn native_job_state(id: &str, name: &str, url: &str, kind: &str) -> Value {
    json!({
        "id": id, "name": name, "url": url, "kind": kind,
        "status": "Downloading", "percent": 0.0, "downloaded": 0,
        "detail": "Started from browser extension", "createdAt": timestamp_ms(),
        "updatedAt": timestamp_ms()
    })
}

fn apply_native_progress(state: &mut Value, progress: &thunderload_engine::DownloadProgress) {
    state["downloaded"] = json!(progress.downloaded);
    state["total"] = progress.total.map(Value::from).unwrap_or(Value::Null);
    state["percent"] = progress.percent.map(Value::from).unwrap_or(Value::from(0));
    state["detail"] = json!(progress.phase);
    // Slice 7b (Gemini claim 14): segment counts ride the same state
    // file, so the desktop's native poll can show them in the
    // Inspector. Only written when the transfer reports them — a
    // sequential job's None must not wipe a previous value.
    if let (Some(done), Some(total)) = (progress.segments_done, progress.segments_total) {
        state["segmentsDone"] = json!(done);
        state["segmentsTotal"] = json!(total);
    }
    state["updatedAt"] = json!(timestamp_ms());
}

static RATE_LIMITER: OnceLock<Arc<GlobalRateLimiter>> = OnceLock::new();
static NATIVE_CONTROLS: OnceLock<Mutex<HashMap<String, watch::Sender<DownloadControl>>>> = OnceLock::new();

fn native_controls() -> &'static Mutex<HashMap<String, watch::Sender<DownloadControl>>> {
    NATIVE_CONTROLS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Set when stdin hits EOF and the host is draining for shutdown, so
/// a job task that is still resolving its output extension (HLS/DASH
/// register their control channel inside the task, after an async
/// lookup) does not register a fresh sender after the drain already
/// cleared the map — that sender would never be signalled and the
/// transfer would run on while main is trying to exit.
static NATIVE_SHUTDOWN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Registers a job's control sender unless the host is already
/// draining for shutdown. Returns false when draining (or when the
/// registry is poisoned); the caller must then abandon the job
/// instead of starting a transfer nobody will drain.
fn register_native_control(job_id: &str, sender: watch::Sender<DownloadControl>) -> bool {
    if NATIVE_SHUTDOWN.load(std::sync::atomic::Ordering::SeqCst) {
        return false;
    }
    native_controls()
        .lock()
        .map(|mut controls| {
            controls.insert(job_id.to_string(), sender);
        })
        .is_ok()
}

/// Drains all running jobs after stdin EOF (the browser closed, or
/// the extension disconnected). Without this, `main` returns while
/// job tasks are still mid-transfer and the Tokio runtime aborts
/// them: the partial file survives but the state file keeps saying
/// "Downloading" forever, so the desktop never offers Resume.
///
/// The signal is dropping every control sender, not sending
/// Cancelled: the engine treats a closed control channel as its N1
/// error mid-transfer ("partial checkpoint kept for Resume"), and a
/// job waiting in Paused/Failed sees `wait_native_job_control`
/// return None — both paths write status "Interrupted" and keep the
/// checkpoint. Sending Cancelled would be wrong here: the job loop
/// deletes the partial file on Cancelled. The join is bounded at
/// 30 s: a transfer notices the closed channel at its next chunk
/// boundary, but a stuck job must not wedge host exit forever.
async fn drain_native_jobs(handles: Vec<tokio::task::JoinHandle<()>>) {
    NATIVE_SHUTDOWN.store(true, std::sync::atomic::Ordering::SeqCst);
    if let Ok(mut controls) = native_controls().lock() {
        controls.clear();
    }
    if handles.is_empty() {
        return;
    }
    let _ = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        for handle in handles {
            let _ = handle.await;
        }
    })
    .await;
}

async fn cleanup_native_partial(target: &std::path::Path) {
    let _ = tokio::fs::remove_file(partial_download_path(target)).await;
    let _ = tokio::fs::remove_file(partial_download_metadata_path(target)).await;
    let _ = tokio::fs::remove_dir_all(hls_work_dir(target)).await;
    let _ = tokio::fs::remove_dir_all(dash_work_dir(target)).await;
    let _ = tokio::fs::remove_file(target).await;
}

fn start_native_job_control_watcher() {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(250));
        loop {
            interval.tick().await;
            let directory = default_download_dir().join(".native-jobs");
            let Ok(mut entries) = tokio::fs::read_dir(&directory).await else { continue; };
            while let Ok(Some(entry)) = entries.next_entry().await {
                if entry.path().extension().and_then(|value| value.to_str()) != Some("control") {
                    continue;
                }
                let Some(job_id) = entry.path().file_stem().and_then(|value| value.to_str()).map(str::to_owned) else {
                    let _ = tokio::fs::remove_file(entry.path()).await;
                    continue;
                };
                let Ok(action) = tokio::fs::read_to_string(entry.path()).await else {
                    // Transient Windows sharing violation while desktop renames — retry next tick.
                    continue;
                };
                let _ = tokio::fs::remove_file(entry.path()).await;
                let control = match action.trim() {
                    "pause" => Some(DownloadControl::Paused),
                    "resume" => Some(DownloadControl::Running),
                    "cancel" => Some(DownloadControl::Cancelled),
                    _ => None,
                };
                if let Some(control) = control {
                    if let Ok(controls) = native_controls().lock() {
                        if let Some(sender) = controls.get(&job_id) {
                            let _ = sender.send(control);
                        }
                    }
                }
            }
        }
    });
}

fn rate_limiter() -> Arc<GlobalRateLimiter> {
    RATE_LIMITER.get_or_init(|| Arc::new(GlobalRateLimiter::new())).clone()
}

/// Where the desktop app keeps its configuration (ffmpeg.path,
/// speed-limit.bytes), in Tauri's `app_config_dir` layout, so the host
/// reads exactly the files the desktop writes. The pure `_from` form is
/// what the tests pin; this wrapper reads the live environment.
fn desktop_config_dir_from(
    appdata: Option<&std::path::Path>,
    xdg_config_home: Option<&std::path::Path>,
    home: Option<&std::path::Path>,
) -> Option<std::path::PathBuf> {
    #[cfg(target_os = "windows")]
    {
        let _ = (xdg_config_home, home);
        appdata.map(|dir| dir.join("com.thunderload.desktop"))
    }
    #[cfg(target_os = "linux")]
    {
        let _ = appdata;
        xdg_config_home
            .filter(|dir| !dir.as_os_str().is_empty())
            .map(|dir| dir.join("com.thunderload.desktop"))
            .or_else(|| home.map(|dir| dir.join(".config").join("com.thunderload.desktop")))
    }
    #[cfg(target_os = "macos")]
    {
        let _ = (appdata, xdg_config_home);
        home.map(|dir| {
            dir.join("Library")
                .join("Application Support")
                .join("com.thunderload.desktop")
        })
    }
    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        let _ = (appdata, xdg_config_home, home);
        None
    }
}

fn desktop_config_dir() -> Option<std::path::PathBuf> {
    desktop_config_dir_from(
        std::env::var_os("APPDATA")
            .as_deref()
            .map(std::path::Path::new),
        std::env::var_os("XDG_CONFIG_HOME")
            .as_deref()
            .map(std::path::Path::new),
        std::env::var_os("HOME")
            .as_deref()
            .map(std::path::Path::new),
    )
}

async fn load_desktop_settings() -> bool {
    let mut has_saved_ffmpeg = false;
    if let Some(config_dir) = desktop_config_dir() {
        if let Ok(value) = tokio::fs::read_to_string(config_dir.join("ffmpeg.path")).await {
            let value = value.trim();
            if !value.is_empty() {
                // The saved path goes through the engine's RwLock
                // override (P1-27), never the process environment:
                // the env var stays a startup/read fallback only
                // (configured_ffmpeg_path reads it when no override
                // was ever set), so concurrent readers can never see
                // a half-written value.
                set_ffmpeg_override(Some(std::path::PathBuf::from(value)));
                has_saved_ffmpeg = true;
            }
        }
        if let Ok(value) = tokio::fs::read_to_string(config_dir.join("speed-limit.bytes")).await {
            if let Ok(limit) = value.trim().parse::<u64>() {
                rate_limiter().set_limit(limit);
            }
        }
    }
    has_saved_ffmpeg
}

/// Applies a new ffmpeg path through the engine's thread-safe
/// RwLock override (P1-27). The process environment is never written
/// here: `std::env::set_var`/`remove_var` are not thread-safe, and
/// the watcher, the desktop's set_ffmpeg_path and the engine's reads
/// all touched the same variable. A repeated write of the same value
/// is a cheap idempotent RwLock store, so no change guard is needed.
fn set_ffmpeg_env(value: Option<&str>) {
    set_ffmpeg_override(
        value
            .filter(|value| !value.is_empty())
            .map(std::path::PathBuf::from),
    );
}

fn start_desktop_settings_watcher(mut has_saved_ffmpeg: bool) {
    let limiter = rate_limiter();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(2));
        loop {
            interval.tick().await;
            let Some(config_dir) = desktop_config_dir() else {
                continue;
            };
            if let Ok(value) = tokio::fs::read_to_string(config_dir.join("speed-limit.bytes")).await {
                if let Ok(limit) = value.trim().parse::<u64>() {
                    limiter.set_limit(limit);
                }
            }
            match tokio::fs::read_to_string(config_dir.join("ffmpeg.path")).await {
                Ok(value) if !value.trim().is_empty() => {
                    set_ffmpeg_env(Some(value.trim()));
                    has_saved_ffmpeg = true;
                }
                Ok(_) => {
                    set_ffmpeg_env(None);
                    has_saved_ffmpeg = false;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound && has_saved_ffmpeg => {
                    // The user cleared the saved setting while this companion was running.
                    set_ffmpeg_env(None);
                    has_saved_ffmpeg = false;
                }
                Err(_) => {}
            }
        }
    });
}

#[tokio::main]
async fn main() -> Result<()> {
    let has_saved_ffmpeg = load_desktop_settings().await;
    start_desktop_settings_watcher(has_saved_ffmpeg);
    start_native_job_control_watcher();
    // Every state-writing download job task, so the stdin-EOF drain
    // below can join them (P1-30). One-shot inspect/subtitle tasks
    // are not tracked: they write no state file and their reply is
    // undeliverable once the browser is gone.
    let mut job_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    let (incoming_tx, mut incoming_rx) = mpsc::unbounded_channel::<Value>();
    let (outgoing_tx, mut outgoing_rx) = mpsc::unbounded_channel::<Value>();
    // Set by the stdout writer task when a reply cannot be written:
    // the only signal that reaches the main loop, which otherwise
    // blocks on stdin and would never notice stdout is gone.
    let (stdout_failed_tx, mut stdout_failed_rx) = watch::channel(false);

    // The reader owns a reply sender of its own so a bad frame can be
    // answered (and logged) instead of killing the host silently:
    // malformed JSON keeps the stream in sync, so the host reports
    // it and reads on; a bad size or cut-short body cannot be
    // resynced, so the host reports it best effort and shuts down.
    let reader_outgoing_tx = outgoing_tx.clone();
    tokio::spawn(async move {
        let mut stdin = tokio::io::stdin();
        loop {
            match read_message(&mut stdin).await {
                FrameRead::Message(message) => if incoming_tx.send(message).is_err() { break; },
                FrameRead::Eof => break,
                FrameRead::Malformed(error) => {
                    eprintln!("thunderload-host: malformed native messaging frame: {error}");
                    let reply = json!({"id": "unknown", "ok": false, "error": format!("Malformed native messaging frame: {error}")});
                    if reader_outgoing_tx.send(reply).is_err() { break; }
                }
                FrameRead::Fatal(error) => {
                    eprintln!("thunderload-host: fatal native messaging frame error: {error}");
                    let _ = reader_outgoing_tx.send(json!({"id": "unknown", "ok": false, "error": format!("Native messaging frame error: {error}")}));
                    break;
                }
            }
        }
    });
    // The reply channel stays unbounded on purpose: a reply sender
    // must never block a download or progress path, and every send
    // already fails at once when this receiver goes away. What
    // bounds it is the fail-fast below: once stdout breaks, main
    // stops producing replies instead of queueing them for a dead
    // reader.
    let writer_handle = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(message) = outgoing_rx.recv().await {
            if let Err(error) = write_message(&mut stdout, &message).await {
                eprintln!("thunderload-host: stdout write failed: {error}");
                NATIVE_SHUTDOWN.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = stdout_failed_tx.send(true);
                break;
            }
        }
    });

    while let Some(message) = next_incoming_message(&mut incoming_rx, &mut stdout_failed_rx).await {
        let id = message.get("id").and_then(Value::as_str).unwrap_or("unknown").to_string();
        let action = message.get("action").and_then(Value::as_str).unwrap_or("");
        match action {
            "ping" => {
                // Slice 7c (Gemini claim 13): the version is the package
                // version, not a hardcoded string that rots (it said
                // "0.1.0" while the repo was already 0.3.4).
                let _ = outgoing_tx.send(json!({"id": id, "ok": true, "data": {"name": "ThunderLoad Native Host", "version": env!("CARGO_PKG_VERSION")}}));
            }
            "video.inspect" => {
                let url = message.get("url").and_then(Value::as_str).unwrap_or("").to_string();
                let referer = message.get("referer").and_then(Value::as_str).map(str::to_string);
                // In-memory only: inspect never writes a state file.
                let session = message_session(&message, &url, referer);
                // M-33: same scheme gate as the five download actions —
                // a non-http(s) URL is rejected here, before any inspect
                // work is spawned, instead of reaching the engine.
                if !is_http_url(&url) {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Only HTTP and HTTPS video URLs are supported"}));
                    continue;
                }
                let tx = outgoing_tx.clone();
                tokio::spawn(async move {
                    match inspect_video(&url, session.as_ref()).await {
                        Ok(variants) => { let _ = tx.send(json!({"id": id, "ok": true, "data": {"variants": variants}})); }
                        Err(error) => { let _ = tx.send(error_response(&id, &error)); }
                    }
                });
            }
            "download.start" => {
                let url = message.get("url").and_then(Value::as_str).unwrap_or("").to_string();
                let filename = output_name(message.get("filename"), "download.bin");
                let referer = message.get("referer").and_then(Value::as_str).map(str::to_string);
                let session = message_session(&message, &url, referer);
                if !(url.starts_with("http://") || url.starts_with("https://")) {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Only HTTP and HTTPS download URLs are supported"}));
                    continue;
                }
                let target = match reserve_download_path(&default_download_dir().join(&filename)).await {
                    Ok(path) => path,
                    Err(error) => {
                        let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": error.to_string()}));
                        continue;
                    }
                };
                let job_id = uuid::Uuid::new_v4().to_string();
                let (control_tx, mut control_rx) = watch::channel(DownloadControl::Running);
                let registered = register_native_control(&job_id, control_tx);
                if !registered {
                    cleanup_native_partial(&target).await;
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Native download control registry is unavailable"}));
                    continue;
                }

                let tx = outgoing_tx.clone();
                let mut state = native_job_state(&job_id, &filename, &url, "direct");
                state["targetPath"] = json!(target.to_string_lossy().to_string());
                if let Some(session) = &session {
                    state["session"] = serde_json::to_value(session).unwrap_or(Value::Null);
                }
                let _ = save_native_job_state(&state).await;
                let _ = outgoing_tx.send(json!({"id": id, "ok": true, "data": {"accepted": true, "jobId": job_id}}));
                job_handles.retain(|h| !h.is_finished());
                job_handles.push(tokio::spawn(async move {
                    'job: loop {
                        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
                        let tx_progress = tx.clone();
                        let progress_job = job_id.clone();
                        let mut progress_state = load_native_job_state(&job_id, state.clone()).await;
                        let progress_handle = tokio::spawn(async move {
                            let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(10));
                            loop {
                                tokio::select! {
                                    _ = heartbeat.tick() => {
                                        progress_state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&progress_state).await;
                                    }
                                    progress = progress_rx.recv() => match progress {
                                        Some(progress) => {
                                            apply_native_progress(&mut progress_state, &progress);
                                            let _ = save_native_job_state(&progress_state).await;
                                            let _ = tx_progress.send(json!({"event": "download.progress", "jobId": progress_job, "progress": progress}));
                                        }
                                        None => break,
                                    }
                                }
                            }
                        });

                        let result = download_url_resumable(
                            &url, &target, session.as_ref(), control_rx.clone(),
                            rate_limiter(), progress_tx
                        ).await;
                        let _ = progress_handle.await;

                        match result {
                            Ok(DownloadOutcome::Completed) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Completed");
                                state["percent"] = json!(100);
                                state["detail"] = json!("Download complete");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.complete", "jobId": job_id, "path": target.to_string_lossy()}));
                                break 'job;
                            }
                            Ok(DownloadOutcome::Cancelled) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Cancelled");
                                state["detail"] = json!("Cancelled · partial file removed");
                                state["targetPath"] = Value::Null;
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                break 'job;
                            }
                            Ok(DownloadOutcome::Paused) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Paused");
                                state["detail"] = json!("Paused · partial checkpoint saved");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.paused", "jobId": job_id}));
                                match wait_native_job_control(&mut control_rx, &mut state, true).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["detail"] = json!("Resuming saved checkpoint");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial checkpoint kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                            Err(error) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Failed");
                                state["error"] = json!(error_text(&error));
                                // 1b M-A1: the detail rides beside the label, as the
                                // yt-dlp job does below, so the popup can show the
                                // real cause instead of the bare label.
                                if let Some(detail) = error_detail(&error) {
                                    state["errorDetail"] = json!(detail);
                                }
                                state["detail"] = json!("Transfer interrupted · partial checkpoint kept");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let mut error_event = json!({"event": "download.error", "jobId": job_id, "error": error_text(&error)});
                                if let Some(detail) = error_detail(&error) {
                                    error_event["detail"] = json!(detail);
                                }
                                let _ = tx.send(error_event);
                                // Retain the native control channel so the desktop
                                // queue can ask this browser job to Resume its checkpoint.
                                match wait_native_job_control(&mut control_rx, &mut state, false).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["error"] = Value::Null;
                                        state["errorDetail"] = Value::Null;
                                        state["detail"] = json!("Retrying from saved checkpoint");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial checkpoint kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                        }
                    }
                    if let Ok(mut controls) = native_controls().lock() {
                        controls.remove(&job_id);
                    }
                }));
            }
            "video.download" => {
                let url = message.get("url").and_then(Value::as_str).unwrap_or("").to_string();
                let referer = message.get("referer").and_then(Value::as_str).map(str::to_string);
                // Slice 4 (Gemini claim 4): the extension sends the
                // selected variant's media playlist URL as `url` and the
                // master playlist URL as `masterUrl` (Slice 3's yt-dlp
                // pages have no master, so masterUrl is absent there).
                // The engine resolves the master with the selection, so
                // the audio rendition the user picked is downloaded and
                // muxed in instead of silently dropped. A bare media
                // playlist (no masterUrl, or masterUrl == url) keeps the
                // old first-variant behaviour.
                let master_url = message.get("masterUrl").and_then(Value::as_str)
                    .filter(|value| !value.is_empty()).map(str::to_string)
                    .unwrap_or_else(|| url.clone());
                let audio_representation_id = message.get("audioRepresentationId").and_then(Value::as_str)
                    .filter(|value| !value.is_empty()).map(str::to_string);
                let selection = HlsSelection {
                    media_url: if master_url != url { Some(url.clone()) } else { None },
                    audio_group: audio_representation_id.clone(),
                };
                let session = message_session(&message, &url, referer.clone()).or_else(|| message_session(&message, &master_url, referer));
                let filename = output_name(message.get("filename"), "video");
                // Slice 6: a live recording. The engine polls the live
                // playlist and appends segments as they arrive; the
                // target is always .ts (live fMP4 is refused by the
                // engine) and there is no checkpoint to resume from, so
                // pause/cancel stop the recording and keep the partial
                // file — it is a valid recording of what arrived.
                let live = message.get("live").and_then(Value::as_bool).unwrap_or(false);
                if !(master_url.starts_with("http://") || master_url.starts_with("https://")) {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Only HTTP and HTTPS playlist URLs are supported"}));
                    continue;
                }
                let tx = outgoing_tx.clone();
                job_handles.retain(|h| !h.is_finished());
                job_handles.push(tokio::spawn(async move {
                    // Resolve the playlist first so the reserved target gets
                    // the right extension (ts for plain TS playlists, mp4 for
                    // fMP4) — the one-shot download did this, and reserving
                    // from the caller's filename alone would misname a TS
                    // stream as .mp4. Skipped for live: the resolver rejects
                    // live playlists, and a live recording is always .ts.
                    let extension = if live {
                        "ts".to_string()
                    } else {
                        match hls_output_extension(&master_url, &selection, session.as_ref()).await {
                            Ok(extension) => extension,
                            Err(error) => {
                                let _ = tx.send(error_response(&id, &error));
                                return;
                            }
                        }
                    };
                    let target = match reserve_download_path(&default_download_dir().join(with_extension(&filename, &extension))).await {
                        Ok(path) => path,
                        Err(error) => {
                            let _ = tx.send(json!({"id": id, "ok": false, "error": error.to_string()}));
                            return;
                        }
                    };
                    let job_id = uuid::Uuid::new_v4().to_string();
                    let (control_tx, mut control_rx) = watch::channel(DownloadControl::Running);
                    let registered = register_native_control(&job_id, control_tx);
                    if !registered {
                        cleanup_native_partial(&target).await;
                        let _ = tx.send(json!({"id": id, "ok": false, "error": "Native download control registry is unavailable"}));
                        return;
                    }

                    // The stored URL is the MASTER playlist, and the selection
                    // rides in the state: a desktop resume of this native job
                    // re-resolves the master with the same variant and audio
                    // instead of falling back to the first variant.
                    let mut state = native_job_state(&job_id, &filename, &master_url, "hls");
                    state["targetPath"] = json!(target.to_string_lossy().to_string());
                    if live {
                        state["live"] = json!(true);
                    }
                    if let Some(media_url) = &selection.media_url {
                        state["representationId"] = json!(media_url);
                    }
                    if let Some(audio_group) = &selection.audio_group {
                        state["audioRepresentationId"] = json!(audio_group);
                    }
                    if let Some(session) = &session {
                        state["session"] = serde_json::to_value(session).unwrap_or(Value::Null);
                    }
                    let _ = save_native_job_state(&state).await;
                    let _ = tx.send(json!({"id": id, "ok": true, "data": {"accepted": true, "jobId": job_id}}));
                    'job: loop {
                        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
                        let tx_progress = tx.clone();
                        let progress_job = job_id.clone();
                        let mut progress_state = load_native_job_state(&job_id, state.clone()).await;
                        let progress_handle = tokio::spawn(async move {
                            let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(10));
                            loop {
                                tokio::select! {
                                    _ = heartbeat.tick() => {
                                        progress_state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&progress_state).await;
                                    }
                                    progress = progress_rx.recv() => match progress {
                                        Some(progress) => {
                                            apply_native_progress(&mut progress_state, &progress);
                                            let _ = save_native_job_state(&progress_state).await;
                                            let _ = tx_progress.send(json!({"event": "download.progress", "jobId": progress_job, "progress": progress}));
                                        }
                                        None => break,
                                    }
                                }
                            }
                        });

                        let result = if live {
                            download_hls_live(
                                &master_url, &selection, &target, session.as_ref(), control_rx.clone(),
                                progress_tx, rate_limiter()
                            ).await
                        } else {
                            download_hls_resumable(
                                &master_url, &selection, &target, session.as_ref(), control_rx.clone(),
                                progress_tx, rate_limiter(), DEFAULT_RESUMABLE_CONNECTIONS
                            ).await
                        };
                        let _ = progress_handle.await;

                        match result {
                            Ok(DownloadOutcome::Completed) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Completed");
                                state["percent"] = json!(100);
                                state["detail"] = json!("Video download complete");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.complete", "jobId": job_id, "path": target.to_string_lossy()}));
                                break 'job;
                            }
                            Ok(DownloadOutcome::Cancelled) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Cancelled");
                                // Live: cancelling stops the recording and
                                // KEEPS the partial file — it is a valid
                                // recording of what arrived. VOD cancels
                                // remove the partial (the engine did that).
                                state["detail"] = json!(if live { "Recording stopped · partial file kept" } else { "Cancelled · partial file removed" });
                                state["targetPath"] = if live { json!(target.to_string_lossy().to_string()) } else { Value::Null };
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                break 'job;
                            }
                            Ok(DownloadOutcome::Paused) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Paused");
                                state["detail"] = json!(if live { "Paused · partial recording kept" } else { "Paused · partial checkpoint saved" });
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.paused", "jobId": job_id}));
                                // Live: a paused recording has no
                                // checkpoint to resume from, and resuming
                                // would truncate the partial and start a
                                // new recording over it — so pause is
                                // terminal here, and the partial is kept.
                                if live {
                                    break 'job;
                                }
                                match wait_native_job_control(&mut control_rx, &mut state, true).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["detail"] = json!("Resuming saved checkpoint");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial checkpoint kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                            Err(error) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Failed");
                                state["error"] = json!(error_text(&error));
                                // 1b M-A1: the detail rides beside the label, as the
                                // yt-dlp job does below, so the popup can show the
                                // real cause instead of the bare label.
                                if let Some(detail) = error_detail(&error) {
                                    state["errorDetail"] = json!(detail);
                                }
                                state["detail"] = json!("Video download interrupted · partial checkpoint kept");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let mut error_event = json!({"event": "download.error", "jobId": job_id, "error": error_text(&error)});
                                if let Some(detail) = error_detail(&error) {
                                    error_event["detail"] = json!(detail);
                                }
                                let _ = tx.send(error_event);
                                // Live: there is no checkpoint to retry
                                // from — a failed recording just fails,
                                // and the partial file stays where it is.
                                // Retrying would mean a new recording.
                                if live {
                                    break 'job;
                                }
                                // Retain the native control channel so the desktop
                                // queue can ask this browser job to Resume its checkpoint.
                                match wait_native_job_control(&mut control_rx, &mut state, false).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["error"] = Value::Null;
                                        state["errorDetail"] = Value::Null;
                                        state["detail"] = json!("Retrying from saved checkpoint");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial checkpoint kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                        }
                    }
                    if let Ok(mut controls) = native_controls().lock() {
                        controls.remove(&job_id);
                    }
                }));
            }
            // Slice 6: one-shot subtitle download for an HLS subtitle
            // media playlist (format "m3u8"). Single-file subtitles
            // (vtt/ttml/srt) never reach the host — the extension
            // downloads those directly. Errors go through the same
            // error_text funnel as every other job failure.
            "hls.subtitles.download" => {
                let url = message.get("playlistUrl").or_else(|| message.get("url")).and_then(Value::as_str).unwrap_or("").to_string();
                let referer = message.get("referer").and_then(Value::as_str).map(str::to_string);
                let session = message_session(&message, &url, referer);
                let filename = output_name(message.get("filename"), "subtitles.vtt");
                if !(url.starts_with("http://") || url.starts_with("https://")) {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Only HTTP and HTTPS subtitle playlist URLs are supported"}));
                    continue;
                }
                let target = match reserve_download_path(&default_download_dir().join(with_extension(&filename, "vtt"))).await {
                    Ok(path) => path,
                    Err(error) => {
                        let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": error.to_string()}));
                        continue;
                    }
                };
                let tx = outgoing_tx.clone();
                tokio::spawn(async move {
                    match download_hls_subtitles(&url, &target, session.as_ref(), rate_limiter()).await {
                        Ok(path) => {
                            let _ = tx.send(json!({"id": id, "ok": true, "data": {"path": path.to_string_lossy()}}));
                        }
                        Err(error) => {
                            let _ = tx.send(json!({"id": id, "ok": false, "error": error_text(&error)}));
                        }
                    }
                });
            }
            "dash.download" => {
                let url = message.get("url").and_then(Value::as_str).unwrap_or("").to_string();
                let referer = message.get("referer").and_then(Value::as_str).map(str::to_string);
                let session = message_session(&message, &url, referer);
                let filename = output_name(message.get("filename"), "video.mp4");
                let representation_id = message.get("representationId").and_then(Value::as_str).unwrap_or("").to_string();
                // The extension sends "" when there is no separate audio
                // rendition; an empty id must mean "no audio", not a
                // representation literally named "" (the old code passed
                // Some("") into the engine, so every video-only DASH
                // download from the browser failed looking for it).
                let audio_representation_id = message.get("audioRepresentationId").and_then(Value::as_str)
                    .filter(|value| !value.is_empty()).map(str::to_string);
                if representation_id.is_empty() {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Missing DASH representationId"}));
                    continue;
                }
                if !(url.starts_with("http://") || url.starts_with("https://")) {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Only HTTP and HTTPS DASH manifests are supported"}));
                    continue;
                }
                let tx = outgoing_tx.clone();
                job_handles.retain(|h| !h.is_finished());
                job_handles.push(tokio::spawn(async move {
                    let extension = match dash_output_extension(&url, &representation_id, audio_representation_id.as_deref(), session.as_ref()).await {
                        Ok(extension) => extension,
                        Err(error) => {
                            let _ = tx.send(json!({"id": id, "ok": false, "error": error.to_string()}));
                            return;
                        }
                    };
                    let target = match reserve_download_path(&default_download_dir().join(with_extension(&filename, &extension))).await {
                        Ok(path) => path,
                        Err(error) => {
                            let _ = tx.send(json!({"id": id, "ok": false, "error": error.to_string()}));
                            return;
                        }
                    };
                    let job_id = uuid::Uuid::new_v4().to_string();
                    let (control_tx, mut control_rx) = watch::channel(DownloadControl::Running);
                    let registered = register_native_control(&job_id, control_tx);
                    if !registered {
                        cleanup_native_partial(&target).await;
                        let _ = tx.send(json!({"id": id, "ok": false, "error": "Native download control registry is unavailable"}));
                        return;
                    }

                    let mut state = native_job_state(&job_id, &filename, &url, "dash");
                    state["targetPath"] = json!(target.to_string_lossy().to_string());
                    if let Some(session) = &session {
                        state["session"] = serde_json::to_value(session).unwrap_or(Value::Null);
                    }
                    state["representationId"] = json!(representation_id);
                    state["audioRepresentationId"] = audio_representation_id.clone().map(Value::from).unwrap_or(Value::Null);
                    let _ = save_native_job_state(&state).await;
                    let _ = tx.send(json!({"id": id, "ok": true, "data": {"accepted": true, "jobId": job_id}}));
                    'job: loop {
                        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
                        let tx_progress = tx.clone();
                        let progress_job = job_id.clone();
                        let mut progress_state = load_native_job_state(&job_id, state.clone()).await;
                        let progress_handle = tokio::spawn(async move {
                            let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(10));
                            loop {
                                tokio::select! {
                                    _ = heartbeat.tick() => {
                                        progress_state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&progress_state).await;
                                    }
                                    progress = progress_rx.recv() => match progress {
                                        Some(progress) => {
                                            apply_native_progress(&mut progress_state, &progress);
                                            let _ = save_native_job_state(&progress_state).await;
                                            let _ = tx_progress.send(json!({"event": "download.progress", "jobId": progress_job, "progress": progress}));
                                        }
                                        None => break,
                                    }
                                }
                            }
                        });

                        let result = download_dash_resumable(
                            &url, &representation_id, audio_representation_id.as_deref(), &target,
                            session.as_ref(), control_rx.clone(), progress_tx, rate_limiter(), DEFAULT_RESUMABLE_CONNECTIONS
                        ).await;
                        let _ = progress_handle.await;

                        match result {
                            Ok(DownloadOutcome::Completed) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Completed");
                                state["percent"] = json!(100);
                                state["detail"] = json!("DASH video download complete");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.complete", "jobId": job_id, "path": target.to_string_lossy()}));
                                break 'job;
                            }
                            Ok(DownloadOutcome::Cancelled) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Cancelled");
                                state["detail"] = json!("Cancelled · partial file removed");
                                state["targetPath"] = Value::Null;
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                break 'job;
                            }
                            Ok(DownloadOutcome::Paused) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Paused");
                                state["detail"] = json!("Paused · partial checkpoint saved");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.paused", "jobId": job_id}));
                                match wait_native_job_control(&mut control_rx, &mut state, true).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["detail"] = json!("Resuming saved checkpoint");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial checkpoint kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                            Err(error) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Failed");
                                state["error"] = json!(error_text(&error));
                                // 1b M-A1: the detail rides beside the label, as the
                                // yt-dlp job does below, so the popup can show the
                                // real cause instead of the bare label.
                                if let Some(detail) = error_detail(&error) {
                                    state["errorDetail"] = json!(detail);
                                }
                                state["detail"] = json!("DASH download interrupted · partial checkpoint kept");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let mut error_event = json!({"event": "download.error", "jobId": job_id, "error": error_text(&error)});
                                if let Some(detail) = error_detail(&error) {
                                    error_event["detail"] = json!(detail);
                                }
                                let _ = tx.send(error_event);
                                // Retain the native control channel so the desktop
                                // queue can ask this browser job to Resume its checkpoint.
                                match wait_native_job_control(&mut control_rx, &mut state, false).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["error"] = Value::Null;
                                        state["errorDetail"] = Value::Null;
                                        state["detail"] = json!("Retrying from saved checkpoint");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial checkpoint kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                        }
                    }
                    if let Ok(mut controls) = native_controls().lock() {
                        controls.remove(&job_id);
                    }
                }));
            }
            // Slice 3: yt-dlp routing for YouTube/social pages.
            // The extension sends the PAGE URL (never a sniffed media
            // URL); the engine inspects it with yt-dlp and maps the
            // formats onto the panel's VideoVariant rows. A missing
            // tool is a typed ToolsMissing, not a plain failure — the
            // extension answers it with the consent UI (named tool +
            // direct download button), not an error toast.
            "ytdlp.inspect" => {
                let url = message.get("url").and_then(Value::as_str).unwrap_or("").to_string();
                let referer = message.get("referer").and_then(Value::as_str).map(str::to_string);
                // Slice 6: `generic` asks yt-dlp for its generic
                // extractor — the fallback when sniffing and the normal
                // inspect found nothing usable for the page. The result
                // carries `generic: true` so the caller never lets it
                // overwrite a real inspect.
                let generic = message.get("generic").and_then(Value::as_bool).unwrap_or(false);
                let session = message_session(&message, &url, referer);
                // M-33: same scheme gate as the five download actions —
                // a non-http(s) URL is rejected here, before yt-dlp is
                // ever invoked, instead of reaching the engine.
                if !is_http_url(&url) {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Only HTTP and HTTPS page URLs are supported"}));
                    continue;
                }
                let tx = outgoing_tx.clone();
                tokio::spawn(async move {
                    match inspect_page_with(&url, session.as_ref(), generic).await {
                        Ok(inspected) => {
                            let _ = tx.send(json!({"id": id, "ok": true, "data": {"title": inspected.title, "variants": inspected.variants, "generic": inspected.generic}}));
                        }
                        Err(error) => {
                            if let Some(missing) = error.downcast_ref::<ToolsMissing>() {
                                let tools: Vec<&str> = missing.tools.iter().map(|tool| tool.id()).collect();
                                let mut response = error_response(&id, &error);
                                response["toolsMissing"] = json!(tools);
                                let _ = tx.send(response);
                            } else {
                                let _ = tx.send(error_response(&id, &error));
                            }
                        }
                    }
                });
            }
            "ytdlp.tools_status" => {
                let tx = outgoing_tx.clone();
                tokio::spawn(async move {
                    let ytdlp = tool_status(YtDlpTool::YtDlp).await;
                    let deno = tool_status(YtDlpTool::Deno).await;
                    let _ = tx.send(json!({"id": id, "ok": true, "data": {"ytdlp": ytdlp, "deno": deno, "toolsDir": tools_dir().to_string_lossy()}}));
                });
            }
            // On-demand tool download (option b). The caller already
            // has explicit consent (the user tapped the download
            // button); progress is streamed as ytdlp.tool_progress
            // events so the UI can show "yt-dlp download ho raha hai
            // — 45%". The download is SHA256-verified in the engine
            // before the file becomes the tool.
            "ytdlp.ensure_tool" => {
                let tool_id = message.get("tool").and_then(Value::as_str).unwrap_or("").to_string();
                let Some(tool) = YtDlpTool::from_id(&tool_id) else {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Unknown tool"}));
                    continue;
                };
                let tx = outgoing_tx.clone();
                tokio::spawn(async move {
                    let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<ToolDownloadProgress>();
                    let tx_progress = tx.clone();
                    let progress_handle = tokio::spawn(async move {
                        while let Some(progress) = progress_rx.recv().await {
                            let _ = tx_progress.send(json!({"event": "ytdlp.tool_progress", "tool": progress.tool.id(), "downloaded": progress.downloaded, "total": progress.total, "percent": progress.percent, "speedBps": progress.speed_bps, "etaSecs": progress.eta_secs}));
                        }
                    });
                    match ensure_tool(tool, Some(progress_tx)).await {
                        Ok(path) => {
                            let _ = progress_handle.await;
                            let _ = tx.send(json!({"id": id, "ok": true, "data": {"tool": tool.id(), "path": path.to_string_lossy()}}));
                        }
                        Err(error) => {
                            let _ = progress_handle.await;
                            let _ = tx.send(json!({"id": id, "ok": false, "error": error.to_string()}));
                        }
                    }
                });
            }
            "ytdlp.check_update" => {
                let tx = outgoing_tx.clone();
                tokio::spawn(async move {
                    match check_ytdlp_update().await {
                        Ok(message) => {
                            let _ = tx.send(json!({"id": id, "ok": true, "data": {"message": message}}));
                        }
                        Err(error) => {
                            if let Some(missing) = error.downcast_ref::<ToolsMissing>() {
                                let tools: Vec<&str> = missing.tools.iter().map(|tool| tool.id()).collect();
                                let mut response = error_response(&id, &error);
                                response["toolsMissing"] = json!(tools);
                                let _ = tx.send(response);
                            } else {
                                let _ = tx.send(error_response(&id, &error));
                            }
                        }
                    }
                });
            }
            "ytdlp.download" => {
                let url = message.get("url").and_then(Value::as_str).unwrap_or("").to_string();
                let referer = message.get("referer").and_then(Value::as_str).map(str::to_string);
                let session = message_session(&message, &url, referer);
                let filename = output_name(message.get("filename"), "video.mp4");
                // The panel sends the format selector directly; older
                // callers send representation ids instead (M-34).
                let format_selector = ytdlp_format_selector(&message);
                if !(url.starts_with("http://") || url.starts_with("https://")) {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Only HTTP and HTTPS page URLs are supported"}));
                    continue;
                }
                if format_selector.trim().is_empty() {
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "No format was selected for this download"}));
                    continue;
                }
                let target = match reserve_download_path(&default_download_dir().join(&filename)).await {
                    Ok(path) => path,
                    Err(error) => {
                        let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": error.to_string()}));
                        continue;
                    }
                };
                let job_id = uuid::Uuid::new_v4().to_string();
                let (control_tx, mut control_rx) = watch::channel(DownloadControl::Running);
                let registered = register_native_control(&job_id, control_tx);
                if !registered {
                    cleanup_native_partial(&target).await;
                    let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Native download control registry is unavailable"}));
                    continue;
                }
                let tx = outgoing_tx.clone();
                let mut state = native_job_state(&job_id, &filename, &url, "ytdlp");
                state["targetPath"] = json!(target.to_string_lossy().to_string());
                state["formatSelector"] = json!(format_selector);
                if let Some(session) = &session {
                    state["session"] = serde_json::to_value(session).unwrap_or(Value::Null);
                }
                let _ = save_native_job_state(&state).await;
                let _ = outgoing_tx.send(json!({"id": id, "ok": true, "data": {"accepted": true, "jobId": job_id}}));
                job_handles.retain(|h| !h.is_finished());
                job_handles.push(tokio::spawn(async move {
                    'job: loop {
                        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
                        let tx_progress = tx.clone();
                        let progress_job = job_id.clone();
                        let mut progress_state = load_native_job_state(&job_id, state.clone()).await;
                        let progress_handle = tokio::spawn(async move {
                            let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(10));
                            loop {
                                tokio::select! {
                                    _ = heartbeat.tick() => {
                                        progress_state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&progress_state).await;
                                    }
                                    progress = progress_rx.recv() => match progress {
                                        Some(progress) => {
                                            apply_native_progress(&mut progress_state, &progress);
                                            let _ = save_native_job_state(&progress_state).await;
                                            let _ = tx_progress.send(json!({"event": "download.progress", "jobId": progress_job, "progress": progress}));
                                        }
                                        None => break,
                                    }
                                }
                            }
                        });

                        let result = download_page(
                            &url, &format_selector, &target, session.as_ref(), control_rx.clone(), progress_tx
                        ).await;
                        let _ = progress_handle.await;

                        match result {
                            Ok((DownloadOutcome::Completed, produced)) => {
                                let final_path = produced.unwrap_or_else(|| target.clone());
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Completed");
                                state["percent"] = json!(100);
                                state["detail"] = json!("Download complete");
                                state["targetPath"] = json!(final_path.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.complete", "jobId": job_id, "path": final_path.to_string_lossy()}));
                                break 'job;
                            }
                            Ok((DownloadOutcome::Cancelled, _)) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Cancelled");
                                state["detail"] = json!("Cancelled · partial file removed");
                                state["targetPath"] = Value::Null;
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                break 'job;
                            }
                            Ok((DownloadOutcome::Paused, _)) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Paused");
                                state["detail"] = json!("Paused · partial file kept for resume");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let _ = tx.send(json!({"event": "download.paused", "jobId": job_id}));
                                match wait_native_job_control(&mut control_rx, &mut state, true).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["detail"] = json!("Resuming with yt-dlp");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial files kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                            Err(error) => {
                                state = load_native_job_state(&job_id, state).await;
                                state["status"] = json!("Failed");
                                state["error"] = json!(error_text(&error));
                                // Detail rides beside the label, never in
                                // place of it: state["detail"] stays the
                                // phase text ("Download interrupted...").
                                if let Some(detail) = error_detail(&error) {
                                    state["errorDetail"] = json!(detail);
                                }
                                state["detail"] = json!("Download interrupted · partial files kept");
                                state["targetPath"] = json!(target.to_string_lossy().to_string());
                                state["updatedAt"] = json!(timestamp_ms());
                                let _ = save_native_job_state(&state).await;
                                let mut error_event = json!({"event": "download.error", "jobId": job_id, "error": error_text(&error)});
                                if let Some(detail) = error_detail(&error) {
                                    error_event["detail"] = json!(detail);
                                }
                                let _ = tx.send(error_event);
                                match wait_native_job_control(&mut control_rx, &mut state, false).await {
                                    Some(DownloadControl::Running) => {
                                        state["status"] = json!("Downloading");
                                        state["error"] = Value::Null;
                                        state["errorDetail"] = Value::Null;
                                        state["detail"] = json!("Retrying with yt-dlp");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        continue 'job;
                                    }
                                    Some(DownloadControl::Cancelled) => {
                                        cleanup_native_partial(&target).await;
                                        state["status"] = json!("Cancelled");
                                        state["detail"] = json!("Cancelled · partial file removed");
                                        state["targetPath"] = Value::Null;
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        let _ = tx.send(json!({"event": "download.cancelled", "jobId": job_id}));
                                        break 'job;
                                    }
                                    Some(DownloadControl::Paused) => unreachable!(),
                                    None => {
                                        state["status"] = json!("Interrupted");
                                        state["detail"] = json!("Browser companion disconnected; partial files kept");
                                        state["updatedAt"] = json!(timestamp_ms());
                                        let _ = save_native_job_state(&state).await;
                                        break 'job;
                                    }
                                }
                            }
                        }
                    }
                    if let Ok(mut controls) = native_controls().lock() {
                        controls.remove(&job_id);
                    }
                }));
            }
            _ => {
                let _ = outgoing_tx.send(json!({"id": id, "ok": false, "error": "Unknown action"}));
            }
        }
    }
    // The message loop ended: stdin hit EOF, the reader hit a fatal
    // frame error, or stdout broke, so the browser is gone or cannot
    // hear replies. Signal every running job and wait for each one
    // to write its final ("Interrupted") state file before main
    // returns and the runtime aborts the spawned tasks (P1-30).
    drain_native_jobs(job_handles).await;
    // Then let the writer flush whatever replies are still queued,
    // including a fatal frame error report, before main returns and
    // the runtime aborts it: without this the reply is usually lost,
    // because the drain above returns at once when no jobs run.
    // Bounded at 5 s so a stuck one-shot task holding a reply
    // sender cannot wedge host exit.
    drop(outgoing_tx);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), writer_handle).await;
    if *stdout_failed_rx.borrow() {
        // Stdout broke: the reader task is still parked in a blocking
        // stdin read, and dropping the runtime waits on that read
        // while stdin stays open, so the process would linger even
        // though main has finished. Every reply is flushed and every
        // job is drained by now, so exit directly instead.
        std::process::exit(0);
    }
    Ok(())
}

#[cfg(test)]
mod config_dir_tests {
    use super::desktop_config_dir_from;
    use anyhow::anyhow;
    use std::path::{Path, PathBuf};
    use thunderload_engine::error_text;

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_config_dir_prefers_xdg_config_home() {
        assert_eq!(
            desktop_config_dir_from(None, Some(Path::new("/xdg")), Some(Path::new("/home/u"))),
            Some(PathBuf::from("/xdg/com.thunderload.desktop"))
        );
        assert_eq!(
            desktop_config_dir_from(None, None, Some(Path::new("/home/u"))),
            Some(PathBuf::from("/home/u/.config/com.thunderload.desktop"))
        );
        // An empty XDG_CONFIG_HOME falls back to ~/.config (the dirs
        // crate treats it as unset).
        assert_eq!(
            desktop_config_dir_from(None, Some(Path::new("")), Some(Path::new("/home/u"))),
            Some(PathBuf::from("/home/u/.config/com.thunderload.desktop"))
        );
        assert_eq!(desktop_config_dir_from(None, None, None), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_config_dir_is_library_application_support() {
        assert_eq!(
            desktop_config_dir_from(None, None, Some(Path::new("/Users/u"))),
            Some(PathBuf::from(
                "/Users/u/Library/Application Support/com.thunderload.desktop"
            ))
        );
        assert_eq!(desktop_config_dir_from(None, None, None), None);
    }

    #[cfg(target_os = "windows")]
    #[test]
    fn windows_config_dir_is_appdata() {
        assert_eq!(
            desktop_config_dir_from(Some(Path::new("C:/Users/u/AppData/Roaming")), None, None),
            Some(PathBuf::from(
                "C:/Users/u/AppData/Roaming/com.thunderload.desktop"
            ))
        );
        assert_eq!(desktop_config_dir_from(None, None, None), None);
    }

    /// Slice 5: a non-auth failure keeps its own message (the 403
    /// relabelling is covered by the engine tests of
    /// `auth_failure_label`, which this helper calls).
    #[test]
    fn error_text_keeps_non_auth_errors_unchanged() {
        assert_eq!(error_text(&anyhow!("boom")), "boom");
        assert_eq!(
            error_text(&anyhow!("Download server returned HTTP 500")),
            "Download server returned HTTP 500"
        );
    }

    /// P1-27: the process environment is a startup/read fallback
    /// only — `set_ffmpeg_env` routes through the engine's RwLock
    /// override and must never write (or remove) THUNDERLOAD_FFMPEG,
    /// whatever value it is given. The old guard test asserted the
    /// opposite (env writes on change), so it is gone with the
    /// `ffmpeg_env_needs_update` helper it tested.
    #[test]
    fn ffmpeg_env_set_never_touches_process_env() {
        use super::set_ffmpeg_env;
        let original = std::env::var_os("THUNDERLOAD_FFMPEG");
        std::env::set_var("THUNDERLOAD_FFMPEG", "/usr/bin/ffmpeg");
        set_ffmpeg_env(Some("/bin/ffmpeg"));
        assert_eq!(
            std::env::var_os("THUNDERLOAD_FFMPEG").as_deref(),
            Some(std::ffi::OsStr::new("/usr/bin/ffmpeg"))
        );
        set_ffmpeg_env(None);
        assert_eq!(
            std::env::var_os("THUNDERLOAD_FFMPEG").as_deref(),
            Some(std::ffi::OsStr::new("/usr/bin/ffmpeg"))
        );
        match original {
            Some(value) => std::env::set_var("THUNDERLOAD_FFMPEG", value),
            None => std::env::remove_var("THUNDERLOAD_FFMPEG"),
        }
    }

    /// Slice 7c (Gemini claim 13): a concurrent reader must never see
    /// the state file missing while saves are in flight. The old code
    /// removed the destination before renaming the temp over it, so a
    /// reader polling every 1.5 s could catch the gap and drop the
    /// native items for one cycle; rename-over replaces atomically.
    #[test]
    fn native_job_state_save_never_leaves_a_missing_file_window() {
        use super::{default_download_dir, save_native_job_state};
        use serde_json::json;
        let home = std::env::temp_dir().join(format!("thunderload-host-atomic-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&home).unwrap();
        let original_home = std::env::var_os("HOME");
        let original_userprofile = std::env::var_os("USERPROFILE");
        std::env::set_var("HOME", &home);
        // Windows resolves the download dir from USERPROFILE, not
        // HOME (engine default_download_dir) — set both so the saves
        // land under the temp dir on every OS. Without this the 501
        // saves succeed under the real profile's Downloads while the
        // test reads a temp-HOME path that was never created.
        std::env::set_var("USERPROFILE", &home);
        // Derive the destination from the same function the saves
        // use, so the test can never read a different path than the
        // production code writes.
        let destination = default_download_dir()
            .join(".native-jobs")
            .join("atomic-test.json");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // Prime the file BEFORE the reader starts, so a miss can only
        // come from a save — the gap under test only exists on re-saves.
        runtime.block_on(async {
            save_native_job_state(&json!({"id": "atomic-test", "n": 0})).await.unwrap();
        });
        let reader_destination = destination.clone();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_reader = stop.clone();
        let missing = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let missing_reader = missing.clone();
        let reader = std::thread::spawn(move || {
            while !stop_reader.load(std::sync::atomic::Ordering::Relaxed) {
                match std::fs::read(&reader_destination) {
                    Ok(bytes) => {
                        // Every read that lands must be a complete,
                        // valid state file — never a torn write.
                        let value: serde_json::Value =
                            serde_json::from_slice(&bytes).expect("state file must stay valid JSON");
                        assert_eq!(value["id"], "atomic-test");
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        missing_reader.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    Err(_) => {}
                }
            }
        });
        runtime.block_on(async {
            for n in 1..=500 {
                save_native_job_state(&json!({"id": "atomic-test", "n": n})).await.unwrap();
            }
        });
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        reader.join().unwrap();
        let final_state: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&destination).unwrap()).unwrap();
        assert_eq!(final_state["n"], 500);
        assert_eq!(
            missing.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "the destination file must never be missing during saves"
        );
        match original_home {
            Some(value) => std::env::set_var("HOME", value),
            None => std::env::remove_var("HOME"),
        }
        match original_userprofile {
            Some(value) => std::env::set_var("USERPROFILE", value),
            None => std::env::remove_var("USERPROFILE"),
        }
        let _ = std::fs::remove_dir_all(&home);
    }
}

#[cfg(test)]
mod frame_tests {
    use super::{read_message, write_message, FrameRead, MAX_INCOMING_MESSAGE};
    use serde_json::json;
    use std::io::Cursor;

    fn frame(body: &[u8]) -> Vec<u8> {
        let mut bytes = (body.len() as u32).to_le_bytes().to_vec();
        bytes.extend_from_slice(body);
        bytes
    }

    fn header_only(length: u32) -> Vec<u8> {
        length.to_le_bytes().to_vec()
    }

    #[tokio::test]
    async fn valid_frame_reads_message() {
        let mut reader = Cursor::new(frame(br#"{"id": "1", "action": "ping"}"#));
        match read_message(&mut reader).await {
            FrameRead::Message(value) => assert_eq!(value["action"], "ping"),
            other => panic!("expected Message, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn clean_eof_returns_eof() {
        let mut reader = Cursor::new(Vec::new());
        match read_message(&mut reader).await {
            FrameRead::Eof => {},
            other => panic!("expected Eof, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn malformed_json_is_recoverable_and_stream_stays_in_sync() {
        let mut bytes = frame(b"{not json");
        bytes.extend_from_slice(&frame(br#"{"id": "2", "action": "ping"}"#));
        let mut reader = Cursor::new(bytes);
        match read_message(&mut reader).await {
            FrameRead::Malformed(error) => assert!(
                error.to_string().contains("Malformed"),
                "unexpected error: {error}"
            ),
            other => panic!("expected Malformed, got {other:?}"),
        }
        match read_message(&mut reader).await {
            FrameRead::Message(value) => assert_eq!(value["id"], "2"),
            other => panic!("expected Message after malformed frame, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn non_object_frame_is_malformed_not_fatal() {
        let mut bytes = frame(b"[1, 2]");
        bytes.extend_from_slice(&frame(br#"{"id": "3", "action": "ping"}"#));
        let mut reader = Cursor::new(bytes);
        match read_message(&mut reader).await {
            FrameRead::Malformed(_) => {},
            other => panic!("expected Malformed, got {other:?}"),
        }
        match read_message(&mut reader).await {
            FrameRead::Message(value) => assert_eq!(value["id"], "3"),
            other => panic!("expected Message after non-object frame, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn oversize_frame_is_fatal() {
        let mut reader = Cursor::new(header_only(MAX_INCOMING_MESSAGE as u32 + 1));
        match read_message(&mut reader).await {
            FrameRead::Fatal(error) => assert!(
                error.to_string().contains("Invalid native messaging frame size"),
                "unexpected error: {error}"
            ),
            other => panic!("expected Fatal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn zero_length_frame_is_fatal() {
        let mut reader = Cursor::new(header_only(0));
        match read_message(&mut reader).await {
            FrameRead::Fatal(_) => {},
            other => panic!("expected Fatal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn truncated_body_is_fatal() {
        let mut bytes = header_only(10);
        bytes.extend_from_slice(b"abc");
        let mut reader = Cursor::new(bytes);
        match read_message(&mut reader).await {
            FrameRead::Fatal(error) => assert!(
                error.to_string().contains("Truncated"),
                "unexpected error: {error}"
            ),
            other => panic!("expected Fatal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn write_message_frames_reply_with_length_prefix() {
        let mut output = Cursor::new(Vec::new());
        write_message(&mut output, &json!({"id": "1", "ok": true})).await.unwrap();
        let written = output.into_inner();
        let length = u32::from_le_bytes(written[..4].try_into().unwrap()) as usize;
        assert_eq!(length, written.len() - 4);
        let value: serde_json::Value = serde_json::from_slice(&written[4..]).unwrap();
        assert_eq!(value["ok"], true);
    }
}

#[cfg(test)]
mod reply_failure_tests {
    use super::next_incoming_message;
    use tokio::sync::{mpsc, watch};

    #[tokio::test]
    async fn writer_failure_signal_wakes_waiting_main() {
        let (_tx, mut rx) = mpsc::unbounded_channel::<serde_json::Value>();
        let (fail_tx, mut fail_rx) = watch::channel(false);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let _ = fail_tx.send(true);
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            next_incoming_message(&mut rx, &mut fail_rx),
        )
        .await;
        assert!(result.is_ok(), "next_incoming_message did not wake on writer failure signal");
        assert!(result.unwrap().is_none(), "expected None on writer failure");
    }
}

#[cfg(test)]
mod scheme_gate_tests {
    use super::is_http_url;

    /// M-33: the scheme gate `video.inspect` and `ytdlp.inspect`
    /// share with the five download actions must reject exactly the
    /// URLs the audit names — file, ftp, and empty — for both
    /// actions, since both handlers call this one predicate.
    #[test]
    fn inspect_scheme_gate_rejects_file_ftp_and_empty() {
        for url in ["file:///etc/passwd", "ftp://example.com/video.mp4", ""] {
            assert!(
                !is_http_url(url),
                "{url:?} must be rejected by the inspect scheme gate"
            );
        }
    }

    #[test]
    fn inspect_scheme_gate_accepts_http_and_https() {
        for url in [
            "http://example.com/video.mp4",
            "https://example.com/page",
            "https://example.com/master.m3u8?token=abc",
        ] {
            assert!(
                is_http_url(url),
                "{url:?} must pass the inspect scheme gate"
            );
        }
    }

    /// The gate is the five actions' prefix check verbatim, so it
    /// rejects the same edge cases they do — an uppercase scheme and
    /// a blob:/data: URL are not http(s) here, and the extension
    /// never classifies blob:/data: links as inspectable sources
    /// (content.js: "data:/blob: links never classify"), so nothing
    /// legitimate is lost.
    #[test]
    fn inspect_scheme_gate_matches_the_five_actions_on_edges() {
        for url in [
            "HTTP://example.com/video.mp4",
            "http:/example.com/video.mp4",
            "blob:https://example.com/550e8400-e29b-41d4-a716-446655440000",
            "data:text/html,hello",
            "/relative/path.m3u8",
            "example.com/video.mp4",
        ] {
            assert!(
                !is_http_url(url),
                "{url:?} must be rejected, matching the five download actions"
            );
        }
    }
}

#[cfg(test)]
mod ytdlp_selector_tests {
    use super::ytdlp_format_selector;
    use serde_json::json;

    /// M-34: the reported case — an empty representation with audio
    /// `140` must become the bare audio id, never `"+140"`. A bare
    /// `140` is a valid audio-only selector (the engine's
    /// `is_audio_only_selector` accepts it and skips the merge
    /// step), so the download proceeds as audio-only instead of
    /// failing inside yt-dlp after a path and a job were reserved.
    #[test]
    fn empty_representation_with_audio_is_bare_audio_id() {
        let message = json!({"representationId": "", "audioRepresentationId": "140"});
        assert_eq!(ytdlp_format_selector(&message), "140");
        assert!(
            !ytdlp_format_selector(&message).starts_with('+'),
            "selector must never start with '+'"
        );
    }

    /// The symmetric shape: a representation with no audio stays the
    /// bare representation, as before.
    #[test]
    fn representation_without_audio_is_bare_representation() {
        let message = json!({"representationId": "137", "audioRepresentationId": ""});
        assert_eq!(ytdlp_format_selector(&message), "137");
    }

    /// Both empty still yields "", so the handler's "No format was
    /// selected" rejection fires before any path reservation or job
    /// registration.
    #[test]
    fn both_empty_yields_empty_selector() {
        let message = json!({"representationId": "", "audioRepresentationId": ""});
        assert_eq!(ytdlp_format_selector(&message), "");
        let missing = json!({});
        assert_eq!(ytdlp_format_selector(&missing), "");
    }

    /// A given `formatSelector` passes through untouched — the M-30
    /// panel/popup fallback chain depends on it — even when the
    /// representation ids would build something different.
    #[test]
    fn format_selector_given_passes_through_untouched() {
        let message = json!({
            "formatSelector": "137+140/bestvideo+bestaudio/best",
            "representationId": "137",
            "audioRepresentationId": "140",
        });
        assert_eq!(
            ytdlp_format_selector(&message),
            "137+140/bestvideo+bestaudio/best"
        );
    }

    /// A whitespace-only `formatSelector` is not a selector: the
    /// handler falls back to the representation ids, as before.
    #[test]
    fn whitespace_format_selector_falls_back_to_ids() {
        let message = json!({
            "formatSelector": "   ",
            "representationId": "137",
            "audioRepresentationId": "140",
        });
        assert_eq!(ytdlp_format_selector(&message), "137+140");
    }

    /// The normal shape is unchanged.
    #[test]
    fn representation_and_audio_combine() {
        let message = json!({"representationId": "137", "audioRepresentationId": "140"});
        assert_eq!(ytdlp_format_selector(&message), "137+140");
    }

    /// Whitespace-only ids count as empty, so they cannot smuggle
    /// the malformed shape back in as `" +140"`.
    #[test]
    fn whitespace_ids_count_as_empty() {
        let message = json!({"representationId": " ", "audioRepresentationId": "140"});
        assert_eq!(ytdlp_format_selector(&message), "140");
        let message = json!({"representationId": "137", "audioRepresentationId": " "});
        assert_eq!(ytdlp_format_selector(&message), "137");
    }
}
