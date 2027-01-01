import { useEffect, useMemo, useRef, useState } from "react";
import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { confirm, save } from "@tauri-apps/plugin-dialog";

type Page = "downloads" | "queues" | "scheduler" | "settings";
type StatusTab = "all" | "active" | "completed" | "failed";
type InspectorTab = "overview" | "files" | "segments" | "activity";
type Kind = "direct" | "hls" | "dash" | "ytdlp";
type Status = "Queued" | "Downloading" | "Pausing" | "Paused" | "Cancelling" | "Completed" | "Failed" | "Interrupted" | "Cancelled";
type SubtitleVariant = { language: string; name?: string; url: string; format: string };
type Variant = { kind: string; quality: string; width?: number; height?: number; bandwidth?: number; url: string; downloadable: boolean; note?: string; representationId?: string; audioRepresentationId?: string; audioOnly?: boolean; isLive?: boolean; fps?: number; subtitles?: SubtitleVariant[]; formatSelector?: string; sizeBytes?: number; sizeEstimated?: boolean };
type GrabItem = { url: string; kind: string; name: string };
type GrabResult = { items: GrabItem[]; truncated: boolean; pagesVisited?: number };
// No `phase` field, the backend emits one, but it only
// duplicates the row status and the download-complete /
// download-paused events this handler already uses, so nothing
// reads it. (It was declared and never read.)
type Progress = { downloaded: number; total?: number; percent?: number; segments_done?: number; segments_total?: number };
// A recurring scheduled download. `kind` is the repeat, `weekday`
// (0 = Sunday .. 6 = Saturday) is the weekly repeat day, derived from
// the first start time — weekly always repeats on the first start's
// weekday. `endMs` is the series end: no occurrence at or after it
// fires. `maxRetries` is the cap on consecutive failed scheduled
// starts; absent means the backend default (3).
type RecurrenceKind = "daily" | "weekly";
type ScheduleRecurrence = { kind: RecurrenceKind; weekday?: number; endMs?: number; maxRetries?: number };
type Item = { id: string; name: string; url: string; kind: Kind; status: Status; percent: number; downloaded: number; total?: number; detail: string; error?: string; createdAt: number; targetPath?: string; scheduledAt?: number; queuedDueAt?: number; representationId?: string; audioRepresentationId?: string; segmentsDone?: number; segmentsTotal?: number; live?: boolean; connections?: number; recurrence?: RecurrenceKind; recurrenceWeekday?: number; recurrenceEndMs?: number; recurrenceMaxRetries?: number; recurrenceRetries?: number };
type StoredJob = { id: string; name: string; url: string; kind: string; origin: string; state: string; downloaded: number; total?: number; percent?: number; segmentsDone?: number; segmentsTotal?: number; targetPath?: string; checkpointPath?: string; representationId?: string; audioRepresentationId?: string; scheduledAtMs?: number; queuedDueAtMs?: number; detail: string; error?: string; createdAtMs: number; updatedAtMs: number; live?: boolean; connections?: number; recurrence?: string; recurrenceWeekday?: number; recurrenceEndMs?: number; recurrenceMaxRetries?: number; recurrenceRetries?: number; active?: boolean };
type SyncJobsResult = { added: number; failed: string[] };
// The backend's current job-store failure (get_job_store_error):
// set while saves are failing, cleared by the first save that
// reaches disk again. A failure that save already fixed before
// the first poll, a startup load failure above all, comes back
// once with recovered set and clears behind that poll. Null
// means history is being saved.
type JobStoreError = { operation: string; message: string; atMs: number; recovered: boolean };
// Plain words for the store operation that failed, so the warning
// says what was being saved when it broke. Unknown operations
// fall back to their backend name.
const JOB_STORE_OPERATION_LABELS: Record<string, string> = {
  open: "opening the job history",
  load: "reading the job history at startup",
  lock: "opening the job history",
  upsert: "saving a job",
  start_job: "saving a starting job",
  update_state: "saving a download state change",
  note_progress: "saving download progress",
  refresh_segments: "saving segment progress",
  remove: "removing a job from the history",
  queue_resume: "saving a queued resume",
  fail_queued_due: "saving a failed start",
  advance_schedule: "saving the next scheduled run",
  note_schedule_failure: "saving a failed scheduled start",
  requeue_recurring: "saving the next scheduled run",
  mark_interrupted_on_startup: "saving interrupted downloads at startup",
  requeue_finished_recurring: "saving scheduled downloads at startup",
  import_orphans: "saving recovered downloads at startup"
};
function jobStoreErrorText(error: JobStoreError): string {
  const label = JOB_STORE_OPERATION_LABELS[error.operation] || error.operation;
  if (error.recovered) {
    return "Job history hit a problem at startup (" + label + " failed: " + error.message + "). "
      + "Saving has recovered since, so new progress will be saved, but history from before "
      + "the problem may be missing. This warning clears itself.";
  }
  return "Job history is not being saved (" + label + " failed: " + error.message + "). "
    + "Downloads keep running, but their progress and state may not survive a restart "
    + "until a save succeeds. A row marked not saved is a single job the history refused; "
    + "this warning is the history itself.";
}
// ThunderLink: the local server the extension connects to directly.
type PairedBrowser = { id: string; browser: string; extensionVersion: string; originId?: string | null; legacy?: boolean; pairedAtMs: number; lastSeenMs: number };
type LinkStatus = { listening: boolean; port: number; error?: string | null; pairedBrowsers: PairedBrowser[] };
// One pairing prompt waiting for Allow or Deny. Several can wait
// at once; the dialog answers them in arrival order.
type LinkPairing = { id: string; browser: string; extensionVersion: string; originId?: string | null };

const HISTORY_KEY = "thunderload.history.v2";
// The v2 history key was never a user choice: the v1 control was
// disabled, and v1 stored 1, which was never the engine's real value.
// v2 starts fresh at the engine default, 8.
const CONNECTIONS_KEY = "thunderload.connections.v2";
const PARALLEL_KEY = "thunderload.parallel.v1";
const SPEED_LIMIT_KEY = "thunderload.speed-limit.v1";
const CLIPBOARD_WATCH_KEY = "thunderload.clipboard-watch.v1";

// Refusal shown when a pasted URL inspects as a webpage instead of a
// direct media file — the same wording as the Format support note on the
// Video page. (YouTube/social pages never reach this: they route to the
// yt-dlp inspect flow in add() below.)
const YOUTUBE_PAGE_MESSAGE = "That page is not a direct media URL. Paste a YouTube or social video page to inspect it with yt-dlp, or a direct media link.";

// Pages yt-dlp knows how to extract — same host list as the
// extension's YTDLP_HOSTS. A pasted page URL here routes to the yt-dlp
// inspect flow instead of the direct-media probe.
const YTDLP_PAGE_HOSTS = ["youtube.com", "youtu.be", "instagram.com", "tiktok.com", "twitter.com", "x.com", "facebook.com", "fb.watch", "reddit.com", "twitch.tv", "vimeo.com"];
function isYtDlpPageUrl(value: string): boolean {
  try {
    const host = new URL(value).hostname.toLowerCase();
    return YTDLP_PAGE_HOSTS.some((listed) => host === listed || host.endsWith("." + listed));
  } catch { return false; }
}
// A URL the clipboard watcher treats as downloadable — a direct media
// file, or a YouTube/social page (which the yt-dlp inspect flow
// handles once the user picks Download).
const CLIPBOARD_MEDIA_EXT = /\.(mp4|m4v|mov|webm|mkv|avi|mp3|m4a|aac|wav|ogg|opus|flac|m3u8|mpd|zip|pdf)$/i;
function isClipboardMediaUrl(value: string): boolean {
  try {
    const parsed = new URL(value);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return false;
    return CLIPBOARD_MEDIA_EXT.test(parsed.pathname) || isYtDlpPageUrl(value);
  } catch { return false; }
}

function bytes(value: number): string {
  if (!Number.isFinite(value) || value <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const unit = Math.min(Math.floor(Math.log(value) / Math.log(1024)), units.length - 1);
  return (value / Math.pow(1024, unit)).toFixed(unit ? 1 : 0) + " " + units[unit];
}

// Speed samples per job -- a rolling window, not the last two
// samples. Progress events arrive in bursts with long flat stalls
// (an HLS download moves in fragments), so a rate from the last two
// samples jumps with every burst: 752 MB/s spikes and 0 B/s stalls
// on the same transfer, and Time left jumps with it. The rate is the
// bytes moved over the last 10 s of samples (at least 1 s of span),
// so Speed and Time left hold steady while a transfer runs. `rate:
// null` means no window yet and the rate is still unknown. A
// backwards jump (retry / fresh attempt reusing the id) drops the
// old window instead of reporting a negative rate.
const SPEED_WINDOW_MS = 10_000;
const SPEED_MIN_SPAN_MS = 1_000;
type SpeedSample = { points: { downloaded: number; at: number }[]; rate: number | null };
function recordSpeedSample(samples: Map<string, SpeedSample>, jobId: string, downloaded: number, now: number): void {
  const prev = samples.get(jobId);
  let points = prev ? prev.points : [];
  if (points.length && downloaded < points[points.length - 1].downloaded) points = [];
  points = [...points, { downloaded, at: now }].filter((point) => now - point.at <= SPEED_WINDOW_MS);
  let rate = prev ? prev.rate : null;
  if (points.length >= 2) {
    const first = points[0];
    const last = points[points.length - 1];
    const spanMs = last.at - first.at;
    if (spanMs >= SPEED_MIN_SPAN_MS) {
      rate = Math.max(0, (last.downloaded - first.downloaded) / (spanMs / 1000));
    }
  }
  samples.set(jobId, { points, rate });
}
function readItems(): Item[] {
  try {
    const saved = JSON.parse(localStorage.getItem(HISTORY_KEY) || "[]");
    if (!Array.isArray(saved)) return [];
    // Rows an older build saved with a source marker are dropped:
    // the durable store seeds those jobs under their real id, and
    // keeping both would show every such job twice.
    return saved.filter((item: Item & { source?: string }) => !item.source)
      .map((item: Item) => forgetStaleSchedule(item.live && item.targetPath && (item.status === "Downloading" || item.status === "Pausing" || item.status === "Queued")
        // A live recording has no checkpoint to recover from —
        // re-queuing it would re-record over the kept partial. It comes
        // back Paused, file kept; Pause is terminal. (Queued with a
        // target is a resume-queued recording from an older version; a
        // live job that never started has no target and stays Queued.)
        ? { ...item, status: "Paused", detail: "Paused · partial recording kept" }
        : item.status === "Downloading" || item.status === "Pausing"
          ? item.targetPath
            ? { ...item, status: "Queued", detail: "Recovering saved partial download…" }
            : { ...item, status: "Interrupted", detail: "App closed before a resumable checkpoint was created" }
          : item))
      // Rows saved by older builds
      // carried a NaN percent in memory, which JSON stores as null —
      // without this guard the table renders "null%". A null or
      // non-finite stored percent comes back as 0.
      .map((item) => ({ ...item, percent: Number.isFinite(item.percent) ? Math.max(0, Math.min(100, item.percent)) : 0 }));
  } catch { return []; }
}
function readSetting(key: string, fallback: number, allowed: number[]): number {
  try {
    const value = Number(localStorage.getItem(key));
    return allowed.includes(value) ? value : fallback;
  } catch { return fallback; }
}
function nameFromUrl(value: string): string {
  try {
    const raw = new URL(value).pathname.split("/").filter(Boolean).pop();
    return raw ? decodeURIComponent(raw) : "download.bin";
  } catch { return "download.bin"; }
}
function storedJobToItem(row: StoredJob): Item {
  const kind: Kind = row.kind === "hls" ? "hls" : row.kind === "dash" ? "dash" : row.kind === "ytdlp" ? "ytdlp" : "direct";
  const rawStatus: Status = (["Queued", "Downloading", "Pausing", "Paused", "Completed", "Failed", "Interrupted", "Cancelled"].includes(row.state) ? row.state : "Failed") as Status;
  // readItems' recovery mapping is dead code unless stored rows get the
  // same treatment — the seeding effect lets stored rows win by id, so a
  // live recording closed mid-flight came back Downloading (wedged:
  // no Pause target, no Resume, no Cancel, no Remove, and one
  // parallel slot eaten forever), and a VOD job came back Downloading
  // instead of Queued "Recovering saved partial download…". This
  // mirrors readItems' mapping exactly, including the Queued case:
  // a live Queued row WITH a target is a resume-queued recording
  // from an older version; a live Queued row WITHOUT one is a schedule
  // that never started, and stays Queued. The one exception is a
  // row a task in this session still owns (active, below): that
  // download is running, not left over. "Pausing" is in the list
  // even though the durable JobState enum has no such variant
  // (sync maps it to Queued/Interrupted) — a row carrying it must
  // still recover like Downloading, never fall through to "Failed".
  let status = rawStatus;
  let detail = row.detail || "";
  if (row.active && (rawStatus === "Downloading" || rawStatus === "Pausing" || rawStatus === "Queued")) {
    // A task in this session owns the job: the link server starts
    // before the webview, so a browser download can already be
    // running when the frontend first reads the store. It is not
    // a leftover from a closed app, and the recovery mapping
    // below must not queue it beside the running transfer. A
    // Queued row with an owner is a start the backend has claimed
    // but not recorded yet, so it counts as downloading too.
    status = "Downloading";
    if (!detail || detail.startsWith("Waiting for")) {
      detail = row.origin === "browser" ? "Downloading from browser" : "Downloading";
    }
  } else if (row.live && row.targetPath && (rawStatus === "Downloading" || rawStatus === "Pausing" || rawStatus === "Queued")) {
    status = "Paused";
    detail = "Paused · partial recording kept";
  } else if (rawStatus === "Downloading" || rawStatus === "Pausing") {
    if (row.targetPath) {
      status = "Queued";
      detail = "Recovering saved partial download…";
    } else {
      status = "Interrupted";
      detail = "App closed before a resumable checkpoint was created";
    }
  }
  // Same guard as readItems: a NaN
  // percent saved by an older build round-trips through JSON as
  // null — treat a null/non-finite stored percent as unknown and fall
  // back to the downloaded/total ratio, or 0.
  if (status === "Completed" && !detail && row.targetPath) detail = "Saved · " + row.targetPath;
  if (status === "Queued" && !detail) detail = typeof row.queuedDueAtMs === "number" ? "Waiting for a free slot" : "Waiting in queue";
  const storedPercent = row.percent;
  const percent = status === "Completed" ? 100
    : typeof storedPercent === "number" && Number.isFinite(storedPercent)
      ? Math.max(0, Math.min(100, storedPercent))
      : row.total ? Math.max(0, Math.min(100, Math.round(row.downloaded / row.total * 100))) : 0;
  return {
    id: row.id, name: row.name || nameFromUrl(row.url), url: row.url, kind, status, percent,
    downloaded: row.downloaded, total: row.total, detail,
    error: row.error, createdAt: row.createdAtMs, targetPath: row.targetPath,
    scheduledAt: row.scheduledAtMs,
    // The due-now marker only rides on a queued row: a resume
    // waiting for a slot, or an occurrence whose schedule already
    // advanced. Any other state has left the queue.
    queuedDueAt: status === "Queued" && typeof row.queuedDueAtMs === "number" ? row.queuedDueAtMs : undefined,
    representationId: row.representationId,
    audioRepresentationId: row.audioRepresentationId,
    segmentsDone: row.segmentsDone, segmentsTotal: row.segmentsTotal,
    // Restore the live flag, or a live row re-seeded from the durable
    // store loses live routing and takes the VOD start path, which
    // rejects live playlists.
    live: row.live ? true : undefined,
    // Restore the recorded start-time connection count, or a resume
    // after an app restart silently takes the live setting instead
    // of the count the job started with.
    connections: row.connections,
    // Restore the recurring schedule, or a re-seeded row loses
    // its series. Only the two known words count; a bad weekday is
    // dropped and the backend falls back to the anchor's weekday.
    recurrence: row.recurrence === "daily" || row.recurrence === "weekly" ? row.recurrence : undefined,
    recurrenceWeekday: typeof row.recurrenceWeekday === "number" && row.recurrenceWeekday >= 0 && row.recurrenceWeekday <= 6 ? row.recurrenceWeekday : undefined,
    recurrenceEndMs: typeof row.recurrenceEndMs === "number" && Number.isFinite(row.recurrenceEndMs) ? row.recurrenceEndMs : undefined,
    recurrenceMaxRetries: typeof row.recurrenceMaxRetries === "number" && row.recurrenceMaxRetries >= 1 ? row.recurrenceMaxRetries : undefined,
    recurrenceRetries: typeof row.recurrenceRetries === "number" && row.recurrenceRetries >= 0 ? row.recurrenceRetries : undefined
  };
}
function itemToSyncJob(item: Item) {
  return {
    id: item.id, name: item.name, url: item.url, kind: item.kind, status: item.status,
    downloaded: item.downloaded, total: item.total ?? null, percent: item.percent,
    targetPath: item.targetPath ?? null, createdAt: item.createdAt,
    scheduledAt: item.scheduledAt ?? null, queuedDueAt: item.queuedDueAt ?? null, representationId: item.representationId ?? null,
    audioRepresentationId: item.audioRepresentationId ?? null, detail: item.detail,
    error: item.error ?? null,
    // Carry the live flag when syncing to the durable store, or a live
    // row loses it and comes back as VOD.
    live: item.live ?? false,
    // Carry the recorded start-time count when syncing to the
    // durable store, or a row synced before its first backend start
    // comes back without one.
    connections: item.connections ?? null,
    // Carry the recurring schedule, or a queued series loses
    // it on the first sync (sync_jobs only inserts rows the store
    // does not know yet, so this is the row's only write).
    recurrence: item.recurrence ?? null,
    recurrenceWeekday: item.recurrenceWeekday ?? null,
    recurrenceEndMs: item.recurrenceEndMs ?? null,
    recurrenceMaxRetries: item.recurrenceMaxRetries ?? null
  };
}
function pageInfo(page: Page) {
  const values = {
    downloads: "Downloads",
    queues: "Queues",
    scheduler: "Scheduler",
    settings: "Settings"
  };
  return values[page];
}
function Status({ value }: { value: Status }) {
  return <span className={"status status-" + value.toLowerCase()}><i />{value}</span>;
}

// Statuses for which Cancel is offered — the same set the row actions
// use, so the Scheduler page can never offer a Cancel the backend
// silently ignores (a completed job has no live task to cancel).
// Live recordings are never cancellable: a live partial file IS the
// recording, and Pause — not Cancel — is how a live recording stops
const CANCELLABLE_STATUSES: Status[] = ["Downloading", "Pausing", "Paused", "Failed", "Interrupted", "Queued"];
function canCancel(item: Item): boolean {
  return !item.live && CANCELLABLE_STATUSES.includes(item.status);
}
// The row × button never shows while a transfer is live or
// cancelling.
function canRemove(item: Item): boolean {
  return !(item.status === "Downloading" || item.status === "Pausing" || item.status === "Cancelling");
}

// File-type classification for the Downloads filter chips (IDM
// categories), derived from the filename extension — the transfer
// kind (direct/hls/dash) says how it downloads, this says what it is.
type FileType = "video" | "music" | "documents" | "compressed" | "programs" | "other";
type KindFilter = "all" | "video" | "music" | "documents" | "compressed" | "programs" | "other";
function fileTypeOf(item: Item): FileType {
  const ext = item.name.split(".").pop()?.toLowerCase() || "";
  if (["mp4", "webm", "mkv", "mov", "avi", "m4v", "m3u8", "mpd", "ts"].includes(ext)) return "video";
  if (["mp3", "wav", "flac", "ogg", "oga", "m4a", "opus", "aac"].includes(ext)) return "music";
  if (["pdf", "doc", "docx", "txt", "epub", "md", "xls", "xlsx", "ppt", "pptx", "csv", "rtf"].includes(ext)) return "documents";
  if (["zip", "rar", "7z", "tar", "gz", "bz2", "xz"].includes(ext)) return "compressed";
  if (["exe", "msi", "dmg", "pkg", "apk", "appimage", "deb", "rpm"].includes(ext)) return "programs";
  return "other";
}

// A one-shot schedule only means something while the job has not
// started yet: a job with a checkpoint (targetPath) or any status
// other than Queued already fired it, so a stale scheduledAt must
// not bring it back onto the Scheduler page. A recurring series is
// different: its scheduledAt is the armed next run, not the
// occurrence that already fired.
function forgetStaleSchedule(item: Item): Item {
  if (item.scheduledAt === undefined) return item;
  // A due-now queued resume bypasses a one-shot schedule, but a
  // recurring series keeps its armed next run beside the marker.
  if (item.queuedDueAt !== undefined && item.status === "Queued" && !item.recurrence) {
    return { ...item, scheduledAt: undefined };
  }
  // The series keeps its next run while it is waiting (Queued),
  // paused, or still downloading the current occurrence. The
  // downloading case is the one a pre-listener browser start
  // lands in: the row arrives already running with the next run
  // armed, and the complete and error handlers need that armed
  // time to re-queue the series, so stripping it here stalled
  // the series for the rest of the session. Keeping it cannot
  // double-fire: the dispatcher only starts Queued rows, and
  // the Scheduler page and its badge already show a downloading
  // series with its next run in a normal session, where the
  // dispatcher arms that run before the occurrence starts. A
  // paused series only fires again once the user resumes it; a
  // Queued one with a checkpoint resumes that partial at the
  // next run.
  if (item.recurrence
    && (item.status === "Queued" || item.status === "Paused"
      || item.status === "Downloading" || item.status === "Pausing")) return item;
  if (item.status === "Queued" && !item.targetPath) return item;
  return { ...item, scheduledAt: undefined };
}

// A stored row that finished while still carrying an armed next
// run: its occurrence ended before the frontend could re-queue
// the series (the finish event fired before the listeners were
// up, or the row was never in the table). The startup heal in
// the backend only runs at launch, so a finish in that gap
// needs the same re-queue from the seed and reconcile pulls.
function finishedRecurringArmed(row: StoredJob): boolean {
  return (row.state === "Completed" || row.state === "Failed")
    && (row.recurrence === "daily" || row.recurrence === "weekly")
    && typeof row.scheduledAtMs === "number";
}

// Apply the backend answer for a finished recurring row. A next
// run sends the row back to the queue for it, mirroring the
// complete and error handlers: a completed occurrence starts
// fresh and drops its target, a failed one keeps its checkpoint
// so the next run resumes the partial. No next run means the
// series ended, so the row rests in its terminal state with the
// schedule cleared. Anything else is left alone: a row already
// queued, downloading again, or cancelled since the pull is
// newer than the answer, and a duplicate answer for a row the
// first one already re-queued must not clear its series.
function applyRecurringRequeue(item: Item, next: number | null): Item {
  if (!item.recurrence || (item.status !== "Completed" && item.status !== "Failed")) return item;
  if (!next) {
    return {
      ...item, scheduledAt: undefined, queuedDueAt: undefined,
      recurrence: undefined, recurrenceWeekday: undefined,
      recurrenceEndMs: undefined, recurrenceMaxRetries: undefined,
      recurrenceRetries: undefined
    };
  }
  const failed = item.status === "Failed";
  return {
    ...item, status: "Queued", percent: 0, downloaded: 0,
    targetPath: failed ? item.targetPath : undefined,
    segmentsDone: undefined, segmentsTotal: undefined,
    scheduledAt: next, queuedDueAt: undefined,
    detail: failed
      ? "Transfer failed · next run " + new Date(next).toLocaleString()
      : "Next run " + new Date(next).toLocaleString(),
    error: failed ? item.error : undefined
  };
}

// A local row created from a link event carries no schedule
// fields, so a finished series can rest in the table with its
// recurrence only in the stored row. Adopt the stored schedule
// fields before applying a re-queue answer, or the answer is
// dropped and its wake is never registered. A row that already
// knows its series is left as it is.
function withStoredRecurrence(item: Item, row: StoredJob): Item {
  if (item.recurrence || (row.recurrence !== "daily" && row.recurrence !== "weekly")) return item;
  return {
    ...item,
    recurrence: row.recurrence,
    recurrenceWeekday: typeof row.recurrenceWeekday === "number" && row.recurrenceWeekday >= 0 && row.recurrenceWeekday <= 6 ? row.recurrenceWeekday : undefined,
    recurrenceEndMs: typeof row.recurrenceEndMs === "number" && Number.isFinite(row.recurrenceEndMs) ? row.recurrenceEndMs : undefined,
    recurrenceMaxRetries: typeof row.recurrenceMaxRetries === "number" && row.recurrenceMaxRetries >= 1 ? row.recurrenceMaxRetries : undefined,
    recurrenceRetries: typeof row.recurrenceRetries === "number" && row.recurrenceRetries >= 0 ? row.recurrenceRetries : undefined,
    scheduledAt: typeof row.scheduledAtMs === "number" ? row.scheduledAtMs : item.scheduledAt
  };
}

// Whether a row has moved since startup. The get_jobs snapshot is
// taken when the seed effect runs, so it can predate a resume the
// user queued, a cancel, or a browser job event that landed while
// the seed was in flight. Those local rows are newer than the
// snapshot and must win the seed merge: overwriting a queued resume
// with the snapshot's Paused row would leave the durable due marker
// holding a slot for a row the dispatcher never starts, and
// overwriting a cancelled or finished row would resurrect it. A row
// identical to its startup state is untouched, so the stored row
// still wins for it, and a row with no startup state was created
// this session, so it is newer by construction.
function changedSinceStartup(local: Item, initial: Item | undefined): boolean {
  if (!initial) return true;
  const fields: Array<keyof Item> = ["name", "url", "kind", "status", "percent", "downloaded", "total", "detail", "error", "createdAt", "targetPath", "scheduledAt", "queuedDueAt", "representationId", "audioRepresentationId", "segmentsDone", "segmentsTotal", "live", "connections", "recurrence", "recurrenceWeekday", "recurrenceEndMs", "recurrenceMaxRetries", "recurrenceRetries"];
  return fields.some((field) => local[field] !== initial[field]);
}

// Merge a get_pending_pairings pull into the prompt queue. The
// pull is the recovery path for a prompt whose event fired before
// the frontend was listening, so pulled prompts lead, in backend
// arrival order. A prompt only the frontend knows arrived by
// event while the pull was in flight and stays; one it has known
// since before the pull started and the backend no longer lists
// has ended (answered, or timed out with its dismissed event
// lost the same way), so it leaves instead of being offered
// again. Answered and dismissed ids never come back either way.
function mergePairingPrompts(
  current: LinkPairing[],
  pulled: LinkPairing[],
  dismissed: Set<string>,
  seenSeq: Map<string, number>,
  pullSeq: number
): LinkPairing[] {
  const merged = pulled.filter((prompt) => !dismissed.has(prompt.id));
  const pulledIds = new Set(merged.map((prompt) => prompt.id));
  for (const prompt of current) {
    if (pulledIds.has(prompt.id) || dismissed.has(prompt.id)) continue;
    if ((seenSeq.get(prompt.id) ?? 0) > pullSeq) merged.push(prompt);
  }
  return merged;
}

// Whether a stored row should replace the local row wholesale
// during a reconcile. Only state changes the frontend can have
// missed count: a browser start, queued resume or finish whose
// event fired before the listeners were up. Same-status rows keep
// the local copy, whose progress and detail are fresher than the
// store. A finished local row only moves for a recurring series
// already re-queued for a future run, and a downloading row only
// queues again the same way, so a stale snapshot can never
// resurrect or re-queue a settled job.
function storedJobReplacesLocal(local: Item, stored: Item): boolean {
  if (local.status === stored.status) return false;
  if (local.status === "Completed" || local.status === "Cancelled") {
    return stored.status === "Queued" && Boolean(stored.recurrence)
      && stored.queuedDueAt === undefined
      && stored.scheduledAt !== undefined && stored.scheduledAt > Date.now();
  }
  if (stored.status === "Downloading") {
    return ["Queued", "Paused", "Failed", "Interrupted"].includes(local.status);
  }
  if (stored.status === "Queued") {
    if (["Paused", "Failed", "Interrupted"].includes(local.status)) return true;
    return local.status === "Downloading" && Boolean(stored.recurrence);
  }
  return ["Queued", "Downloading", "Pausing", "Cancelling", "Paused", "Failed", "Interrupted"].includes(local.status);
}

// Reconcile the queue table against the durable store. Rows the
// frontend has never seen are added, which is how a browser job
// started or queued before the listeners were up gets its row,
// counts against the parallel limit, and reaches the dispatcher
// in this session instead of waiting for a restart. Existing rows
// only move on the missed-state changes above, plus same-status
// repairs: a queued row adopts the due-now marker it missed,
// without which a queued resume behind a future schedule would
// never dispatch, a downloading row adopts a target it missed,
// without which Cancel has no file to act on, and a waiting,
// paused or downloading row adopts the recurring schedule it
// missed, without which a queued series would fire at once
// instead of at its armed run and a downloading one would rest
// finished instead of re-queueing. A row that
// changed locally while the pull was in flight (its object is no
// longer the one the pull started from), or has a start, resume
// or cancel in flight, is left alone and reported as skipped so
// the caller pulls again once it settles; the local change is
// newer than the snapshot. Local rows the store does not know
// are kept, and rows removed this session never return.
function reconcileStoredJobs(
  current: Item[],
  rows: StoredJob[],
  options: {
    removedIds: Set<string>;
    rowsAtPullStart: Map<string, Item>;
    busyIds: Set<string>;
  }
): { items: Item[]; skipped: boolean } {
  const settled = (item: Item): Item => item.status === "Cancelled" && !item.live
    ? { ...item, percent: 0, downloaded: 0, targetPath: undefined, queuedDueAt: undefined }
    : item.status === "Completed" ? { ...item, queuedDueAt: undefined } : item;
  const storedById = new Map(rows.map((row) => [row.id, forgetStaleSchedule(storedJobToItem(row))]));
  let skipped = false;
  const items = current.map((local) => {
    const stored = storedById.get(local.id);
    if (!stored) return local;
    storedById.delete(local.id);
    const replaces = storedJobReplacesLocal(local, stored);
    const dueMarker = !replaces && local.status === "Queued" && stored.status === "Queued"
      && local.queuedDueAt === undefined && stored.queuedDueAt !== undefined;
    const targetFill = !replaces && local.status === "Downloading" && stored.status === "Downloading"
      && !local.targetPath && Boolean(stored.targetPath);
    // A row the link event created carries no schedule fields, so
    // a recurring series can sit in the table with its armed run
    // only in the store. Adopt it while the row still waits,
    // pauses or downloads; the busy and changed-row guard below
    // keeps a schedule the user just cancelled from coming back.
    const scheduleFill = !replaces && local.status === stored.status
      && (local.status === "Queued" || local.status === "Paused" || local.status === "Downloading")
      && local.scheduledAt === undefined
      && stored.recurrence !== undefined && stored.scheduledAt !== undefined;
    if (!replaces && !dueMarker && !targetFill && !scheduleFill) return local;
    if (options.busyIds.has(local.id)
      || options.rowsAtPullStart.get(local.id) !== local) {
      skipped = true;
      return local;
    }
    if (replaces) return settled(stored);
    return {
      ...local,
      queuedDueAt: dueMarker ? stored.queuedDueAt : local.queuedDueAt,
      scheduledAt: dueMarker || scheduleFill ? stored.scheduledAt : local.scheduledAt,
      recurrence: scheduleFill ? stored.recurrence : local.recurrence,
      recurrenceWeekday: scheduleFill ? stored.recurrenceWeekday : local.recurrenceWeekday,
      recurrenceEndMs: scheduleFill ? stored.recurrenceEndMs : local.recurrenceEndMs,
      recurrenceMaxRetries: scheduleFill ? stored.recurrenceMaxRetries : local.recurrenceMaxRetries,
      recurrenceRetries: scheduleFill ? stored.recurrenceRetries : local.recurrenceRetries,
      detail: (dueMarker || (scheduleFill && local.status === "Queued" && local.queuedDueAt === undefined))
        ? stored.detail || local.detail
        : local.detail,
      targetPath: stored.targetPath || local.targetPath,
      representationId: local.representationId || stored.representationId,
      audioRepresentationId: local.audioRepresentationId || stored.audioRepresentationId,
      connections: local.connections ?? stored.connections,
      live: local.live || stored.live
    };
  });
  // Added rows go in oldest first, so queued browser jobs the
  // frontend missed dispatch in the order they were queued.
  const added = Array.from(storedById.values())
    .filter((stored) => !options.removedIds.has(stored.id))
    .sort((a, b) => a.createdAt - b.createdAt);
  for (const stored of added) items.push(settled(stored));
  return { items, skipped };
}

// "YYYY-MM-DDTHH:mm" in local time, for schedule_app_wake (the same
// shape the datetime-local inputs produce).
function toLocalDateTimeInput(ms: number): string {
  const date = new Date(ms - new Date(ms).getTimezoneOffset() * 60000);
  return date.toISOString().slice(0, 16);
}

// "Daily" / "Weekly · Mondays", for the Scheduler page and inspector.
function repeatLabel(item: Item): string {
  if (item.recurrence === "daily") return "Daily";
  if (item.recurrence === "weekly") {
    const weekday = item.recurrenceWeekday !== undefined
      ? item.recurrenceWeekday
      : item.scheduledAt !== undefined ? new Date(item.scheduledAt).getDay() : undefined;
    const name = weekday !== undefined
      ? ["Sundays", "Mondays", "Tuesdays", "Wednesdays", "Thursdays", "Fridays", "Saturdays"][weekday]
      : undefined;
    return name ? "Weekly · " + name : "Weekly";
  }
  return "";
}

// True when keyboard focus sits in an editable field: global shortcuts
// (Ctrl/Cmd+N, Delete, P) must not fire while the user is typing.
function isTypingTarget(target: EventTarget | null): boolean {
  const el = target as HTMLElement | null;
  if (!el || typeof el.tagName !== "string") return false;
  return el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.tagName === "SELECT" || el.isContentEditable;
}

export default function App() {
  const [page, setPage] = useState<Page>("downloads");
  const [url, setUrl] = useState("");
  const [filename, setFilename] = useState("");
  const [scheduleAt, setScheduleAt] = useState("");
  // Repeat for the Add dialog's "Start later". Shown only when
  // a start time is set — a repeat needs a first start. Weekly
  // repeats on the first start's weekday; the end is optional.
  const [scheduleRepeat, setScheduleRepeat] = useState<"off" | "daily" | "weekly">("off");
  const [scheduleEnd, setScheduleEnd] = useState("");
  const [videoUrl, setVideoUrl] = useState("");
  // The URL the variants were actually inspected from. The input above
  // stays editable, so the Download button must not read the live input
  // — a yt-dlp format needs the inspected page URL, and an edited input
  // would send yt-dlp a wrong URL.
  const [inspectedUrl, setInspectedUrl] = useState("");
  // The startup rows, kept as the seed merge's baseline: a row that
  // differs from this snapshot changed after the get_jobs snapshot
  // was taken, so the local row is the newer one (see
  // changedSinceStartup). The snapshot itself is never updated.
  const [initialItems] = useState<Item[]>(readItems);
  const [items, setItems] = useState<Item[]>(initialItems);
  const [variants, setVariants] = useState<Variant[]>([]);
  const [inspecting, setInspecting] = useState(false);
  const [notice, setNotice] = useState("Ready.");
  // Ids the durable store refused to save. A durable-store
  // write must never fail silently: sync_jobs reports the ids it
  // could not save and remove_job rejects when the row could not be
  // dropped, so every caller below awaits the write and names the
  // failure instead of fire-and-forget. The mark lives in state, not
  // on the item, so it is never persisted as the row's own detail or
  // error. The mark is not permanent: it is cleared the moment a
  // later durable write for the id is confirmed — a sync_jobs call
  // that does not report the id failed, or a start whose row the
  // store confirms it holds (see syncJobs and
  // clearUnsavedIfSaved). Until then the badge is honest: the job
  // genuinely will not survive a restart.
  const [unsavedIds, setUnsavedIds] = useState<string[]>([]);
  function markUnsaved(ids: string[]) {
    setUnsavedIds((current) => [...current, ...ids.filter((id) => !current.includes(id))]);
  }
  // The other half of markUnsaved. Only ever called with ids a
  // durable write has just confirmed — never on assumption — so a
  // cleared mark means the store holds the row.
  function clearUnsaved(ids: string[]) {
    if (!ids.length) return;
    setUnsavedIds((current) => current.filter((id) => !ids.includes(id)));
  }
  // The badge hides while the job is in flight (Downloading, Pausing,
  // Cancelling): a start settles the mark through clearUnsavedIfSaved
  // below, so by the time the job rests the badge only shows when the
  // store genuinely lacks the row.
  function isUnsaved(item: Item) {
    return unsavedIds.includes(item.id) && !["Downloading", "Pausing", "Cancelling"].includes(item.status);
  }
  // One sync_jobs call with its failure detected, never
  // swallowed. Returns the ids the store refused (all of them when
  // the command itself rejects); an empty return means every job is
  // durable. Callers await this instead of fire-and-forget,
  // following the cancel_queued_job pattern, and name the failure in
  // the notice.
  async function syncJobs(jobs: Item[]): Promise<string[]> {
    try {
      const result = await invoke<SyncJobsResult>("sync_jobs", { jobs: jobs.map(itemToSyncJob) });
      if (result.failed.length) markUnsaved(result.failed);
      // A row the store already knows is skipped, never reported
      // failed, so an id absent from `failed` after a successful call
      // is durable — either this call just saved it or the store
      // already held it. Clear the mark for exactly those ids: a
      // failed add-time sync is superseded by this confirmed write.
      clearUnsaved(jobs.map((item) => item.id).filter((id) => !result.failed.includes(id)));
      return result.failed;
    } catch {
      const ids = jobs.map((item) => item.id);
      markUnsaved(ids);
      return ids;
    }
  }
  // A start supersedes a failed add-time sync, start_job
  // upserts the row — but the start commands discard the store
  // result, so a resolved start alone proves nothing about the
  // write. Ask the store whether it holds the row and clear the mark
  // only on a yes. A no, or a refused check, leaves the mark: the
  // badge stays honest then, the job genuinely will not survive a
  // restart.
  async function clearUnsavedIfSaved(jobId: string) {
    try {
      if (await invoke<boolean>("job_is_saved", { jobId })) clearUnsaved([jobId]);
    } catch {
      // Store unreachable — nothing is confirmed, leave the mark.
    }
  }
  // The store-wide counterpart of the unsaved mark: writes the
  // frontend never invokes (progress saves and state flips during
  // a transfer, the finish write) fail in the backend, which
  // records the current failure for get_job_store_error and clears
  // it on the first save that reaches disk. This polls that record
  // into a banner of its own, never the global notice, so a later
  // "Download completed." cannot overwrite the warning and the
  // warning cannot overwrite a notice. Polls run on startup,
  // after download state changes and on the 15 s schedule tick.
  // Overlapping polls share the one in flight: the first poll is
  // the one a recovered startup failure is held for, so a second
  // startup poll must not consume it unseen or land after it and
  // clear the banner before it was ever shown. An unchanged
  // record keeps its identity so repeat polls do not re-render
  // the banner. A failed poll keeps the last known state: no
  // answer is not proof the store recovered.
  const [jobStoreError, setJobStoreError] = useState<JobStoreError | null>(null);
  const jobStoreErrorPoll = useRef<Promise<void> | null>(null);
  function refreshJobStoreError(): Promise<void> {
    if (jobStoreErrorPoll.current) return jobStoreErrorPoll.current;
    const poll = (async () => {
      try {
        const current = await invoke<JobStoreError | null>("get_job_store_error");
        setJobStoreError((previous) =>
          previous && current
            && previous.operation === current.operation
            && previous.message === current.message
            && previous.atMs === current.atMs
            && previous.recovered === current.recovered
            ? previous
            : current);
      } catch {
        // Backend unreachable: keep the last known state.
      }
    })();
    jobStoreErrorPoll.current = poll;
    void poll.finally(() => {
      if (jobStoreErrorPoll.current === poll) jobStoreErrorPoll.current = null;
    });
    return poll;
  }
  const [videoNotice, setVideoNotice] = useState("");
  // Site grabber: paste-a-page-URL path. The desktop reads the page's
  // static HTML only, so `grabbed` may miss media that a login or
  // JavaScript would reveal; the extension sees the live page.
  const [grabUrl, setGrabUrl] = useState("");
  const [grabbed, setGrabbed] = useState<GrabItem[]>([]);
  const [grabChecked, setGrabChecked] = useState<Record<string, boolean>>({});
  const [grabTruncated, setGrabTruncated] = useState(false);
  const [grabbing, setGrabbing] = useState(false);
  const [addingUrl, setAddingUrl] = useState(false);
  const [downloadingGrabbed, setDownloadingGrabbed] = useState(false);
  // The Video Grabber variant Download button in flight
  // (variant key) — the button shows its own busy state and the
  // add() result lands in the modal's videoNotice, not only in the
  // global notice behind the dialog.
  const [grabberVariantBusy, setGrabberVariantBusy] = useState<string | null>(null);
  const [grabNotice, setGrabNotice] = useState("");
  const [grabScheduleAt, setGrabScheduleAt] = useState("");
  // Same repeat controls for the site grabber's "Start later".
  const [grabScheduleRepeat, setGrabScheduleRepeat] = useState<"off" | "daily" | "weekly">("off");
  const [grabScheduleEnd, setGrabScheduleEnd] = useState("");
  // Site crawl: off by default, so the grab behaves exactly as before
  // until the user turns it on. Depth 2 and 20 pages match the engine
  // defaults; the crawl stays on the start page's site.
  const [grabCrawl, setGrabCrawl] = useState(false);
  const [grabCrawlDepth, setGrabCrawlDepth] = useState(2);
  const [grabCrawlPages, setGrabCrawlPages] = useState(20);
  const [grabPagesVisited, setGrabPagesVisited] = useState(0);
  const [connections, setConnections] = useState(() => readSetting(CONNECTIONS_KEY, 8, [1, 2, 4, 8, 16]));
  const [parallel, setParallel] = useState(() => readSetting(PARALLEL_KEY, 2, [1, 2, 3, 4]));
  const [speedLimit, setSpeedLimit] = useState(() => readSetting(SPEED_LIMIT_KEY, 0, [0, 262144, 524288, 1048576, 2097152, 5242880, 10485760]));
  const [clock, setClock] = useState(Date.now());
  const [extensionFileStatus, setExtensionFileStatus] = useState("");
  // Clipboard watcher + LinkGrabber. Off by default — the user turns it
  // on in Settings. The seen set lives in a ref so a URL is never
  // offered twice in one app session.
  const [clipboardWatch, setClipboardWatch] = useState(() => localStorage.getItem(CLIPBOARD_WATCH_KEY) === "1");
  const [grabbedLinks, setGrabbedLinks] = useState<string[]>([]);
  const [linkGrabberOpen, setLinkGrabberOpen] = useState(false);
  // The LinkGrabber Download button in flight (its URL), and the
  // dialog's own error line — a failed add must say so in the dialog,
  // not only in the Add form's notice behind it.
  const [linkGrabberBusy, setLinkGrabberBusy] = useState<string | null>(null);
  const [linkGrabberNotice, setLinkGrabberNotice] = useState("");
  const seenClipboardUrls = useRef(new Set<string>());
  const [extensionFileSaving, setExtensionFileSaving] = useState(false);
  const [ffmpegPath, setFfmpegPath] = useState("ffmpeg");
  const [ffmpegStatus, setFfmpegStatus] = useState("");
  const [ffmpegSaving, setFfmpegSaving] = useState(false);
  // On-demand yt-dlp/Deno tools — nothing is bundled. The title from a
  // yt-dlp inspect becomes the download filename.
  const [videoTitle, setVideoTitle] = useState("");
  const [ytdlpTools, setYtdlpTools] = useState<{ ytdlp: { present: boolean; verified?: boolean; version?: string }; deno: { present: boolean; verified?: boolean; version?: string }; toolsDir: string } | null>(null);
  const [ytdlpToolProgress, setYtdlpToolProgress] = useState<{ tool: string; percent?: number; speedBps?: number; etaSecs?: number } | null>(null);
  const [ytdlpDownloading, setYtdlpDownloading] = useState<string | null>(null);
  const [ytdlpUpdateStatus, setYtdlpUpdateStatus] = useState("");
  const [ytdlpUpdating, setYtdlpUpdating] = useState<string | null>(null);
  const [linkStatus, setLinkStatus] = useState<LinkStatus | null>(null);
  // Pairing prompts queue in arrival order and are answered one
  // at a time; a second browser asking must not overwrite the
  // first prompt. The head of the queue is the one on screen.
  const [linkPairings, setLinkPairings] = useState<LinkPairing[]>([]);
  const linkPairing = linkPairings[0] ?? null;
  // Prompts already answered or dismissed this session, and the
  // order each waiting prompt was first seen in. Together they let a
  // get_pending_pairings pull tell a prompt that arrived during
  // the pull from one that ended before it (see
  // mergePairingPrompts), so an expired prompt is never offered
  // again from a stale snapshot.
  const [decidingPairing, setDecidingPairing] = useState(false);
  const dismissedPairingIds = useRef(new Set<string>());
  const pairingSeenSeq = useRef(new Map<string, number>());
  const pairingSeq = useRef(0);
  const [revokingLinkBrowser, setRevokingLinkBrowser] = useState<string | null>(null);
  // Direction A ("The Task List") layout state: the status tab + search
  // filter the Downloads table; a row click opens the right inspector;
  // the Add form and the video grabber live in dialogs, not pages.
  const [statusTab, setStatusTab] = useState<StatusTab>("all");
  const [search, setSearch] = useState("");
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [inspectorTab, setInspectorTab] = useState<InspectorTab>("overview");
  const [addOpen, setAddOpen] = useState(false);
  const [grabberOpen, setGrabberOpen] = useState(false);
  const [kindFilter, setKindFilter] = useState<KindFilter>("all");
  const [showKind, setShowKind] = useState(false);
  const [contextMenu, setContextMenu] = useState<{ x: number; y: number; id: string } | null>(null);
  // Mirror of the job list for one-shot startup effects (the durable
  // store seed below needs the current list without re-running).
  const itemsRef = useRef(items);
  useEffect(() => { itemsRef.current = items; }, [items]);
  // Rows removed this session. A reconcile snapshot taken before
  // the remove landed still carries the row; without this it
  // would be added straight back.
  const removedJobIds = useRef(new Set<string>());
  // Motrix speed rule, computed from progress events: each
  // download-progress event records bytes + time; the table derives a
  // live rate from the last 10 s of samples (recordSpeedSample), not
  // the last two -- bursts would make the rate jump. A rate of exactly
  // 0 shows "0 B/s"; a stale or missing sample shows muted "–";
  // anything that is not actively downloading shows a blank cell.
  // `rate: null` means no window exists yet so the rate is unknown.
  const speedSamples = useRef(new Map<string, SpeedSample>());
  // Ids with a start_* call in flight, set before the await,
  // cleared when the target path lands (or the start fails). The
  // dispatcher skips them so a job can never start twice, and cancel()
  // routes them through cancel_download even though the frontend has
  // no target path yet.
  const startingIds = useRef(new Set<string>());
  // Ids with a resume() call in flight, a double-click (or a
  // keyboard P plus a button tap) must not hand the same checkpoint
  // over twice.
  const resumingIds = useRef(new Set<string>());
  // Subtitle URLs with a downloadSubtitle() call in flight.
  const downloadingSubtitles = useRef(new Set<string>());
  // Pending throttled history write (see the HISTORY_KEY effect).
  const historyWriteTimer = useRef<number | null>(null);
  // Ids with a cancel()/remove() call in flight — the row ×, the
  // context-menu Remove and keyboard Delete stay disabled until the
  // call settles, so a second Remove cannot race the first.
  const [busyIds, setBusyIds] = useState<string[]>([]);
  // The busy guard for remove() reads this ref, not the state: two
  // Removes racing across renders must see the same list
  // synchronously, or both pass the stale-closure check. The effect
  // keeps the ref in step with the state (event handlers and
  // cancel() clear ids through the state).
  const busyIdsRef = useRef<string[]>([]);
  useEffect(() => { busyIdsRef.current = busyIds; }, [busyIds]);
  // Schedule wake-ups tick every 15 s, not every second — the 1 s clock
  // below exists only for speed/ETA staleness.
  const [scheduleTick, setScheduleTick] = useState(() => Date.now());

  // Pull the pairing prompts the backend is holding. Runs once
  // the listeners are registered and on the schedule tick, so a
  // prompt whose event fired before the frontend was listening
  // is shown from the pull, well inside the pairing timeout, and
  // one whose dismissed event was lost the same way leaves on
  // the next pull. Overlapping pulls share the one in flight and
  // run once more after it, so an older snapshot can never land
  // after a newer one and resurrect an ended prompt.
  const pairingPull = useRef<Promise<void> | null>(null);
  const pairingPullAgain = useRef(false);
  function refreshPairings(): Promise<void> {
    if (pairingPull.current) {
      pairingPullAgain.current = true;
      return pairingPull.current;
    }
    const pull = (async () => {
      do {
        pairingPullAgain.current = false;
        const pullSeq = pairingSeq.current;
        try {
          const pulled = await invoke<LinkPairing[]>("get_pending_pairings");
          for (const prompt of pulled) {
            if (!pairingSeenSeq.current.has(prompt.id)) {
              pairingSeenSeq.current.set(prompt.id, pullSeq);
            }
          }
          setLinkPairings((current) => mergePairingPrompts(
            current, pulled, dismissedPairingIds.current,
            pairingSeenSeq.current, pullSeq
          ));
        } catch {
          // Backend unreachable: the event path and the next tick
          // still cover the prompt, and the queue on screen is
          // left as it is rather than cleared on a guess.
        }
      } while (pairingPullAgain.current);
    })();
    pairingPull.current = pull;
    void pull.finally(() => {
      if (pairingPull.current === pull) pairingPull.current = null;
    });
    return pull;
  }

  // Re-queue recurring rows a pull found finished with an armed
  // next run (see finishedRecurringArmed): the occurrence ended
  // before the frontend could re-queue it, and the backend
  // startup heal already ran, so without this the series rests
  // finished for the rest of the session. The backend call is
  // the same one the complete and error handlers make and is
  // idempotent: it only acts on a finished recurring row, returns
  // the armed run (recomputed when stale, never advanced twice),
  // and clears the schedule when the series ended. One call per
  // row at a time; a failed call leaves the stored row finished
  // and armed, so the next pull retries it. Rows removed this
  // session, or with a start, resume or cancel in flight, are
  // left for a later pull instead of being re-queued under the
  // action the user is taking.
  const recurringRequeueInFlight = useRef(new Set<string>());
  // Apply one re-queue answer. Only a row still resting finished
  // takes it: a row queued, downloading again or cancelled since
  // the call is newer than the answer, and a duplicate answer
  // must not clear a series the first one already re-queued. The
  // wake is wider than the apply: a local row that never learned
  // its recurrence, or has not landed in the table yet, still
  // needs the wake for the next run the backend just armed, or
  // a closed app sleeps through it. Registering the wake again
  // for an unchanged next run is harmless, it replaces the same
  // job wake, and it covers a wake the fired occurrence spent.
  // No next run for a resting row means the series ended, so
  // its wake goes too. A cancelled row takes neither.
  function settleRecurringRequeue(jobId: string, next: number | null, row?: StoredJob): void {
    if (removedJobIds.current.has(jobId)) return;
    const local = itemsRef.current.find((entry) => entry.id === jobId);
    const resting = Boolean(local
      && (local.status === "Completed" || local.status === "Failed")
      && (local.recurrence || (row && (row.recurrence === "daily" || row.recurrence === "weekly")))
      && (!row || local.status === row.state));
    if (next) {
      if (!local || (local.status !== "Cancelled" && local.status !== "Cancelling")) {
        void invoke<string>("schedule_app_wake", { jobId, localDateTime: toLocalDateTimeInput(next) }).catch(() => {});
      }
    } else if (resting || (!row && local && (local.status === "Downloading" || local.status === "Pausing"))) {
      // The second case is a finish handler answer landing
      // before its resting flip commits: the series ended, so
      // the wake goes even though the snapshot still reads
      // Downloading. A pull answer carries its stored row and
      // never cancels a wake under a running occurrence.
      void invoke("cancel_app_wake", { jobId }).catch(() => {});
    }
    // Apply in the updater, not on the snapshot above: a fast
    // answer can land before the finish handler resting flip
    // commits, and the snapshot would still read Downloading
    // and drop the answer. The updater sees the row as it
    // stands when the answer applies, and applyRecurringRequeue
    // itself leaves a row that moved on untouched.
    setItems((current) => current.map((entry) => {
      if (entry.id !== jobId) return entry;
      if (row && entry.status !== row.state) return entry;
      return applyRecurringRequeue(row ? withStoredRecurrence(entry, row) : entry, next);
    }));
  }
  // One re-queue call per row at a time, shared by the finish
  // handlers and the pulls below, so a tick landing while a
  // finish answer is still out cannot ask twice and race a
  // duplicate no-next-run answer against the real one. A failed
  // call leaves the row resting finished with its recurrence
  // and armed run kept, and the stored row the same, so the
  // next reconcile pull on the schedule tick retries it.
  function requestRecurringRequeue(jobId: string, row?: StoredJob): void {
    if (recurringRequeueInFlight.current.has(jobId)) return;
    recurringRequeueInFlight.current.add(jobId);
    void invoke<number | null>("requeue_recurring_job", { jobId }).then((next) => {
      settleRecurringRequeue(jobId, next, row);
    }).catch(() => {
      // Backend unreachable: the row rests finished and armed,
      // and the next reconcile pull retries the re-queue.
    }).finally(() => {
      recurringRequeueInFlight.current.delete(jobId);
    });
  }
  function requeueFinishedRecurring(rows: StoredJob[]): void {
    for (const row of rows) {
      if (!finishedRecurringArmed(row)
        || removedJobIds.current.has(row.id)
        || startingIds.current.has(row.id)
        || resumingIds.current.has(row.id)
        || busyIdsRef.current.includes(row.id)) continue;
      requestRecurringRequeue(row.id, row);
    }
  }

  // Reconcile the queue table against the durable store (see
  // reconcileStoredJobs). Runs once the listeners are registered,
  // on the schedule tick, and whenever a job event names a row
  // the frontend does not have, so a browser job whose started
  // event was lost still gets its row, its parallel slot and,
  // when it queued, its dispatch in this session. Overlapping
  // pulls coalesce like the pairing pull; a pull that skipped a
  // row still settling runs again after a short wait, a bounded
  // number of times, and the tick heals anything left.
  const jobReconcile = useRef<Promise<void> | null>(null);
  const jobReconcileAgain = useRef(false);
  function reconcileJobs(): Promise<void> {
    if (jobReconcile.current) {
      jobReconcileAgain.current = true;
      return jobReconcile.current;
    }
    const pull = (async () => {
      let skippedFollowUps = 0;
      do {
        jobReconcileAgain.current = false;
        // The rows as the pull starts: a row whose object has
        // been replaced by the time the snapshot lands changed
        // locally in between, and the merge leaves it for the
        // follow-up pull instead of overwriting it.
        const rowsAtPullStart = new Map(itemsRef.current.map((item) => [item.id, item]));
        let skipped = false;
        try {
          const rows = await invoke<Array<StoredJob>>("get_jobs");
          const options = () => ({
            removedIds: removedJobIds.current,
            rowsAtPullStart,
            busyIds: new Set([
              ...startingIds.current,
              ...resumingIds.current,
              ...busyIdsRef.current
            ])
          });
          // Predicted on the current list only to learn whether a
          // settling row was skipped; the merge itself runs in
          // the updater, on the list as it stands when it lands.
          skipped = reconcileStoredJobs(itemsRef.current, rows, options()).skipped;
          setItems((current) => reconcileStoredJobs(current, rows, options()).items);
          // A series the backend already re-queued while the
          // local row still rests finished, or has not landed in
          // the table yet, takes its wake here: the re-queue
          // answer that would have registered it may be the one
          // that was lost, and the merge above only fixes the
          // row, not the wake a closed app needs.
          for (const row of rows) {
            if (row.state !== "Queued" || (row.recurrence !== "daily" && row.recurrence !== "weekly")
              || typeof row.scheduledAtMs !== "number" || row.scheduledAtMs <= Date.now()
              || typeof row.queuedDueAtMs === "number"
              || removedJobIds.current.has(row.id)) continue;
            const local = itemsRef.current.find((entry) => entry.id === row.id);
            if (!local || local.status === "Completed" || local.status === "Failed") {
              void invoke<string>("schedule_app_wake", { jobId: row.id, localDateTime: toLocalDateTimeInput(row.scheduledAtMs) }).catch(() => {});
            }
          }
          // A row that finished in the pre-listener gap rests
          // finished in this pull; send its series back to the
          // queue for the armed run instead of waiting for the
          // next launch to heal it.
          requeueFinishedRecurring(rows);
        } catch {
          // Backend unreachable: keep the table as it is. The
          // next tick or unknown-row event pulls again.
        }
        if (skipped && skippedFollowUps < 4) {
          skippedFollowUps += 1;
          jobReconcileAgain.current = true;
        }
        // The wait keeps a stream of events for a row the store
        // cannot produce yet from turning into a pull per event.
        if (jobReconcileAgain.current) {
          await new Promise((resolve) => window.setTimeout(resolve, 500));
        }
      } while (jobReconcileAgain.current);
    })();
    jobReconcile.current = pull;
    void pull.finally(() => {
      if (jobReconcile.current === pull) jobReconcile.current = null;
    });
    return pull;
  }
  // A job event for a row the frontend does not have means its
  // started event was lost; pull the row in instead of dropping
  // the event. Returns the pull when the row was unknown, so a
  // completion notice can wait for the row to land.
  function noteUnknownJob(jobId: string): Promise<void> | null {
    if (itemsRef.current.some((item) => item.id === jobId)) return null;
    return reconcileJobs();
  }

  // Live transfer rate for one job: a number when a fresh rate is
  // known, null when the rate is unknown, undefined when the cell does
  // not apply (the job is not downloading).
  function jobSpeed(item: Item): number | null | undefined {
    if (item.status !== "Downloading") return undefined;
    const sample = speedSamples.current.get(item.id);
    const last = sample?.points[sample.points.length - 1];
    if (!sample || sample.rate === null || !last || clock - last.at > 2500) return null;
    return sample.rate;
  }
  function speedCell(item: Item): string {
    const speed = jobSpeed(item);
    if (speed === undefined) return "";
    if (speed === null) return "–";
    return speed === 0 ? "0 B/s" : bytes(speed) + "/s";
  }
  function etaText(seconds: number): string {
    if (!Number.isFinite(seconds) || seconds < 0) return "–";
    if (seconds < 60) return Math.ceil(seconds) + " s";
    if (seconds < 3600) return Math.ceil(seconds / 60) + " min";
    return Math.floor(seconds / 3600) + " h " + Math.ceil(seconds % 3600 / 60) + " min";
  }
  function etaCell(item: Item): string {
    if (item.status !== "Downloading") return "";
    const speed = jobSpeed(item);
    if (speed === null || speed === undefined || speed <= 0 || !item.total) return "–";
    return etaText(Math.max(0, item.total - item.downloaded) / speed);
  }
  // Speed + ETA suffix for the tool-download notice (" — 1.2 MB/s ·
  // 12 s bacha"). Empty while the engine has no rate yet — the first
  // 100 ms of a download carry neither, and a bare percent is what
  // the notice showed before.
  function toolSpeedEta(): string {
    if (!ytdlpToolProgress) return "";
    const speed = ytdlpToolProgress.speedBps !== undefined ? " — " + bytes(ytdlpToolProgress.speedBps) + "/s" : "";
    const eta = ytdlpToolProgress.etaSecs !== undefined ? " · " + etaText(ytdlpToolProgress.etaSecs) + " bacha" : "";
    return speed + eta;
  }
  // Closed status vocabulary for the tabs: terminal-but-cancelled jobs
  // sit with Completed, Failed/Interrupted sit with Failed, everything
  // else is Active — so no job is hidden from every tab.
  function tabOf(item: Item): "active" | "completed" | "failed" {
    if (item.status === "Completed" || item.status === "Cancelled") return "completed";
    if (item.status === "Failed" || item.status === "Interrupted") return "failed";
    return "active";
  }

  const active = items.filter((item) => item.status === "Downloading" || item.status === "Pausing" || item.status === "Cancelling").length;
  // Browser-started jobs run in this app too, so they consume a
  // parallel slot like any other active download.
  const activeDesktop = items.filter((item) => item.status === "Downloading" || item.status === "Pausing" || item.status === "Cancelling").length;
  const queued = items.filter((item) => item.status === "Queued").length;
  const done = items.filter((item) => item.status === "Completed").length;
  const attention = items.filter((item) => item.status === "Failed" || item.status === "Interrupted").length;
  const ordered = useMemo(() => items.slice().sort((a, b) => b.createdAt - a.createdAt), [items]);
  // Direction A filtered views, derived from the same ordered list.
  const tabCounts = useMemo(() => ({
    all: ordered.length,
    active: ordered.filter((item) => tabOf(item) === "active").length,
    completed: ordered.filter((item) => tabOf(item) === "completed").length,
    failed: ordered.filter((item) => tabOf(item) === "failed").length
  }), [ordered]);
  const searched = useMemo(() => {
    const query = search.trim().toLowerCase();
    if (!query) return ordered;
    return ordered.filter((item) => (item.name + " " + item.url).toLowerCase().includes(query));
  }, [ordered, search]);
  const tabbed = useMemo(() => statusTab === "all" ? searched : searched.filter((item) => tabOf(item) === statusTab), [searched, statusTab]);
  const kindFiltered = useMemo(() => kindFilter === "all" ? tabbed : tabbed.filter((item) => fileTypeOf(item) === kindFilter), [tabbed, kindFilter]);
  const kindCounts = useMemo(() => {
    const counts: Record<KindFilter, number> = { all: tabbed.length, video: 0, music: 0, documents: 0, compressed: 0, programs: 0, other: 0 };
    for (const item of tabbed) {
      const type = fileTypeOf(item);
      counts[type] += 1;
    }
    return counts;
  }, [tabbed]);
  // The Queues page promises "waiting, running, or needing attention":
  // Failed/Interrupted jobs belong here too, with their Retry action.
  const queueItems = useMemo(() => ordered.filter((item) => tabOf(item) === "active" || tabOf(item) === "failed"), [ordered]);
  // The schedule input's minimum is derived from the 15 s schedule
  // tick, not the 1 s clock — it must not recompute every second.
  const scheduleMin = useMemo(() => new Date(scheduleTick - new Date(scheduleTick).getTimezoneOffset() * 60000).toISOString().slice(0, 16), [scheduleTick]);
  const scheduledItems = useMemo(() => ordered.filter((item) => item.scheduledAt !== undefined).sort((a, b) => (a.scheduledAt || 0) - (b.scheduledAt || 0)), [ordered]);
  const aggregateSpeed = items.reduce((sum, item) => {
    const speed = jobSpeed(item);
    return sum + (typeof speed === "number" ? speed : 0);
  }, 0);
  // Motrix rule for the aggregate too: a real 0 is "0 B/s", but when
  // downloads are running and no rate is known yet the bar shows "–",
  // matching the per-row cells instead of claiming 0 B/s.
  const downloadingCount = items.filter((item) => item.status === "Downloading").length;
  const hasKnownRate = items.some((item) => typeof jobSpeed(item) === "number");
  const aggregateLabel = downloadingCount > 0 && !hasKnownRate ? "–" : aggregateSpeed === 0 ? "0 B/s" : bytes(aggregateSpeed) + "/s";
  const title = pageInfo(page);

  // History writes are throttled (trailing, 500 ms) and guarded,
  // every progress event re-renders items, and an unthrottled
  // JSON.stringify + setItem on each one stalls the UI; a full
  // localStorage (or a denied write) must never throw out of a render
  // effect. itemsRef always holds the latest list, so the trailing
  // write never persists a stale snapshot.
  useEffect(() => {
    if (historyWriteTimer.current !== null) return;
    historyWriteTimer.current = window.setTimeout(() => {
      historyWriteTimer.current = null;
      try { localStorage.setItem(HISTORY_KEY, JSON.stringify(itemsRef.current)); } catch { /* history is best-effort */ }
    }, 500);
  }, [items]);
  // The 500 ms trailing write above can lose the last state when the app
  // closes or the window hides before the timer fires — the next startup
  // would then re-seed stale statuses. Flush the pending write
  // synchronously on beforeunload and when the page becomes hidden, so
  // the history on disk is never older than the last committed list.
  useEffect(() => {
    const flushHistory = () => {
      if (historyWriteTimer.current !== null) {
        window.clearTimeout(historyWriteTimer.current);
        historyWriteTimer.current = null;
      }
      try { localStorage.setItem(HISTORY_KEY, JSON.stringify(itemsRef.current)); } catch { /* history is best-effort */ }
    };
    const onVisibilityChange = () => { if (document.visibilityState === "hidden") flushHistory(); };
    window.addEventListener("beforeunload", flushHistory);
    document.addEventListener("visibilitychange", onVisibilityChange);
    return () => {
      window.removeEventListener("beforeunload", flushHistory);
      document.removeEventListener("visibilitychange", onVisibilityChange);
    };
  }, []);
  useEffect(() => { localStorage.setItem(CONNECTIONS_KEY, String(connections)); }, [connections]);
  // The backend holds browser starts and resumes to this same
  // limit, so sync it there on load and on every change. A failed
  // sync leaves the dispatcher enforcing the limit for desktop
  // jobs while browser jobs queue in the backend, so it surfaces.
  useEffect(() => {
    localStorage.setItem(PARALLEL_KEY, String(parallel));
    void invoke("set_parallel_limit", { parallel }).catch((error) => setNotice("Could not apply the simultaneous download limit: " + String(error)));
  }, [parallel]);
  useEffect(() => { localStorage.setItem(CLIPBOARD_WATCH_KEY, clipboardWatch ? "1" : "0"); }, [clipboardWatch]);
  // The Tauri clipboard-manager plugin, not the webview's
  // navigator.clipboard — polling the web clipboard every 2 s with
  // only a focus guard was missing. The plugin read is
  // an explicit, user-opted-in capability
  // (clipboard-manager:allow-read-text) and returns "" when the
  // clipboard holds no text. No npm package is needed: this is the
  // same invoke the plugin's readText() wraps
  // ("plugin:clipboard-manager|read_text").
  useEffect(() => {
    if (!clipboardWatch) return;
    const timer = window.setInterval(async () => {
      if (!document.hasFocus()) return;
      let text: string;
      try { text = await invoke<string>("plugin:clipboard-manager|read_text"); } catch { return; }
      if (!text) return;
      const found = text.match(/https?:\/\/[^\s"'<>]+/gi) || [];
      const fresh: string[] = [];
      for (const raw of found) {
        const url = raw.replace(/[),.;]+$/, "");
        if (seenClipboardUrls.current.has(url)) continue;
        seenClipboardUrls.current.add(url);
        if (itemsRef.current.some((item) => item.url === url)) continue;
        if (isClipboardMediaUrl(url)) fresh.push(url);
      }
      if (fresh.length) {
        setGrabbedLinks((current) => [...current, ...fresh.filter((url) => !current.includes(url))]);
        // A notice from the last visit ("That link could not
        // be queued") must not still be showing when the dialog
        // reopens — nothing about it was cleared on close.
        setLinkGrabberNotice("");
        setLinkGrabberOpen(true);
      }
    }, 2000);
    return () => window.clearInterval(timer);
  }, [clipboardWatch]);
  useEffect(() => {
    localStorage.setItem(SPEED_LIMIT_KEY, String(speedLimit));
    void invoke("set_speed_limit", { bytesPerSecond: speedLimit }).catch((error) => setNotice("Could not apply speed limit: " + String(error)));
  }, [speedLimit]);
  // The 1 s clock drives speed/ETA staleness only. Scheduled starts use
  // the separate 15 s schedule tick (see the dispatcher), so the
  // dispatcher and the schedule input's minimum do not re-run every
  // second.
  // A stale rate only ever shows on a Downloading row
  // (jobSpeed returns early otherwise), so when nothing is
  // downloading the tick has nothing to update — skip the setClock
  // instead of re-rendering the whole app every second while idle.
  // While any transfer runs, the tick behaves exactly as before.
  useEffect(() => {
    const timer = window.setInterval(() => {
      if (itemsRef.current.some((item) => item.status === "Downloading")) setClock(Date.now());
    }, 1000);
    const scheduleTimer = window.setInterval(() => setScheduleTick(Date.now()), 15000);
    return () => { window.clearInterval(timer); window.clearInterval(scheduleTimer); };
  }, []);
  useEffect(() => {
    void refreshJobStoreError();
    // The tick is the backstop for every event lost before the
    // listeners were up: waiting pairing prompts and browser
    // jobs are pulled in within one tick, and a queued browser
    // job then dispatches in this session.
    void refreshPairings();
    void reconcileJobs();
  }, [scheduleTick]);
  // Direction A shortcuts: Ctrl/Cmd+N opens Add (never while typing);
  // Escape closes the topmost layer (context menu, dialog, inspector);
  // Delete removes and P pauses/resumes the selected row.
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      // The pairing prompt owns the keyboard while it is up: no
      // dialog opens under it and no row action fires behind it.
      if (linkPairing) return;
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "n") {
        if (isTypingTarget(event.target)) return;
        event.preventDefault();
        // A dialog must never open under an open context menu: dismiss
        // the menu first (it is the only dialog opener reachable while
        // the menu is up — buttons sit behind the menu overlay).
        setContextMenu(null);
        setAddOpen(true);
      } else if (event.key === "Escape") {
        if (contextMenu) setContextMenu(null);
        else if (linkGrabberOpen) setLinkGrabberOpen(false);
        else if (grabberOpen) setGrabberOpen(false);
        else if (addOpen) { setAddOpen(false); setScheduleAt(""); setUrl(""); setFilename(""); }
        else setSelectedId(null);
      } else if (!addOpen && !grabberOpen && !linkGrabberOpen && !contextMenu && selectedId && !isTypingTarget(event.target) && !event.ctrlKey && !event.metaKey && !event.altKey) {
        const item = items.find((entry) => entry.id === selectedId);
        if (!item) return;
        if (event.key === "Delete" || event.key === "Backspace") {
          event.preventDefault();
          // Same gate as the row × button and context-menu Remove: a
          // live transfer must not be killed (and its partial file
          // deleted) from the keyboard. Also blocked while a
          // cancel/remove is already in flight for this row.
          if (canRemove(item) && !busyIds.includes(selectedId)) void remove(selectedId);
        } else if (event.key.toLowerCase() === "p") {
          if (item.status === "Downloading") void pause(item);
          else if (item.status === "Paused") void resume(item);
        }
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [addOpen, grabberOpen, linkGrabberOpen, selectedId, items, contextMenu, busyIds, linkPairing]);

  // Seed the queue from the durable job database on startup, then send
  // the merged desktop list back so jobs the store does not know yet
  // (older history, queued jobs that never started) enter the database.
  // Stored rows win by id; local history fills the rest.
  // The dispatcher must not auto-start anything until this initial
  // merge has
  // run — a stale local row re-queued from history would otherwise start
  // before the authoritative jobs.json state lands, and that start would
  // durably overwrite the stored row via start_job. Seeded also flips
  // true when get_jobs fails, so a dead backend cannot wedge the queue
  // forever.
  const [seeded, setSeeded] = useState(false);
  const seededRef = useRef(false);
  useEffect(() => {
    if (seededRef.current) return;
    seededRef.current = true;
    const storeErrorChecked = refreshJobStoreError();
    void invoke<Array<StoredJob>>("get_jobs").then(async (rows) => {
      const stored = rows.map(storedJobToItem);
      const byId = new Map(itemsRef.current.map((item) => [item.id, item]));
      const initialById = new Map(initialItems.map((item) => [item.id, item]));
      // Ids whose stored row the skip below dropped. The local row
      // wins in memory, but the stored row is authoritative — skipped ids
      // stay out of the sync_jobs payload below as belt-and-braces (the
      // backend already skips ids it knows, so the echo could not
      // overwrite them; this guards a future sync_jobs change). The
      // exclusion also keeps a row removed this session out of the
      // payload, so the sync cannot re-insert it after remove_job
      // already dropped the durable row.
      const skipped = new Set<string>();
      for (const item of stored) {
        // Never overwrite a row that moved since startup. The seed
        // snapshot is taken before any of those moves, so it can
        // hold Paused for a resume the user already queued (the
        // durable due marker would hold a slot while the frontend
        // row sits Paused and never dispatches), Queued for a row
        // already cancelled or removed, or Downloading for a
        // browser job that already finished. A row still identical
        // to its startup state takes the stored row as before.
        const local = byId.get(item.id);
        if (!local && initialById.has(item.id)) { skipped.add(item.id); continue; }
        if (local && changedSinceStartup(local, initialById.get(item.id))) { skipped.add(item.id); continue; }
        byId.set(item.id, item);
      }
      // Drop stale one-shot schedules from stored rows too (a
      // started or finished job whose row still carries its old
      // start time), or the next startup would put it back on the
      // Scheduler page. A recurring series keeps its armed run.
      const merged = Array.from(byId.values()).sort((a, b) => b.createdAt - a.createdAt).map(forgetStaleSchedule);
      setItems(merged);
      // A waiting series takes its wake again at startup: the
      // backend heal may have recomputed its next run while the
      // app was closed, and the wake registered for the old run
      // is in the past. Re-registering the same wake is harmless.
      for (const item of merged) {
        if (item.status === "Queued" && item.recurrence && item.scheduledAt
          && item.scheduledAt > Date.now() && item.queuedDueAt === undefined) {
          void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: toLocalDateTimeInput(item.scheduledAt) }).catch(() => {});
        }
      }
      // Same finished-in-the-gap heal as the reconcile pull: a
      // stored row that finished before the listeners were up
      // goes back to the queue for its armed run now, not at the
      // next launch. The shared in-flight guard keeps the two
      // pulls from asking twice for the same row.
      requeueFinishedRecurring(rows);
      await storeErrorChecked;
      const desktop = merged.filter((item) => !skipped.has(item.id));
      // Awaited, not fire-and-forget: a refused save must surface, or
      // jobs from the last session live only in memory and local
      // history and vanish on the next restart with no user signal.
      if (desktop.length) {
        const failed = await syncJobs(desktop);
        if (failed.length) {
          setNotice(failed.length === 1
            ? "One job from the last session could not be saved to the job history and will not survive a restart."
            : failed.length + " jobs from the last session could not be saved to the job history and will not survive a restart.");
        }
      }
    }).catch(() => {}).finally(() => setSeeded(true));
  }, []);

  useEffect(() => {
    let alive = true;
    void invoke<string | null>("get_ffmpeg_path").then((path) => {
      if (alive && path) setFfmpegPath(path);
    }).catch(() => {});
    return () => { alive = false; };
  }, []);

  useEffect(() => { if (page === "settings") { void loadYtDlpTools(); void loadLinkStatus(); } }, [page]);

  useEffect(() => {
    let alive = true;
    let cleanup: Array<() => void> = [];
    (async () => {
      const listeners = await Promise.all([
        listen<{ tool: string; downloaded: number; total?: number; percent?: number; speedBps?: number; etaSecs?: number }>("ytdlp-tool-progress", ({ payload }) => {
          setYtdlpToolProgress({ tool: payload.tool, percent: payload.percent, speedBps: payload.speedBps, etaSecs: payload.etaSecs });
        }),
        listen<{ jobId: string; progress: Progress }>("download-progress", ({ payload }) => {
          // Progress for a row the frontend does not have means
          // its started event was lost; pull the row in so the
          // transfer is visible and counts against the limit.
          noteUnknownJob(payload.jobId);
          // Segment counts ride the same event and are kept when
          // the transfer reports them.
          recordSpeedSample(speedSamples.current, payload.jobId, payload.progress.downloaded, Date.now());
          setItems((current) => current.map((item) => {
            if (item.id !== payload.jobId) return item;
            // A late tick must not move a settled row: a cancelled
            // row creeping up in percent while nothing downloads is
            // exactly the lie a lost cancel used to tell.
            if (["Paused", "Completed", "Failed", "Interrupted", "Cancelled"].includes(item.status)) return item;
            // A tick may omit total, and may carry a non-finite
            // percent (NaN from a 0/0 division upstream) — keep the
            // row's total and percent in those cases, and store the
            // percent rounded, so the table and inspector never render
            // 37.4829…% or NaN%.
            const total = payload.progress.total ?? item.total;
            const incoming = payload.progress.percent;
            const percent = typeof incoming === "number" && Number.isFinite(incoming)
              ? Math.round(Math.max(0, Math.min(100, incoming)))
              : item.percent;
            return {
              ...item,
              downloaded: payload.progress.downloaded,
              total,
              percent,
              segmentsDone: payload.progress.segments_done ?? item.segmentsDone,
              segmentsTotal: payload.progress.segments_total ?? item.segmentsTotal,
              // A progress event must not overwrite the detail of a
              // Pausing/Cancelling row or a terminal row (e.g. a late
              // event arriving after the user paused) — the status is
              // never overwritten here, and neither is its detail.
              detail: ["Pausing", "Cancelling", "Paused", "Completed", "Failed", "Interrupted", "Cancelled"].includes(item.status)
                ? item.detail
                : item.kind === "hls"
                  ? "Downloading media segments · " + percent + "%"
                  : bytes(payload.progress.downloaded) + (total ? " of " + bytes(total) : " downloaded")
            };
          }));
        }),
        listen<{ jobId: string; path: string }>("download-complete", ({ payload }) => {
          const unknownPull = noteUnknownJob(payload.jobId);
          // Terminal state: the rate sample is done, and a schedule
          // that fired long ago must not linger on the Scheduler page.
          speedSamples.current.delete(payload.jobId);
          // The start settled, the id leaves the in-flight and
          // busy sets so a later cancel routes by status again.
          startingIds.current.delete(payload.jobId);
          setBusyIds((current) => current.filter((id) => id !== payload.jobId));
          setItems((current) => current.map((item) => {
            if (item.id !== payload.jobId) return item;
            if (item.status === "Completed" || item.status === "Cancelled") return item;
            // A duplicate finish for a series already waiting
            // on its next run must not rest it finished again.
            if (item.status === "Queued" && item.queuedDueAt === undefined && item.scheduledAt && item.scheduledAt > Date.now()) return item;
            if (item.recurrence) {
              // The row rests Completed with its recurrence and
              // armed run kept until the backend answers. Queueing
              // it here on the armed time is the double-fire: a run
              // longer than the interval leaves that time in the
              // past, the dispatcher fires the stale run before the
              // answer lands, and the advance then arms the run
              // after it beside the extra start. The answer sends
              // the row back to the queue for the recomputed next
              // run as a fresh download, or rests it Completed with
              // the schedule cleared when the series ended. A call
              // that fails leaves it resting finished and armed for
              // the reconcile pull on the schedule tick to retry.
              requestRecurringRequeue(payload.jobId);
              return { ...item, status: "Completed", percent: 100, targetPath: payload.path || item.targetPath, queuedDueAt: undefined, detail: "Saved · " + payload.path, error: undefined };
            }
            return { ...item, status: "Completed", percent: 100, targetPath: payload.path || item.targetPath, detail: "Saved · " + payload.path, error: undefined, scheduledAt: undefined, queuedDueAt: undefined };
          }));
          // The notice waits for the row when the job was
          // unknown, so it never announces a download the user
          // cannot see; the reconcile above is already running.
          if (unknownPull) void unknownPull.then(() => setNotice("Download completed."));
          else setNotice("Download completed.");
          void refreshJobStoreError();
        }),
        listen<{ jobId: string; targetPath: string }>("download-paused", ({ payload }) => {
          noteUnknownJob(payload.jobId);
          // A paused job's rate sample is done, like complete, cancelled
          // or error — without this a paused row kept a stale sample that
          // skewed the status-bar aggregate.
          speedSamples.current.delete(payload.jobId);
          startingIds.current.delete(payload.jobId);
          setItems((current) => current.map((item) => item.id === payload.jobId
            && !["Completed", "Failed", "Cancelled"].includes(item.status)
            // A live recording has no checkpoint, so "partial file saved"
            // is the wrong words for it — the partial IS the recording.
            ? { ...item, status: "Paused", queuedDueAt: undefined, targetPath: payload.targetPath, detail: item.live ? "Paused · partial recording kept" : "Paused · partial file saved", error: undefined }
            : item));
          void refreshJobStoreError();
        }),
        listen<{ jobId: string }>("download-cancelled", ({ payload }) => {
          noteUnknownJob(payload.jobId);
          speedSamples.current.delete(payload.jobId);
          startingIds.current.delete(payload.jobId);
          setBusyIds((current) => current.filter((id) => id !== payload.jobId));
          setItems((current) => current.map((item) => item.id === payload.jobId
            && item.status !== "Completed" && item.status !== "Cancelled"
            // The live finish arms emit this event too, and a live partial
            // file IS the recording — never wipe its target or claim it
            // was removed. No UI path cancels a live job today (every
            // cancel call site is live-gated), so this is the finishing
            // race only, but the row must stay honest if it ever fires:
            // the recording stays on disk, with its size.
            ? item.live
              ? { ...item, status: "Cancelled", detail: "Recording stopped · partial file kept", scheduledAt: undefined, queuedDueAt: undefined, recurrence: undefined, recurrenceWeekday: undefined, recurrenceEndMs: undefined, recurrenceMaxRetries: undefined, recurrenceRetries: undefined }
              : { ...item, status: "Cancelled", detail: "Cancelled · partial file removed", targetPath: undefined, downloaded: 0, percent: 0, scheduledAt: undefined, queuedDueAt: undefined, recurrence: undefined, recurrenceWeekday: undefined, recurrenceEndMs: undefined, recurrenceMaxRetries: undefined, recurrenceRetries: undefined }
            : item));
          void refreshJobStoreError();
        }),
listen<{ jobId: string; error: string; targetPath?: string }>("download-error", ({ payload }) => {
          const unknownPull = noteUnknownJob(payload.jobId);
          speedSamples.current.delete(payload.jobId);
          startingIds.current.delete(payload.jobId);
          setBusyIds((current) => current.filter((id) => id !== payload.jobId));
          setItems((current) => current.map((item) => {
            if (item.id !== payload.jobId) return item;
            if (item.status === "Failed" || item.status === "Completed" || item.status === "Cancelled") return item;
            if (item.status === "Queued" && item.queuedDueAt === undefined && item.scheduledAt && item.scheduledAt > Date.now()) return item;
            if (item.recurrence) {
              // A failed transfer still counts as an occurrence,
              // so the series re-queues for its next run and does
              // not consume a retry; the cap is for starts that
              // never launched. Same resting rule as the complete
              // handler above: the row rests Failed with its
              // recurrence, armed run and checkpoint kept until
              // the backend answer, never Queued on a possibly
              // stale armed time the dispatcher would fire at
              // once. The answer queues it for the recomputed
              // next run, checkpoint kept so that run resumes the
              // partial, or rests it Failed with the schedule
              // cleared when the series ended.
              requestRecurringRequeue(payload.jobId);
              return { ...item, status: "Failed", targetPath: payload.targetPath || item.targetPath, queuedDueAt: undefined, detail: "Transfer interrupted · partial data kept", error: payload.error };
            }
            return { ...item, status: "Failed", detail: "Transfer interrupted · partial data kept", targetPath: payload.targetPath || item.targetPath, error: payload.error, scheduledAt: undefined, queuedDueAt: undefined };
          }));
          if (unknownPull) void unknownPull.then(() => setNotice(payload.error));
          else setNotice(payload.error);
          void refreshJobStoreError();
        }),
        listen<LinkPairing>("link-pairing-request", ({ payload }) => {
          // Queue behind any prompt already waiting instead of
          // overwriting it; the pull may also deliver the same
          // prompt, so an id already queued is not added twice.
          if (dismissedPairingIds.current.has(payload.id)) return;
          if (!pairingSeenSeq.current.has(payload.id)) {
            pairingSeenSeq.current.set(payload.id, ++pairingSeq.current);
          }
          setLinkPairings((current) => current.some((prompt) => prompt.id === payload.id)
            ? current
            : [...current, payload]);
        }),
        listen<{ id: string }>("link-pairing-dismissed", ({ payload }) => {
          // Answered elsewhere or timed out: only that prompt
          // leaves the queue, the next one takes its place.
          dismissedPairingIds.current.add(payload.id);
          pairingSeenSeq.current.delete(payload.id);
          setLinkPairings((current) => current.filter((prompt) => prompt.id !== payload.id));
        }),
        listen<{ jobId: string }>("download-queued", ({ payload }) => {
          // A queued browser job the frontend does not have is
          // stranded until its row is pulled in and the
          // dispatcher can start it when a slot frees.
          noteUnknownJob(payload.jobId);
        }),
        listen<{ jobId: string; name: string; url: string; kind: string; status?: string; error?: string | null; resumed?: boolean; queuedDueAt?: number; targetPath?: string | null; representationId?: string | null; audioRepresentationId?: string | null; connections?: number | null; live?: boolean | null }>("link-job-started", ({ payload }) => {
          // A paired extension started (or resumed) this job in the
          // backend. Add its row so progress events have somewhere
          // to land, or flip the existing row back to Downloading
          // on a resume; the durable row already exists either way.
          // With every parallel slot taken the backend queues the
          // job instead: the row says Queued and the dispatcher
          // starts it when a slot frees, like any desktop job.
          const queued = payload.status === "Queued";
          // The backend echoes the row's actual state: a task that
          // paused, failed, completed or was cancelled before the
          // echo must not come back as Downloading with nothing
          // behind it, stranding the row there.
          const echoedStatus: Status = queued ? "Queued"
            : payload.status === "Paused" ? "Paused"
            : payload.status === "Failed" ? "Failed"
            : payload.status === "Completed" ? "Completed"
            : payload.status === "Cancelled" ? "Cancelled"
            : "Downloading";
          const echoedDetail = queued ? "Waiting for a free slot"
            : echoedStatus === "Paused" ? "Paused · partial file saved"
            : echoedStatus === "Failed" ? "Could not start"
            : echoedStatus === "Completed" ? "Saved · " + (payload.targetPath || "")
            : echoedStatus === "Cancelled" ? (payload.live ? "Recording stopped · partial file kept" : "Cancelled · partial file removed")
            : "Downloading from browser";
          setItems((current) => current.some((item) => item.id === payload.jobId)
            ? current.map((item) => item.id === payload.jobId
              // A resume the user cancelled while it was starting
              // already flipped this row to Cancelled; the stale
              // Downloading echo must not resurrect it with no task
              // behind it. The backend refuses to resume a finished
              // job, so a terminal row here is always that race. A
              // Paused or Failed row is settled the same way for a
              // fresh-start echo, which belongs to a new job and
              // must never flip it back to Downloading; only a
              // resume echo may do that, and the backend emits it
              // atomically with the row state it carries, so a
              // resume that already paused again echoes Paused.
              && item.status !== "Cancelled" && item.status !== "Completed"
              && !(echoedStatus === "Downloading" && !payload.resumed
                && (item.status === "Paused" || item.status === "Failed")) ? {
                ...item,
                status: echoedStatus,
                detail: echoedDetail,
                // A task that failed before the echo already set
                // its error from the terminal event; the echo
                // carries the recorded error and must not wipe it
                // back to a bare "Could not start".
                error: echoedStatus === "Failed" ? (payload.error || item.error) : undefined,
                percent: echoedStatus === "Completed" ? 100
                  : echoedStatus === "Cancelled" && !item.live ? 0 : item.percent,
                downloaded: echoedStatus === "Cancelled" && !item.live ? 0 : item.downloaded,
                // A queued resume is due now by its marker, not
                // by moving the schedule: a recurring series keeps
                // its armed next run untouched and the dispatcher
                // must not advance it for a resume. A queued
                // one-shot resume drops its old schedule the same
                // way an immediate resume bypasses it.
                scheduledAt: queued ? (item.recurrence ? item.scheduledAt : undefined) : item.scheduledAt,
                queuedDueAt: queued ? (payload.queuedDueAt ?? item.queuedDueAt) : undefined,
                // A cancelled echo drops the target like the
                // cancelled event does, so the row cannot point a
                // later cancel at a file already deleted. A live
                // recording keeps its partial file either way.
                targetPath: echoedStatus === "Cancelled" && !item.live
                  ? undefined : payload.targetPath || item.targetPath,
                representationId: payload.representationId || item.representationId,
                audioRepresentationId: payload.kind === "ytdlp" ? undefined : payload.audioRepresentationId || item.audioRepresentationId,
                connections: payload.connections || item.connections,
                live: payload.live || item.live
              } : item)
            : [...current, {
            id: payload.jobId,
            name: payload.name,
            url: payload.url,
            kind: (["direct", "hls", "dash", "ytdlp"].includes(payload.kind) ? payload.kind : "direct") as Kind,
            status: echoedStatus,
            percent: echoedStatus === "Completed" ? 100 : 0,
            downloaded: 0,
            detail: echoedDetail,
            error: echoedStatus === "Failed" ? (payload.error || undefined) : undefined,
            queuedDueAt: queued ? payload.queuedDueAt : undefined,
            targetPath: echoedStatus === "Cancelled" && !payload.live
              ? undefined : payload.targetPath || undefined,
            representationId: payload.representationId || undefined,
            audioRepresentationId: payload.audioRepresentationId || undefined,
            connections: payload.connections || undefined,
            live: payload.live || undefined,
            createdAt: Date.now()
          }]);
          void refreshJobStoreError();
        })
      ]);
      if (!alive) listeners.forEach((fn) => fn());
      else {
        cleanup = listeners;
        // Listeners first, then pull: anything the backend
        // emitted before this point is in the pull, anything
        // after it arrives by event, and the merges drop the
        // overlap by id. This is the gap a pairing prompt or a
        // browser job used to fall into at startup.
        void refreshPairings();
        void reconcileJobs();
      }
    })().catch((error) => setNotice(String(error)));
    return () => { alive = false; cleanup.forEach((fn) => fn()); };
  }, []);

  useEffect(() => {
    // Never auto-start before the initial get_jobs merge — a stale local
    // row must not start (and get echoed back as Downloading) before the
    // authoritative jobs.json state lands.
    if (!seeded) return;
    // Slots count every active download (see activeDesktop),
    // browser-started included: those jobs run in this app too,
    // so they consume a parallel slot like any other.
    const slots = Math.max(0, parallel - activeDesktop);
    // Skip ids with a start, cancel or remove already in flight.
    // A cancel or remove marks its row busy before any await, so
    // a queued series cannot fire while its schedule is being
    // torn down or its row deleted. The optimistic flip
    // below is not enough on its own: the effect can re-run before the
    // flip commits (StrictMode double effects, a schedule re-run), and
    // the Set — stable across renders — closes that window. Due times
    // are checked against the 15 s schedule tick, not the 1 s clock, so
    // this effect does not re-run every second.
    const next = items.filter((item) => item.status === "Queued" && !startingIds.current.has(item.id) && !busyIdsRef.current.includes(item.id) && (item.queuedDueAt !== undefined || !item.scheduledAt || item.scheduledAt <= scheduleTick)).slice(0, slots);
    if (!next.length) return;
    const ids = new Set(next.map((item) => item.id));
    next.forEach((item) => startingIds.current.add(item.id));
    setItems((current) => current.map((item) => ids.has(item.id) && item.status === "Queued" ? { ...item, status: "Downloading", queuedDueAt: undefined, detail: "Starting transfer…" } : item));
    next.forEach(async (item) => {
      // A recurring series re-arms BEFORE this occurrence
      // starts — the next run is armed in the durable row first, so
      // a crash mid-download cannot lose the series, and the advance
      // is idempotent: a second dispatcher pass for the same
      // occurrence gets the armed time back instead of advancing
      // twice, so a series never fires twice for one occurrence.
      let seriesEnded = false;
      // A due-now marker means this start is not a schedule firing:
      // a queued resume continues the current occurrence, and an
      // occurrence recovered after its advance already armed the
      // next run. Either way the series must not advance here, and
      // the armed run and its OS wake stay as they are.
      const firedSchedule = Boolean(item.scheduledAt && item.queuedDueAt === undefined);
      if (item.queuedDueAt !== undefined && item.scheduledAt) {
        if (item.recurrence) {
          if (item.scheduledAt > Date.now()) {
            void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: toLocalDateTimeInput(item.scheduledAt) }).catch(() => {});
          }
        } else {
          void invoke("cancel_app_wake", { jobId: item.id }).catch(() => {});
          setItems((current) => current.map((entry) => entry.id === item.id && (entry.status === "Downloading" || entry.status === "Pausing" || entry.status === "Paused") ? { ...entry, scheduledAt: undefined } : entry));
        }
      }
      if (firedSchedule && item.scheduledAt) {
        void invoke("cancel_app_wake", { jobId: item.id }).catch(() => {});
        if (item.recurrence) {
          try {
            const armed = await invoke<number | null>("advance_schedule", { jobId: item.id, firedAtMs: item.scheduledAt });
            if (armed) {
              // The OS wake for the next run replaces the one that
              // just fired.
              void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: toLocalDateTimeInput(armed) }).catch(() => {});
              setItems((current) => current.map((entry) => entry.id === item.id && (entry.status === "Downloading" || entry.status === "Pausing" || entry.status === "Paused")
                ? { ...entry, scheduledAt: armed, detail: entry.status === "Downloading" ? "Starting · next run " + new Date(armed).toLocaleString() : entry.detail }
                : entry));
            } else {
              // The series reached its end: this is the last run.
              seriesEnded = true;
              setItems((current) => current.map((entry) => entry.id === item.id && (entry.status === "Downloading" || entry.status === "Pausing" || entry.status === "Paused") ? { ...entry, scheduledAt: undefined, queuedDueAt: undefined, recurrence: undefined, recurrenceWeekday: undefined, recurrenceEndMs: undefined, recurrenceMaxRetries: undefined, recurrenceRetries: undefined } : entry));
            }
          } catch {
            // The advance failed (backend unavailable): start this
            // occurrence anyway. The row keeps its old schedule,
            // and the finish handler rests it terminal until the
            // re-queue answer recomputes the next run, so the
            // stale armed time never fires a second occurrence.
          }
        } else {
          // The schedule has fired: forget it so the job leaves the
          // Scheduler page and badge now, and pass no schedule to the
          // start call below — the backend records the value it is
          // given in the durable row, and a stale one would bring the
          // job back onto the Scheduler page after a restart.
          setItems((current) => current.map((entry) => entry.id === item.id && (entry.status === "Downloading" || entry.status === "Pausing" || entry.status === "Paused") ? { ...entry, scheduledAt: undefined } : entry));
        }
      }
      try {
        if (item.kind === "ytdlp") {
          // The format selector is representationId (+ "+" +
          // audioRepresentationId for a merged pick) — the backend
          // re-runs the identical yt-dlp command on resume, and yt-dlp
          // resumes from its .part files. A row picked from
          // the Inspect panel carries the engine's fallback chain as
          // its representationId (audioRepresentationId unset), so it
          // passes through here unchanged.
          const formatSelector = item.audioRepresentationId
            ? (item.representationId || "") + "+" + item.audioRepresentationId
            : (item.representationId || "");
          const targetPath = await invoke<string>("start_ytdlp_download", {
            jobId: item.id, url: item.url, formatSelector, filename: item.name,
            targetPath: item.targetPath || null, scheduledAt: null
          });
          setItems((current) => current.map((entry) => entry.id === item.id && entry.status !== "Completed" && entry.status !== "Cancelled" ? { ...entry, targetPath } : entry));
        } else if (item.kind === "hls") {
          // A live row records the stream as it arrives — the live
          // command keeps the partial .ts file on pause, because the
          // partial file IS the recording. A live row only ever reaches
          // this command as a brand-new recording: there is NO checkpoint
          // to reuse, and the engine re-records from the live edge and
          // truncates the target — so no live row is ever re-queued on an
          // existing target (Pause is terminal; see resume()/readItems).
          // The VOD half of this branch reuses its on-disk checkpoint
          // instead of reserving a fresh target and restarting from
          // scratch. The returned path is stored so Cancel works while
          // the job is running (VOD only — Cancel is never offered for
          // live).
          // A queued or resumed job keeps the connections it was
          // recorded with, the same count a browser resume passes;
          // the live setting applies to a fresh start only.
          const startConnections = item.connections ?? connections;
          const targetPath = item.live
            ? await invoke<string>("start_hls_live_download", { jobId: item.id, url: item.url, representationId: item.representationId || null, audioRepresentationId: item.audioRepresentationId || null, filename: item.name, targetPath: item.targetPath || null, scheduledAt: null })
            : await invoke<string>("start_hls_download", { jobId: item.id, url: item.url, representationId: item.representationId || null, audioRepresentationId: item.audioRepresentationId || null, filename: item.name, targetPath: item.targetPath || null, connections: startConnections, scheduledAt: null });
          setItems((current) => current.map((entry) => entry.id === item.id && entry.status !== "Completed" && entry.status !== "Cancelled" ? { ...entry, targetPath, ...(item.live ? {} : { connections: startConnections }) } : entry));
        } else if (item.kind === "dash") {
          // Pass the paused/failed job's target back so the backend
          // reuses its on-disk checkpoint instead of reserving a fresh
          // target and restarting from scratch. The returned path is
          // stored so Pause/Cancel work while the job is running.
          const startConnections = item.connections ?? connections;
          const targetPath = await invoke<string>("start_dash_download", {
            jobId: item.id, url: item.url, representationId: item.representationId,
            audioRepresentationId: item.audioRepresentationId || null, filename: item.name,
            targetPath: item.targetPath || null, connections: startConnections, scheduledAt: null
          });
          // Remember the connections this job started with, so the
          // inspector shows the job's own value, not the live setting.
          setItems((current) => current.map((entry) => entry.id === item.id && entry.status !== "Completed" && entry.status !== "Cancelled" ? { ...entry, targetPath, connections: startConnections } : entry));
        } else {
          // A resumed direct download keeps the connections it started
          // with — the live setting applies to a fresh start only.
          // start_download records the start-time count in the
          // durable store, so a resume after an app restart reuses it
          // instead of the current setting; a job started before its
          // connections were recorded (item.connections unset) falls
          // back to the live setting, as before, and that start
          // records it.
          const startConnections = item.connections ?? connections;
          const targetPath = await invoke<string>("start_download", {
            jobId: item.id, url: item.url, filename: item.name, targetPath: item.targetPath || null, connections: startConnections, scheduledAt: null
          });
          // Remember the connections this job started with, so the
          // inspector shows the job's own value, not the live setting.
          setItems((current) => current.map((entry) => entry.id === item.id && entry.status !== "Completed" && entry.status !== "Cancelled" ? { ...entry, targetPath, connections: startConnections } : entry));
        }
      } catch (error) {
        // The backend aborted a start whose pause or cancel landed
        // while it was starting: it already flipped the row to
        // Paused or Cancelled and emitted the event, so the row
        // must not flip to Failed here.
        if (String(error) === "Download cancelled before it started.") return;
        if (String(error) === "Download paused before it started.") return;
        // Another start already owns this job (a browser resume
        // claimed it first): the row stays Downloading and that
        // transfer's events land on it, instead of flipping Failed
        // under a running download.
        if (String(error) === "This download is already running.") return;
        // The app is closing and the backend refused the start
        // before recording anything: the durable row is still
        // Queued and the next launch dispatches it, so flipping
        // it to Failed here would lose the queue entry. A
        // recurring occurrence that fired into the close has
        // already armed its next run, which would hide this
        // occurrence until then, so it is marked due now for
        // the next launch instead of being skipped.
        if (String(error) === "ThunderLoad is closing, so this download was not started.") {
          if (firedSchedule && item.recurrence && !seriesEnded) {
            void invoke("queue_resume", { jobId: item.id }).catch(() => {});
          }
          return;
        }
        // A cancel or finish that landed while the start was
        // failing owns the row now; the failure flips below must
        // not overwrite it back to Queued or Failed.
        const stillStarting = (entry: Item) => entry.id === item.id
          && (entry.status === "Downloading" || entry.status === "Pausing");
        // A failed scheduled start counts against the series
        // retry cap — the series stays armed for its next run until
        // the cap is hit.
        if (firedSchedule && item.scheduledAt && item.recurrence && !seriesEnded) {
          let kept: number | null | undefined;
          try { kept = await invoke<number | null>("note_schedule_failure", { jobId: item.id }); }
          catch { kept = undefined; }
          if (kept) {
            // The backend recomputes the next run when
            // the armed time is stale, so the OS wake registered for
            // the armed time moves with it (schedule_app_wake
            // replaces the same job's wake).
            void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: toLocalDateTimeInput(kept) }).catch(() => {});
            setItems((current) => current.map((entry) => stillStarting(entry)
              ? { ...entry, status: "Queued", scheduledAt: kept, queuedDueAt: undefined, detail: "Start failed · next run " + new Date(kept).toLocaleString(), error: String(error) }
              : entry));
            return;
          }
          if (kept === null) {
            setItems((current) => current.map((entry) => stillStarting(entry)
              ? { ...entry, status: "Failed", detail: "Start failed · series stopped after repeated failures", error: String(error), scheduledAt: undefined, queuedDueAt: undefined, recurrence: undefined, recurrenceWeekday: undefined, recurrenceEndMs: undefined, recurrenceMaxRetries: undefined, recurrenceRetries: undefined }
              : entry));
            return;
          }
          // The backend could not be reached: rest Failed below
          // with the schedule kept on the row. The reconcile pull
          // on the schedule tick then retries from the stored
          // row, or the startup recovery settles it, rather than
          // the series dying silently or firing on a stale time.
        } else if (item.queuedDueAt !== undefined || seriesEnded) {
          // A queued resume that could not start clears its marker
          // in the store, or the next startup would dispatch it
          // again. Clearing the marker leaves the row Failed, so a
          // recurring series then re-queues for its armed next run
          // in the same breath: resting Failed would stall the
          // series for the rest of the session, because the
          // dispatcher only starts Queued rows. The re-queue drops
          // the due marker and waits for the next run, so the
          // failed start is never retried at once. A one-shot job,
          // or a series with no next run left, rests Failed with
          // its schedule cleared.
          let nextRun: number | null = null;
          let confirmed = false;
          try {
            await invoke("note_queued_start_failure", { jobId: item.id, error: String(error) });
            if (item.recurrence && !seriesEnded) {
              nextRun = await invoke<number | null>("requeue_recurring_job", { jobId: item.id });
            }
            confirmed = true;
          } catch {
            // The backend could not be reached, so neither write is
            // confirmed. The row still leaves Downloading below,
            // and the startup recovery settles the store row.
          }
          if (nextRun) {
            const armedNextRun = nextRun;
            // The backend recomputes the next run when the armed
            // time is stale, so the OS wake moves with it.
            void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: toLocalDateTimeInput(armedNextRun) }).catch(() => {});
            setItems((current) => current.map((entry) => stillStarting(entry)
              ? { ...entry, status: "Queued", percent: 0, downloaded: 0, segmentsDone: undefined, segmentsTotal: undefined, scheduledAt: armedNextRun, queuedDueAt: undefined, detail: "Start failed · next run " + new Date(armedNextRun).toLocaleString(), error: String(error) }
              : entry));
            return;
          }
          if (confirmed) {
            setItems((current) => current.map((entry) => stillStarting(entry)
              ? { ...entry, status: "Failed", queuedDueAt: undefined, detail: "Could not start", error: String(error), scheduledAt: undefined, recurrence: undefined, recurrenceWeekday: undefined, recurrenceEndMs: undefined, recurrenceMaxRetries: undefined, recurrenceRetries: undefined }
              : entry));
            return;
          }
          // Unconfirmed: rest Failed with the recurrence and
          // armed run kept, never Queued on that armed time. The
          // armed time can be stale, and an unconfirmed series
          // may already have ended, so an optimistic queue could
          // fire early or after the end. The reconcile pull on
          // the schedule tick settles it from the stored row: a
          // stored Failed armed row re-queues for its next run,
          // and a stored Queued marker row replaces this one and
          // retries the start. The startup recovery is the last
          // backstop when the backend stays unreachable.
          setItems((current) => current.map((entry) => stillStarting(entry)
            ? { ...entry, status: "Failed", queuedDueAt: undefined, detail: "Could not start", error: String(error) }
            : entry));
          return;
        }
        setItems((current) => current.map((entry) => stillStarting(entry)
          ? { ...entry, status: "Failed", queuedDueAt: undefined, detail: "Could not start", error: String(error) }
          : entry));
      } finally {
        // The start settled (target landed or failed), the id
        // leaves the in-flight set so cancel() routes by status again.
        startingIds.current.delete(item.id);
        // The start settled too, so ask the store whether the
        // row landed — a start whose start_job upsert succeeded clears
        // the unsaved mark, one whose write failed (or never ran)
        // leaves it. Runs on every settle path, including the
        // cancelled-before-start return in the catch above.
        await clearUnsavedIfSaved(item.id);
        void refreshJobStoreError();
      }
    });
  }, [items, parallel, connections, scheduleTick, seeded, busyIds]);

  // Returns true when a job was queued OR the request was handed to
  // the Video Grabber for the user to pick a format, false when
  // nothing was queued or opened (invalid URL, past schedule,
  // webpage verdict, live DASH) — downloadGrabbed and the
  // LinkGrabber count on this.
  async function add(value: string, saveAs?: string, requestedKind?: Kind, representationId?: string, audioRepresentationId?: string, live?: boolean, scheduledFor?: string, clearForm = false, scheduleRecurrence?: ScheduleRecurrence): Promise<boolean> {
    const clean = value.trim();
    if (!/^https?:\/\//i.test(clean)) { setNotice("Enter a valid HTTP or HTTPS URL."); return false; }
    let kind: Kind = requestedKind || "direct";
    try {
      if (!requestedKind) {
        const pathname = new URL(clean).pathname.toLowerCase();
        if (pathname.endsWith(".m3u8")) kind = "hls";
        else if (pathname.endsWith(".mpd")) kind = "dash";
      }
    } catch { setNotice("That URL is not valid."); return false; }
    const scheduledAt = scheduledFor ? new Date(scheduledFor).getTime() : undefined;
    if (scheduledAt !== undefined && (!Number.isFinite(scheduledAt) || scheduledAt <= Date.now())) {
      setNotice("Choose a future start time, or clear the schedule field.");
      return false;
    }
    // A repeat needs a first start, and the series end must be
    // after it. The weekly repeat day is the first start's weekday.
    let recurrence: ScheduleRecurrence | undefined;
    if (scheduleRecurrence) {
      if (scheduledAt === undefined) {
        setNotice("Choose a start time to repeat a download.");
        return false;
      }
      if (scheduleRecurrence.kind !== "daily" && scheduleRecurrence.kind !== "weekly") {
        setNotice("Choose Daily or Weekly to repeat a download.");
        return false;
      }
      if (scheduleRecurrence.endMs !== undefined && (!Number.isFinite(scheduleRecurrence.endMs) || scheduleRecurrence.endMs <= scheduledAt)) {
        setNotice("The repeat end must be after the first start time.");
        return false;
      }
      recurrence = {
        kind: scheduleRecurrence.kind,
        weekday: scheduleRecurrence.kind === "weekly" ? new Date(scheduledAt).getDay() : undefined,
        endMs: scheduleRecurrence.endMs,
        maxRetries: scheduleRecurrence.maxRetries
      };
    }
    let resolvedRepId = representationId;
    let resolvedAudioRepId = audioRepresentationId;
    // The paste path derives live from the inspected variants
    // below (a live playlist has no URL-suffix tell); callers that
    // pass live already classified it.
    let resolvedLive = live;
    const openInVideoGrabber = (ytdlp: boolean) => {
      setVideoUrl(clean);
      setAddOpen(false);
      setScheduleAt("");
      setLinkGrabberOpen(false);
      // The LinkGrabber notice must not outlive the dialog it
      // was shown in — it resurfaces stale on the next reopen.
      setLinkGrabberNotice("");
      setGrabbedLinks((current) => current.filter((entry) => entry !== clean && entry.trim() !== clean));
      setGrabberOpen(true);
      if (ytdlp) void inspectYtDlp(clean);
      else void inspect(clean);
    };
    // Paste path only (no requestedKind): a YouTube/social page routes
    // to the yt-dlp inspect flow — the grabber opens and the formats are
    // listed for the user to pick. Everything else asks the engine to
    // classify the URL before any job exists. Callers that pass
    // requestedKind already classified it — the Video page inspected the
    // URL, the grabber only yields media links, and a retry re-queues a
    // job that was already accepted — so they skip this probe.
    // inspect_video rejects a webpage (its error says the URL "is a
    // webpage"); that verdict refuses the add with the Format-support
    // wording and creates no job. Any other probe failure (server refused
    // the metadata probe, network down) is not a webpage verdict: the
    // URL queues exactly as before and start_download still validates it.
    if (!requestedKind) {
      if (isYtDlpPageUrl(clean)) {
        openInVideoGrabber(true);
        // The grabber opened, the request was handled, not
        // failed. Returning false here made the LinkGrabber show
        // "That link could not be queued" for a YouTube URL.
        return true;
      }
      setNotice("Checking link…");
      try {
        // The pasted URL as its own referer: hotlink-protected hosts
        // accept a same-origin referer, and the desktop has no better
        // one. The engine validates it before use.
        const inspected = await invoke<Variant[]>("inspect_video_url", { url: clean, referer: clean });
        // Kind + live come from the inspected variants, not the
        // URL suffix. An extensionless HLS/DASH URL has no suffix to
        // read (it used to queue as "direct" and download raw
        // playlist text), and a live playlist looks identical to a
        // VOD one until its media playlist is read (no ENDLIST) — it
        // used to queue as VOD and fail at start, because the engine
        // rejects live playlists on the VOD path. inspect_video_url
        // classifies by suffix first, then by Content-Type, so its
        // kind is the engine's own verdict; isLive rides on the
        // variants (HLS without ENDLIST, dynamic DASH).
        const inspectedKind = inspected[0]?.kind;
        if (inspectedKind === "hls" || inspectedKind === "dash" || inspectedKind === "direct") kind = inspectedKind;
        const inspectedLive = inspected.some((variant) => variant.isLive === true);
        if (kind === "dash" && inspectedLive) {
          // The engine has no live DASH recorder (dynamic MPDs are
          // refused at start), and a dash row never carries the live
          // flag — refuse honestly instead of queueing a VOD job
          // that fails at start.
          setNotice("This is a live DASH stream, which ThunderLoad can't record yet.");
          return false;
        }
        if (kind === "hls" && inspectedLive) resolvedLive = true;
        if (kind === "dash" && !resolvedRepId) {
          const best = inspected.find((variant) => variant.downloadable && variant.representationId);
          if (best?.representationId) {
            resolvedRepId = best.representationId;
            if (!resolvedAudioRepId && best.audioRepresentationId) {
              resolvedAudioRepId = best.audioRepresentationId;
            }
          } else {
            openInVideoGrabber(false);
            return true;
          }
        }
      } catch (error) {
        if (String(error).includes("is a webpage")) {
          setNotice(YOUTUBE_PAGE_MESSAGE);
          return false;
        }
        if (kind === "dash" && !resolvedRepId) {
          openInVideoGrabber(false);
          return true;
        }
      }
    }
    if (kind === "dash" && !resolvedRepId) {
      openInVideoGrabber(false);
      return true;
    }
    const suggested = nameFromUrl(clean);
    const item: Item = {
      id: crypto.randomUUID(), name: (saveAs || "").trim() || (kind === "hls" || kind === "dash" ? "video.mp4" : suggested),
      url: clean, kind, status: "Queued", percent: 0, downloaded: 0,
      representationId: resolvedRepId, audioRepresentationId: resolvedAudioRepId,
      // Only an HLS row can be live — the queue effect
      // routes it to the live recorder; yt-dlp live and DASH live
      // never take this path (yt-dlp handles its own, DASH live is
      // refused by the engine).
      live: resolvedLive === true && kind === "hls" ? true : undefined,
      detail: scheduledAt ? "Scheduled for " + new Date(scheduledAt).toLocaleString() + (recurrence ? " · Repeats " + recurrence.kind : "") : "Waiting in queue",
      createdAt: Date.now(),
      scheduledAt,
      recurrence: recurrence?.kind,
      recurrenceWeekday: recurrence?.weekday,
      recurrenceEndMs: recurrence?.endMs,
      recurrenceMaxRetries: recurrence?.maxRetries
    };
    // Append, not prepend. The table sorts newest-first for display
    // (`ordered`), but the dispatcher takes queued jobs in list order —
    // prepending made the newest job jump the queue and starved older
    // ones. The functional update stays: the render closure's `items`
    // goes stale when several adds land before a re-render, and a stale
    // closure would keep only the last item.
    setItems((current) => [...current, item]);
    // Record the queued job in the durable store immediately, so it
    // survives a restart even if it never gets a download slot before
    // the app closes. Awaited, not fire-and-forget: a failed save
    // must surface, or the job lives only in memory and vanishes on
    // restart with no user signal. A failed save also keeps the
    // notice: a registered wake must not overwrite it.
    const saveFailed = (await syncJobs([item])).includes(item.id);
    if (saveFailed) {
      setNotice("Added to queue, but the job could not be saved to the job history and will not survive a restart.");
    } else {
      setNotice(scheduledAt ? "Added to queue. Registering scheduled wake…" : "Added to queue.");
    }
    if (scheduledAt && scheduledFor) {
      void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: scheduledFor })
        .then((status) => { if (!saveFailed) setNotice(status); })
        .catch((error) => setNotice(saveFailed
          ? "Added to queue, but the job could not be saved to the job history and a scheduled wake task could not be registered."
          : "Queued locally, but a scheduled wake task could not be registered: " + String(error)));
    }
    // The Add-dialog inputs are cleared only when this add came from the
    // dialog's own submit (clearForm). Retry, grabber, subtitle and
    // LinkGrabber adds must not wipe what the user typed in the dialog.
    if (clearForm) { setUrl(""); setFilename(""); setScheduleAt(""); setScheduleRepeat("off"); setScheduleEnd(""); }
    return true;
  }
  async function pause(item: Item) {
    // The row flips to "Pausing" BEFORE the invoke — the old code set it
    // after the await, and a pause event landing in between (or a slow
    // backend) left the row wedged. Terminal rows never flip. If the
    // invoke fails, the row goes back to the status it had, instead of
    // stranding on "Pausing".
    const prevStatus = item.status;
    const prevDetail = item.detail;
    setItems((current) => current.map((entry) => entry.id === item.id
      && !["Completed", "Failed", "Interrupted", "Cancelled"].includes(entry.status)
      // A live recording has no checkpoint to save — the pause keeps the
      // partial recording.
      ? { ...entry, status: "Pausing", detail: item.live ? "Pausing · keeping partial recording…" : "Pausing · saving checkpoint…" }
      : entry));
    try {
      await invoke("pause_download", { jobId: item.id });
    } catch (error) {
      setItems((current) => current.map((entry) => entry.id === item.id && entry.status === "Pausing"
        ? { ...entry, status: prevStatus, detail: prevDetail }
        : entry));
      setNotice(String(error));
    }
  }
  // In-flight guard, a double Resume (double-click, keyboard
  // P plus a button tap) must not hand the same checkpoint over twice.
  async function resume(item: Item) {
    if (resumingIds.current.has(item.id)) return;
    resumingIds.current.add(item.id);
    try {
      await resumeInner(item);
    } finally {
      resumingIds.current.delete(item.id);
    }
  }
  async function resumeInner(item: Item) {
    // Pause is terminal for a live recording — there is no checkpoint to
    // resume from, and re-queuing the same target would re-record over
    // the kept partial. A live job never reaches this function through
    // the UI (Resume is not offered for live jobs); this guard is the
    // last line of defence if a caller bypasses those gates — it routes
    // to a fresh recording instead.
    if (item.live) {
      retry(item);
      return;
    }
    // Direct/HLS/DASH jobs resume the SAME item so the queue
    // effect passes its targetPath back and the backend reuses the
    // on-disk checkpoint instead of reserving a fresh target and
    // restarting from scratch.
    if (item.targetPath) {
      // Queue the resume in the durable store first, marker
      // included: a frontend-only Queued row is invisible to the
      // backend slot gate, so a browser start could take the slot
      // this resume is waiting for and run over the limit. The
      // row flips only once the queued resume is durable. A job
      // the store does not know yet syncs in as the queued row.
      const queuedItem: Item = { ...item, status: "Queued", queuedDueAt: Date.now(), error: undefined, detail: "Resume queued from saved checkpoint" };
      try {
        const known = await invoke<boolean>("queue_resume", { jobId: item.id });
        if (!known && (await syncJobs([queuedItem])).includes(item.id)) {
          setNotice("The resume could not be saved to the job history, so it was not queued.");
          return;
        }
      } catch (error) {
        setNotice(String(error));
        return;
      }
      // Only a row still waiting to resume flips: a row that
      // started, finished or was cancelled while the queue call
      // was out is newer, and flipping it back to Queued with a
      // due marker would start it a second time.
      setItems((current) => current.map((entry) => entry.id === item.id
        && ["Paused", "Failed", "Interrupted", "Queued"].includes(entry.status)
        ? { ...entry, status: "Queued", queuedDueAt: queuedItem.queuedDueAt, error: undefined, detail: "Resume queued from saved checkpoint" }
        : entry));
      return;
    }
    retry(item);
  }
  async function cancel(item: Item) {
    // Mark the row busy before any await: the dispatcher skips
    // busy rows, so a queued series cannot fire while its wake
    // is being cancelled. The schedule and recurrence clear
    // only together with the Cancelling or Cancelled flip
    // below, never on their own: clearing them while the row
    // still reads Queued leaves an unscheduled queued row the
    // dispatcher starts at once, the opposite of cancelling.
    const prevStatus = item.status;
    const prevDetail = item.detail;
    const prevQueuedDueAt = item.queuedDueAt;
    const prevScheduledAt = item.scheduledAt;
    const prevRecurrence = item.recurrence;
    const prevRecurrenceWeekday = item.recurrenceWeekday;
    const prevRecurrenceEndMs = item.recurrenceEndMs;
    const prevRecurrenceMaxRetries = item.recurrenceMaxRetries;
    const prevRecurrenceRetries = item.recurrenceRetries;
    const addedBusy = !busyIdsRef.current.includes(item.id);
    if (addedBusy) {
      busyIdsRef.current = [...busyIdsRef.current, item.id];
    }
    setBusyIds(busyIdsRef.current);
    try {
      if (item.scheduledAt || item.queuedDueAt !== undefined) {
        await invoke("cancel_app_wake", { jobId: item.id }).catch(() => {});
      }
      // Route by state, not by targetPath. A job that started, or
      // is starting, its target not yet landed in the frontend,
      // cancels through the backend, which owns the live task and
      // the checkpoint. Only a job that never started cancels
      // locally. The row flips to "Cancelling" BEFORE the invoke
      // below: setting it after the await overwrote the
      // "Cancelled" the backend event had already delivered,
      // wedging the row on "Cancelling". If the invoke fails, the
      // row goes back to the status and schedule it had, and a
      // future wake is registered again.
      if (!startingIds.current.has(item.id) && !item.targetPath && item.status === "Queued") {
        // Never started: the durable row must flip too, or the job
        // would come back as Queued on the next startup. Awaited, not
        // fire-and-forget: cancel_queued_job refuses once the start
        // has claimed and recorded, and the row must not flip
        // locally when it does. That refusal means the dispatcher
        // won the race and the job is starting, so fall through to
        // the live cancel below instead of giving up on the press.
        try {
          await invoke("cancel_queued_job", { jobId: item.id });
          setItems((current) => current.map((entry) => entry.id === item.id ? { ...entry, status: "Cancelled", scheduledAt: undefined, queuedDueAt: undefined, recurrence: undefined, recurrenceWeekday: undefined, recurrenceEndMs: undefined, recurrenceMaxRetries: undefined, recurrenceRetries: undefined, detail: "Cancelled" } : entry));
          // A re-queue answer landing during the cancel may have
          // registered a wake for the next run after the first
          // wake cancel above. The series is over, so it goes.
          void invoke("cancel_app_wake", { jobId: item.id }).catch(() => {});
          return;
        } catch (error) {
          if (!String(error).startsWith("This download has already started")) throw error;
        }
      }
      setItems((current) => current.map((entry) => entry.id === item.id
        && !["Completed", "Cancelled"].includes(entry.status)
        // Cancel is never offered for live jobs, so this is only
        // reachable if a caller bypasses the button gates: the
        // backend keeps a live target either way, so the detail
        // must not claim the partial was deleted. A resting
        // Failed series flips too, so its schedule clears with
        // the flip and a re-queue answer cannot queue it again.
        ? { ...entry, status: "Cancelling", scheduledAt: undefined, queuedDueAt: undefined, recurrence: undefined, recurrenceWeekday: undefined, recurrenceEndMs: undefined, recurrenceMaxRetries: undefined, recurrenceRetries: undefined, detail: item.live ? "Cancelling…" : "Cancelling and deleting partial file…" }
        : entry));
      await invoke("cancel_download", { jobId: item.id, targetPath: item.targetPath || "" });
      void invoke("cancel_app_wake", { jobId: item.id }).catch(() => {});
    } catch (error) {
      setItems((current) => current.map((entry) => entry.id === item.id && entry.status === "Cancelling"
        ? { ...entry, status: prevStatus, detail: prevDetail, queuedDueAt: prevQueuedDueAt, scheduledAt: prevScheduledAt, recurrence: prevRecurrence, recurrenceWeekday: prevRecurrenceWeekday, recurrenceEndMs: prevRecurrenceEndMs, recurrenceMaxRetries: prevRecurrenceMaxRetries, recurrenceRetries: prevRecurrenceRetries }
        : entry));
      // The wake was cancelled before the failed cancel, so a
      // future run needs it registered again or a closed app
      // sleeps through it. A past or due run needs none: the
      // dispatcher in this session fires it.
      if (prevScheduledAt && prevScheduledAt > Date.now()) {
        void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: toLocalDateTimeInput(prevScheduledAt) }).catch(() => {});
      }
      setNotice(String(error));
    }
    finally {
      // Only the call that marked the row busy clears it: a
      // remove already in flight keeps its guard.
      if (addedBusy) {
        busyIdsRef.current = busyIdsRef.current.filter((id) => id !== item.id);
        setBusyIds(busyIdsRef.current);
      }
    }
  }
  async function remove(id: string) {
    // Fully ref-based busy guard: the state value in this closure may
    // be stale (a second × / Delete press from another render), but
    // the ref is written synchronously here, so the second call sees
    // it and bails. The ref is cleared on every exit below.
    if (busyIdsRef.current.includes(id)) return;
    busyIdsRef.current = [...busyIdsRef.current, id];
    setBusyIds(busyIdsRef.current);
    const release = () => {
      busyIdsRef.current = busyIdsRef.current.filter((entry) => entry !== id);
      setBusyIds(busyIdsRef.current);
    };
    let item = itemsRef.current.find((entry) => entry.id === id) || items.find((entry) => entry.id === id);
    if (!item) {
      release();
      return;
    }
    // Removing a row with a saved checkpoint deletes the partial file
    // (via cancel_download below) — destructive and irreversible, so
    // Paused/Failed/Interrupted/Queued rows with a target ask first.
    // Completed rows have no checkpoint to lose, and a live recording's
    // file is never deleted, so neither asks.
    if (item.targetPath && !item.live && ["Paused", "Failed", "Interrupted", "Queued"].includes(item.status)) {
      let ok: boolean;
      try {
        ok = await confirm("Remove \"" + item.name + "\"?\n\nThis deletes the saved partial file — the download cannot be resumed afterwards.");
      } catch {
        ok = window.confirm("Remove \"" + item.name + "\"? This deletes the saved partial file and the download cannot be resumed.");
      }
      if (!ok) {
        release();
        return;
      }
    }
    // Re-read after the confirm: the row's status may have changed
    // while the dialog was open (a started download must not be
    // removed from under its own cancel).
    item = itemsRef.current.find((entry) => entry.id === id);
    if (!item || ["Downloading", "Pausing", "Cancelling"].includes(item.status)) {
      release();
      return;
    }
    if (item?.scheduledAt) {
      await invoke("cancel_app_wake", { jobId: item.id }).catch(() => {});
    }
    if (item?.targetPath && item.status !== "Completed" && !item.live) {
      // Never call cancel_download for a live recording: removing
      // the row is enough; the file is kept.
      await invoke("cancel_download", { jobId: item.id, targetPath: item.targetPath }).catch(() => {});
    }
    // Drop the durable row too, or a removed job would be re-seeded from
    // the database on the next startup. Awaited: if the store refuses
    // the delete, the row stays in the queue with the failure named, or
    // the UI would claim the job is gone while the backend still has it.
    {
      try {
        await invoke("remove_job", { jobId: id });
      } catch (error) {
        // The wake was cancelled before the failed delete, so a
        // row still waiting on a future run needs it back.
        const local = itemsRef.current.find((entry) => entry.id === id);
        if (local?.scheduledAt && local.scheduledAt > Date.now() && local.status !== "Cancelled") {
          void invoke<string>("schedule_app_wake", { jobId: id, localDateTime: toLocalDateTimeInput(local.scheduledAt) }).catch(() => {});
        }
        setItems((current) => current.map((entry) => entry.id === id
          ? { ...entry, error: "Could not remove from the job history, it will return on the next startup" }
          : entry));
        setNotice("Could not remove \"" + (item?.name || id) + "\" from the job history: " + String(error));
        release();
        return;
      }
    }
    // The job is gone: its rate sample must not linger and skew the
    // status-bar aggregate, and a reconcile snapshot from before
    // the remove must not add the row back.
    removedJobIds.current.add(id);
    speedSamples.current.delete(id);
    // A re-queue answer landing during the remove may have
    // registered a wake after the first wake cancel above.
    void invoke("cancel_app_wake", { jobId: id }).catch(() => {});
    // The filter keeps a Cancelling row, not just Downloading/Pausing —
    // removing the row while the backend is still cancelling would leave
    // the cancel event with no row to land on.
    setItems((current) => current.filter((entry) => entry.id !== id || entry.status === "Downloading" || entry.status === "Pausing" || entry.status === "Cancelling"));
    release();
  }
  function retry(item: Item) {
    // A live recording has no checkpoint — a retry is a FRESH recording
    // on a fresh target, never the old one. Re-queueing the same target
    // would re-record over the kept partial; the old partial stays on
    // disk.
    if (item.live) {
      add(item.url, item.name, item.kind, item.representationId, item.audioRepresentationId, true);
      return;
    }
    // A job with a checkpoint on disk resumes from it. Without a
    // checkpoint there is nothing to resume, so a fresh job is
    // queued instead.
    if (item.targetPath) { void resume(item); return; }
    add(item.url, item.name, item.kind, item.representationId, item.audioRepresentationId);
  }
  async function clearFinished() {
    const finished = items.filter((item) => item.status === "Completed" || item.status === "Cancelled");
    await Promise.all(finished.filter((item) => item.scheduledAt)
      .map((item) => invoke("cancel_app_wake", { jobId: item.id }).catch(() => {})));
    // Drop the durable rows too, or cleared jobs would be re-seeded from
    // the database on the next startup. A row whose delete fails stays
    // in the queue with the failure named, or the UI would claim it is
    // gone while the backend still has it.
    const removed = await Promise.all(finished
      .map((item) => invoke("remove_job", { jobId: item.id })
        .then(() => ({ id: item.id, ok: true as const }))
        .catch(() => ({ id: item.id, ok: false as const }))));
    const failedIds = new Set(removed.filter((entry) => !entry.ok).map((entry) => entry.id));
    if (failedIds.size) {
      setItems((current) => current.map((entry) => failedIds.has(entry.id)
        ? { ...entry, error: "Could not remove from the job history, it will return on the next startup" }
        : entry));
      setNotice(failedIds.size === 1
        ? "One finished job could not be removed from the job history and will return on the next startup."
        : failedIds.size + " finished jobs could not be removed from the job history and will return on the next startup.");
    }
    finished.forEach((item) => {
      if (!failedIds.has(item.id)) {
        removedJobIds.current.add(item.id);
        speedSamples.current.delete(item.id);
        // Same stray wake cleanup as remove: a re-queue answer
        // during the clear may have registered one again.
        void invoke("cancel_app_wake", { jobId: item.id }).catch(() => {});
      } else if (item.scheduledAt && item.scheduledAt > Date.now()) {
        // The delete failed and the row stays, so the wake
        // cancelled above goes back for its future run.
        const local = itemsRef.current.find((entry) => entry.id === item.id);
        if (local?.scheduledAt && local.status !== "Cancelled") {
          void invoke<string>("schedule_app_wake", { jobId: item.id, localDateTime: toLocalDateTimeInput(local.scheduledAt) }).catch(() => {});
        }
      }
    });
    // Drop by id, not by status: a resting series row a
    // re-queue answer flipped back to Queued during the clear
    // was still cleared by the user, and keeping it would fire
    // a series whose durable row is already deleted.
    const removedIds = new Set(finished.filter((item) => !failedIds.has(item.id)).map((item) => item.id));
    setItems((current) => current.filter((item) => !removedIds.has(item.id) || item.status === "Downloading" || item.status === "Pausing" || item.status === "Cancelling"));
  }
  // Inspect a YouTube/social page with yt-dlp and list its formats as
  // variants (kind "ytdlp", representationId = format id). A missing
  // tool is data, not an error — the notice names the tool and points
  // at Settings, where the direct download button lives.
  const inspectSeqRef = useRef(0);
  async function inspectYtDlp(pageUrl: string) {
    const seq = ++inspectSeqRef.current;
    setInspecting(true); setVariants([]); setVideoTitle(""); setInspectedUrl("");
    setVideoNotice("Getting formats…");
    try {
      const result = await invoke<{ title?: string; variants: Variant[]; toolsMissing?: string }>("inspect_ytdlp_url", { url: pageUrl });
      if (seq !== inspectSeqRef.current) return;
      if (result.toolsMissing) {
        setVideoNotice(result.toolsMissing + " is not installed yet — download it from Settings, then inspect again.");
        return;
      }
      setVariants(result.variants);
      setVideoTitle(result.title || "");
      setInspectedUrl(pageUrl);
      setVideoNotice(result.variants.length ? result.variants.length + " format option(s) found." : "No downloadable formats found.");
    } catch (error) { if (seq === inspectSeqRef.current) setVideoNotice(String(error)); }
    finally { if (seq === inspectSeqRef.current) setInspecting(false); }
  }
  async function loadLinkStatus() {
    try {
      const status = await invoke<LinkStatus>("get_link_status");
      setLinkStatus(status);
    } catch { /* Settings shows the checking state again on next visit. */ }
  }
  async function revokeLinkBrowser(id: string) {
    setRevokingLinkBrowser(id);
    try {
      await invoke<boolean>("revoke_link_browser", { id });
      await loadLinkStatus();
    } catch (error) {
      setNotice("Could not remove that browser: " + String(error));
    } finally {
      setRevokingLinkBrowser(null);
    }
  }
  async function decideLinkPairing(allow: boolean) {
    // One answer at a time: a double click must not carry over
    // and answer the next queued prompt as well.
    if (!linkPairing || decidingPairing) return;
    setDecidingPairing(true);
    const id = linkPairing.id;
    // Only this prompt leaves the queue; the next waiting prompt
    // is shown at once and answered on its own. The id is marked
    // dismissed first so a pull landing during the invoke cannot
    // offer it again.
    dismissedPairingIds.current.add(id);
    pairingSeenSeq.current.delete(id);
    setLinkPairings((current) => current.filter((prompt) => prompt.id !== id));
    try {
      await invoke("link_pairing_decision", { id, allow });
      if (allow) void loadLinkStatus();
    } catch { /* The request already ended on the backend side. */ }
    finally { setDecidingPairing(false); }
  }
  async function loadYtDlpTools() {
    try {
      const status = await invoke<{ ytdlp: { present: boolean; verified?: boolean; version?: string }; deno: { present: boolean; verified?: boolean; version?: string }; toolsDir: string }>("get_ytdlp_tools_status");
      setYtdlpTools(status);
    } catch { /* Settings shows the loading state again on next visit. */ }
  }
  async function downloadYtDlpTool(tool: "ytdlp" | "deno", displayName: string) {
    // The tap itself is the consent: nothing downloads until the user
    // presses this button, and progress names the tool being fetched.
    setYtdlpDownloading(tool);
    setYtdlpToolProgress({ tool: displayName, percent: 0 });
    try {
      // The backend says what happened: downloaded, or already
      // installed with nothing fetched. Never claim a download here.
      setYtdlpUpdateStatus(await invoke<string>("ensure_ytdlp_tool", { tool }));
      setYtdlpToolProgress(null);
      await loadYtDlpTools();
    } catch (error) {
      setYtdlpToolProgress(null);
      setYtdlpUpdateStatus("Could not download " + displayName + ": " + String(error));
    } finally {
      setYtdlpDownloading(null);
    }
  }
  async function updateTool(tool: "ytdlp" | "deno", displayName: string) {
    // This button APPLIES an update, it does not just check: it
    // downloads and installs the latest release, so ask first.
    const question = "Update " + displayName + "?\n\nThis downloads and installs the latest " + displayName + " release. It does not just check for one. The new version replaces the installed binary after it verifies.";
    let ok: boolean;
    try {
      ok = await confirm(question);
    } catch {
      ok = window.confirm(question);
    }
    if (!ok) return;
    setYtdlpUpdating(tool);
    // No progress line until bytes actually move: an up-to-date
    // tool downloads nothing, and the UI must not suggest it did.
    setYtdlpUpdateStatus("Checking for " + displayName + " updates…");
    try {
      // Updated, already up to date, or why not: the backend
      // message is the honest result, shown as-is.
      setYtdlpUpdateStatus(await invoke<string>(tool === "ytdlp" ? "check_ytdlp_update" : "update_deno"));
      await loadYtDlpTools();
    } catch (error) { setYtdlpUpdateStatus(String(error)); }
    finally {
      setYtdlpToolProgress(null);
      setYtdlpUpdating(null);
    }
  }
  async function inspect(overrideUrl?: string) {
    const clean = (overrideUrl ?? videoUrl).trim();
    if (!/^https?:\/\//i.test(clean)) { setVideoNotice("Paste a valid HTTP or HTTPS media URL."); return; }
    if (isYtDlpPageUrl(clean)) { await inspectYtDlp(clean); return; }
    const seq = ++inspectSeqRef.current;
    setInspecting(true); setVariants([]); setInspectedUrl(""); setVideoNotice("Inspecting media URL…");
    try {
      const result = await invoke<Variant[]>("inspect_video_url", { url: clean, referer: clean });
      if (seq !== inspectSeqRef.current) return;
      setVariants(result);
      setInspectedUrl(clean);
      setVideoNotice(result.length ? result.length + " stream option(s) found." : "No downloadable streams found.");
    } catch (error) { if (seq === inspectSeqRef.current) setVideoNotice(String(error)); }
    finally { if (seq === inspectSeqRef.current) setInspecting(false); }
  }
  function hostOf(value: string) {
    try { return new URL(value).hostname; } catch { return value; }
  }
  async function grabPage() {
    const clean = grabUrl.trim();
    if (!/^https?:\/\//i.test(clean)) { setGrabNotice("Paste a valid HTTP or HTTPS page URL."); return; }
    setGrabbing(true);
    setGrabNotice("");
    try {
      // Crawl off: the original single-page grab, unchanged. Crawl on:
      // the same start page, then same-site links up to the chosen
      // depth and page count, at most 100 items overall.
      const result = grabCrawl
        ? await invoke<GrabResult>("crawl_site_media", { pageUrl: clean, options: { maxDepth: grabCrawlDepth, maxPages: grabCrawlPages, maxItems: 100, sameOrigin: true, excludePatterns: [], extensions: null } })
        : await invoke<GrabResult>("grab_page_media", { pageUrl: clean });
      setGrabbed(result.items);
      setGrabTruncated(result.truncated);
      setGrabPagesVisited(result.pagesVisited ?? 1);
      setGrabChecked(Object.fromEntries(result.items.map((item) => [item.url, true])));
      setGrabNotice(result.items.length
        ? ""
        : "No media links were found in this page's HTML. Pages that need a login or load media with JavaScript need the browser extension instead.");
    } catch (error) {
      setGrabbed([]);
      setGrabTruncated(false);
      setGrabPagesVisited(0);
      setGrabChecked({});
      setGrabNotice(String(error));
    } finally {
      setGrabbing(false);
    }
  }
  // A subtitle track from the inspected variants. An HLS subtitle
  // playlist (.m3u8) is assembled into one .vtt file by the backend; a
  // direct subtitle file (vtt/ttml/srt) is just a direct download and
  // queues like any other file.
  async function downloadSubtitle(subtitle: SubtitleVariant) {
    // In-flight guard, a double-click must not save the same
    // track twice.
    if (downloadingSubtitles.current.has(subtitle.url)) return;
    downloadingSubtitles.current.add(subtitle.url);
    try {
    if (subtitle.format === "m3u8") {
      try {
        const path = await invoke<string>("download_subtitles", { playlistUrl: subtitle.url, filename: (subtitle.name || subtitle.language || "subtitles") + ".vtt" });
        setVideoNotice("Saved · " + path);
      } catch (error) { setVideoNotice(String(error)); }
    } else {
      // A direct subtitle file queues as a direct download with an
      // explicit kind and a filename from the track name/language, so the
      // saved file is named after the track instead of the URL.
      const base = subtitle.name || subtitle.language || "subtitles";
      const ext = subtitle.url.match(/\.(vtt|srt|ttml|ass|ssa)(\?|#|$)/i)?.[1]?.toLowerCase() || "vtt";
      const filename = base.toLowerCase().endsWith("." + ext) ? base : base + "." + ext;
      await add(subtitle.url, filename, "direct");
    }
    } finally {
      downloadingSubtitles.current.delete(subtitle.url);
    }
  }
  // One Video Grabber variant's Download button. The
  // add() result is awaited and surfaced in the modal: success shows
  // confirmation, failure shows the error — never a success for an
  // add() that returned false. The filename comes from the variant
  // itself: a direct file keeps its real name from the URL (a .zip
  // or .pdf is saved under its own name, not video.mp4); HLS/DASH
  // pass a bare stem — the backend probes the real container
  // extension and appends it on disk — audio-only variants use the
  // "audio" stem; yt-dlp keeps title + ".mp4" because the backend
  // strips the extension and substitutes the real one
  // ({stem}.%(ext)s), and a bare title would truncate dotted titles
  // via Path::with_extension("").
  async function downloadVariant(variant: Variant, key: string) {
    if (grabberVariantBusy !== null) return;
    setGrabberVariantBusy(key);
    setVideoNotice("");
    try {
      const kind: Kind = variant.kind === "hls" ? "hls" : variant.kind === "dash" ? "dash" : variant.kind === "ytdlp" ? "ytdlp" : "direct";
      const filename = kind === "direct"
        ? nameFromUrl(variant.url)
        : kind === "ytdlp"
          ? (videoTitle ? videoTitle + ".mp4" : variant.audioOnly ? "audio.mp4" : "video.mp4")
          : variant.audioOnly ? "audio" : "video";
      const queued = await add(
        kind === "dash" || kind === "hls" || kind === "ytdlp" ? (inspectedUrl || videoUrl) : variant.url,
        filename, kind,
        kind === "hls" ? variant.url : kind === "ytdlp" && variant.formatSelector ? variant.formatSelector : variant.representationId,
        // A yt-dlp row's formatSelector already carries the full
        // fallback chain (video+audio / same height / best), the
        // audio id must not ride along, or the dispatcher would
        // append "+audio" to the chain and break it. The chain rides
        // in representationId so resume re-runs the identical
        // command; plain representationId+audio picks are unchanged.
        kind === "ytdlp" && variant.formatSelector ? undefined : variant.audioRepresentationId, variant.isLive
      );
      setVideoNotice(queued ? "Added to queue." : "That link could not be queued.");
    } catch (error) {
      setVideoNotice(String(error));
    } finally {
      setGrabberVariantBusy(null);
    }
  }
  async function downloadGrabbed() {
    if (downloadingGrabbed) return;
    const chosen = grabbed.filter((item) => grabChecked[item.url]);
    if (!chosen.length) return;
    // The grabber's repeat applies to every item it queues.
    const grabRecurrence = grabScheduleRepeat === "off" || !grabScheduleAt ? undefined : { kind: grabScheduleRepeat, endMs: grabScheduleEnd ? new Date(grabScheduleEnd).getTime() : undefined };
    setDownloadingGrabbed(true);
    setGrabNotice("Queueing " + chosen.length + " item(s)…");
    let queued = 0;
    let failed = 0;
    try {
    // Sequential on purpose: each item goes through the same path a
    // one-off add would take — DASH inspects first and takes the best
    // quality, HLS and direct files queue directly — so every item
    // lands in the job store as its own job with its own checkpoint.
    for (const item of chosen) {
      try {
        if (item.kind === "dash") {
          // Referer is the page the manifest was grabbed from — the host
          // that linked to it, not the manifest itself.
          const result = await invoke<Variant[]>("inspect_video_url", { url: item.url, referer: grabUrl.trim() });
          const variants = result.filter((variant) => variant.downloadable && variant.url);
          variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
          const best = variants[0];
          if (!best) { failed += 1; continue; }
          // Await the add and count what actually queued — the old
          // fire-and-forget call counted every item while only the last
          // survived the stale closure.
          if (await add(item.url, item.name, "dash", best.representationId, best.audioRepresentationId, undefined, grabScheduleAt || undefined, undefined, grabRecurrence)) queued += 1; else failed += 1;
        } else if (item.kind === "hls") {
          // Inspect first, like DASH: a live playlist must queue
          // through the live recorder, not the VOD path (which
          // rejects it). If the inspect fails, queue it exactly as
          // before — the start call surfaces the real error then.
          let ok: boolean;
          try {
            const result = await invoke<Variant[]>("inspect_video_url", { url: item.url, referer: grabUrl.trim() });
            const variants = result.filter((variant) => variant.downloadable && variant.url);
            variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
            const best = variants[0];
            // VOD passes the chosen variant's media URL + audio rendition
            // like the live branch does — without them the download falls
            // back to the first variant.
            if (best?.isLive) ok = await add(item.url, item.name, "hls", best.url, best.audioRepresentationId, true, grabScheduleAt || undefined, undefined, grabRecurrence);
            else if (best) ok = await add(item.url, item.name, "hls", best.url, best.audioRepresentationId, undefined, grabScheduleAt || undefined, undefined, grabRecurrence);
            else ok = await add(item.url, item.name, "hls", undefined, undefined, undefined, grabScheduleAt || undefined, undefined, grabRecurrence);
          } catch { ok = await add(item.url, item.name, "hls", undefined, undefined, undefined, grabScheduleAt || undefined, undefined, grabRecurrence); }
          if (ok) queued += 1; else failed += 1;
        } else {
          if (await add(item.url, item.name, "direct", undefined, undefined, undefined, grabScheduleAt || undefined, undefined, grabRecurrence)) queued += 1; else failed += 1;
        }
      } catch { failed += 1; }
    }
    } finally {
      setDownloadingGrabbed(false);
    }
    setGrabNotice(failed
      ? "Queued " + queued + " of " + chosen.length + " grabbed items (" + failed + " could not be started)."
      : "Queued " + queued + " grabbed item" + (queued === 1 ? "" : "s") + ".");
  }
  async function saveFfmpegPath() {
    setFfmpegSaving(true);
    setFfmpegStatus("Verifying FFmpeg…");
    try {
      const status = await invoke<string>("set_ffmpeg_path", { path: ffmpegPath });
      setFfmpegStatus(status);
    } catch (error) {
      setFfmpegStatus(String(error));
    } finally { setFfmpegSaving(false); }
  }
  async function downloadExtensionFile(kind: "chromium" | "firefox") {
    const isFirefox = kind === "firefox";
    const fileName = isFirefox ? "ThunderLoad-Firefox.xpi" : "ThunderLoad-Chromium.zip";
    setExtensionFileSaving(true);
    setExtensionFileStatus("Choose where to save " + fileName + "…");
    try {
      const destination = await save({
        defaultPath: fileName,
        filters: [{ name: isFirefox ? "Firefox add-on" : "Chromium extension package", extensions: [isFirefox ? "xpi" : "zip"] }]
      });
      if (!destination) { setExtensionFileStatus(""); return; }
      const saved = await invoke<string>("save_extension_file", { browser: kind, destination });
      setExtensionFileStatus("Saved " + fileName + " to " + saved + ".");
    } catch (error) {
      setExtensionFileStatus(String(error));
    } finally {
      setExtensionFileSaving(false);
    }
  }
  async function openFolder() {
    try { await invoke("open_download_folder"); }
    catch (error) { setNotice("Could not open download folder: " + String(error)); }
  }
  // Sidebar navigation also closes the inspector (and any open context
  // menu): details belong to the page they were opened from.
  function goTo(next: Page) {
    setPage(next);
    setSelectedId(null);
    setContextMenu(null);
  }
  // The per-row controls, unchanged from the old card layout: they
  // appear on row hover (EagleGet pattern) and always in the inspector,
  // so touch and keyboard users never lose them.
  function actionButtons(item: Item) {
    return <>
      {item.status === "Downloading" && <button className="quiet-button transfer-control" onClick={(event) => { event.stopPropagation(); void pause(item); }}>Pause</button>}
      {item.status === "Paused" && !item.live && <button className="quiet-button transfer-control" onClick={(event) => { event.stopPropagation(); void resume(item); }}>Resume</button>}
      {(item.status === "Failed" || item.status === "Interrupted") && <button className="quiet-button transfer-control" onClick={(event) => { event.stopPropagation(); void retry(item); }}>{item.targetPath && !item.live ? "Resume" : "Retry"}</button>}
      {canCancel(item) && <button className="quiet-button transfer-control" onClick={(event) => { event.stopPropagation(); void cancel(item); }}>Cancel</button>}
      {canRemove(item) && <button className="remove-button" title="Remove" aria-label="Remove" disabled={busyIds.includes(item.id)} onClick={(event) => { event.stopPropagation(); void remove(item.id); }}>×</button>}
    </>;
  }
  // Direction A table: six data columns by default (Name · Progress ·
  // Size · Speed · Time left · Status), plus an optional Transfer kind
  // column behind the Columns toggle. A real <table>, not custom rows —
  // numbers are tabular and right aligned, and a click selects the
  // row for the inspector. Headers do not sort (no sort state exists).
  function downloadTable(list: Item[], emptyTitle: string, emptyHint: string, showKindColumn = false) {
    // One coloured primary per view: the empty state offers a ghost
    // button, the page heading keeps the "+ Add" primary.
    if (!list.length) return <div className="empty-state"><span className="empty-icon">↓</span><strong>{emptyTitle}</strong>{emptyHint ? <p>{emptyHint}</p> : null}<button className="secondary-button" onClick={() => setAddOpen(true)}>＋ Add download</button></div>;
    return <div className="table-scroll"><table className="dl-table">
      <thead><tr><th className="col-name">Name</th><th className="col-progress">Progress</th><th className="col-num">Size</th><th className="col-num">Speed</th><th className="col-num">Time left</th>{showKindColumn && <th className="col-kind">Transfer kind</th>}<th className="col-status">Status</th></tr></thead>
      <tbody>{list.map((item) => {
        const speed = speedCell(item);
        const eta = etaCell(item);
        return <tr key={item.id} className={"dl-row" + (selectedId === item.id ? " selected" : "")} onClick={() => { setSelectedId(item.id); setInspectorTab("overview"); }} tabIndex={0} onContextMenu={(event) => { event.preventDefault(); setSelectedId(item.id); setInspectorTab("overview"); setContextMenu({ x: Math.min(event.clientX, window.innerWidth - 190), y: Math.min(event.clientY, window.innerHeight - 230), id: item.id }); }} onKeyDown={(event) => { if (event.target !== event.currentTarget) return; if (event.key === "Enter" || event.key === " ") { event.preventDefault(); setSelectedId(item.id); setInspectorTab("overview"); } }}>
          <td className="col-name"><span className="dl-name" title={item.name}>{item.name}</span><span className="dl-sub" title={item.url}>{hostOf(item.url) || item.kind}</span>{item.error && <span className="error-text">{item.error}</span>}{isUnsaved(item) && <span className="error-text">Not saved to job history, will not survive a restart</span>}</td>
          <td className="col-progress"><div className="progress"><span style={{ width: item.percent + "%" }} /></div><span className="dl-percent">{item.percent}%</span></td>
          <td className="col-num">{item.total ? bytes(item.downloaded) + " / " + bytes(item.total) : item.downloaded ? bytes(item.downloaded) : "–"}</td>
          <td className={"col-num" + (speed === "–" ? " muted" : "")}>{speed}</td>
          <td className={"col-num" + (eta === "–" ? " muted" : "")}>{eta}</td>
          {showKindColumn && <td className="col-kind">{item.kind === "hls" ? "HLS" : item.kind === "dash" ? "DASH" : item.kind === "ytdlp" ? "yt-dlp" : "Direct"}</td>}
          <td className="col-status"><Status value={item.status} /><span className="row-actions">{actionButtons(item)}</span></td>
        </tr>;
      })}</tbody>
    </table></div>;
  }
  // Row right-click menu: the same actions as the hover row controls,
  // under the same conditions — Pause/Resume, Retry, Cancel, Remove.
  function contextMenuPanel() {
    if (!contextMenu) return null;
    const item = items.find((entry) => entry.id === contextMenu.id);
    if (!item) return null;
    return <div className="context-overlay" onClick={() => setContextMenu(null)} onContextMenu={(event) => { event.preventDefault(); setContextMenu(null); }}>
      <div className="context-menu" style={{ left: contextMenu.x, top: contextMenu.y }} role="menu" onClick={(event) => event.stopPropagation()}>
        {item.status === "Downloading" && <button role="menuitem" onClick={() => { setContextMenu(null); void pause(item); }}>Pause</button>}
        {item.status === "Paused" && !item.live && <button role="menuitem" onClick={() => { setContextMenu(null); void resume(item); }}>Resume</button>}
        {(item.status === "Failed" || item.status === "Interrupted") && <button role="menuitem" onClick={() => { setContextMenu(null); void retry(item); }}>{item.targetPath && !item.live ? "Resume" : "Retry"}</button>}
        {canCancel(item) && <button role="menuitem" onClick={() => { setContextMenu(null); void cancel(item); }}>Cancel</button>}
        {canRemove(item) && <><hr /><button role="menuitem" disabled={busyIds.includes(item.id)} onClick={() => { setContextMenu(null); void remove(item.id); }}>Remove</button></>}
      </div>
    </div>;
  }
  // Right inspector (Motrix pattern): Overview · Files · Segments ·
  // Activity. Every tab shows only what the app actually knows — no
  // invented history, no invented segment data.
  function inspectorPanel() {
    const item = items.find((entry) => entry.id === selectedId);
    if (!item) return null;
    const tabs: Array<[InspectorTab, string]> = [["overview", "Overview"], ["files", "Files"], ["segments", "Segments"], ["activity", "Activity"]];
    return <aside className="inspector" aria-label="Download details">
      <div className="inspector-head">
        <div><strong title={item.name}>{item.name}</strong><Status value={item.status} /></div>
        <button className="remove-button" title="Close details" aria-label="Close details" onClick={() => setSelectedId(null)}>×</button>
      </div>
      <div className="inspector-tabs">{tabs.map(([id, label]) => <button key={id} className={"inspector-tab" + (inspectorTab === id ? " selected" : "")} onClick={() => setInspectorTab(id)}>{label}</button>)}</div>
      {inspectorTab === "overview" && <div className="inspector-body">
        <dl className="kv">
          <div><dt>Status</dt><dd>{item.status} · {item.percent}%</dd></div>
          <div><dt>URL</dt><dd className="kv-wrap" title={item.url}>{item.url || "—"}</dd></div>
          <div><dt>Size</dt><dd>{item.total ? bytes(item.total) : "Unknown"}</dd></div>
          <div><dt>Downloaded</dt><dd>{bytes(item.downloaded)}</dd></div>
          <div><dt>Speed</dt><dd>{speedCell(item) || "—"}</dd></div>
          <div><dt>Time left</dt><dd>{etaCell(item) || "—"}</dd></div>
          <div><dt>Saved to</dt><dd className="kv-wrap" title={item.targetPath || ""}>{item.targetPath || "Not started yet"}</dd></div>
          <div><dt>Created</dt><dd>{new Date(item.createdAt).toLocaleString()}</dd></div>
          {item.scheduledAt && <div><dt>Scheduled for</dt><dd>{new Date(item.scheduledAt).toLocaleString()}</dd></div>}
          <div><dt>Resume capability</dt><dd>{item.live ? "No — live recording, Pause is terminal" : item.targetPath && ["Paused", "Failed", "Interrupted", "Queued"].includes(item.status) ? "Yes — checkpoint saved" : item.targetPath ? "Partial data on disk — a checkpoint is saved when the transfer pauses" : "No"}</dd></div>
          {item.error && <div><dt>Error</dt><dd className="error-text">{item.error}</dd></div>}
          {isUnsaved(item) && <div><dt>Job history</dt><dd className="error-text">Not saved, this job will not survive a restart</dd></div>}
        </dl>
        <p className="inspector-detail">{item.detail}</p>
        <div className="inspector-actions">{actionButtons(item)}</div>
      </div>}
      {inspectorTab === "files" && <div className="inspector-body">
        <div className="file-row"><span className="file-type">{item.kind === "hls" ? "▶" : item.kind === "dash" ? "◫" : item.kind === "ytdlp" ? "▷" : "↓"}</span><div><strong title={item.name}>{item.name}</strong><small>{item.total ? bytes(item.total) : bytes(item.downloaded) + " downloaded so far"}</small></div></div>
        <dl className="kv">
          <div><dt>Location</dt><dd className="kv-wrap" title={item.targetPath || ""}>{item.targetPath || "Not started yet"}</dd></div>
          <div><dt>Transfer kind</dt><dd>{item.kind === "hls" ? "HLS playlist" : item.kind === "dash" ? "DASH manifest" : item.kind === "ytdlp" ? "yt-dlp" : "Direct file"}</dd></div>
        </dl>
        <p className="footnote">Partial data is kept next to the target while a transfer is incomplete. Pause saves a checkpoint; Resume continues from it.</p>
      </div>}
      {inspectorTab === "segments" && <div className="inspector-body">
        <dl className="kv">
          <div><dt>Connections</dt><dd>{item.connections !== undefined ? item.connections + " per file" : connections + " per file (current setting — no start count recorded for this job)"}</dd></div>
          <div><dt>Segments</dt><dd>{item.segmentsDone !== undefined && item.segmentsTotal !== undefined ? item.segmentsDone + " of " + item.segmentsTotal + " done" : "This transfer does not report per-segment progress."}</dd></div>
          <div><dt>Downloaded</dt><dd>{bytes(item.downloaded)}{item.total ? " of " + bytes(item.total) : ""}</dd></div>
        </dl>
        <p className="footnote">Connections are the ones this job last started with — a resumed direct download keeps the count it started with when one was recorded, while an HLS/DASH resume uses the current setting. A job with no recorded count resumes at the current setting. New jobs use Settings → Connections per file. Segment counts show while a segmented transfer runs; a transfer that does not report segments says so above.</p>
      </div>}
      {inspectorTab === "activity" && <div className="inspector-body">
        <ul className="activity-list">
          <li><strong>Created</strong><span>{new Date(item.createdAt).toLocaleString()}</span></li>
          {item.scheduledAt && <li><strong>Scheduled for</strong><span>{new Date(item.scheduledAt).toLocaleString()}</span></li>}
          {item.recurrence && <li><strong>Repeats</strong><span>{repeatLabel(item)}{item.recurrenceEndMs ? " · ends " + new Date(item.recurrenceEndMs).toLocaleString() : " · no end date"}</span></li>}
          <li><strong>Current status</strong><span>{item.status} — {item.detail}</span></li>
          {item.error && <li><strong>Error</strong><span className="error-text">{item.error}</span></li>}
        </ul>
        <p className="footnote">Only events this app has actually seen are listed here.</p>
      </div>}
    </aside>;
  }
  // Add dialog: the old Downloads-page form, moved behind the one
  // primary "+ Add" button (Motrix "+" pattern). Behaviour unchanged.
  // ThunderLink pairing prompt. One Allow click pairs the browser
  // for good; Deny (or ignoring it until it times out) leaves the
  // extension unpaired and it must ask again. Prompts queue in
  // arrival order, each answered on its own.
  function linkPairingDialog() {
    if (!linkPairing) return null;
    return <div className="dialog-overlay" role="dialog" aria-label="Allow browser connection">
      <div className="dialog" onClick={(event) => event.stopPropagation()}>
        <div className="dialog-head"><div><h2>Allow this browser?</h2><p>A program calling itself {linkPairing.browser} wants to connect to this app{linkPairing.extensionVersion ? " (extension " + linkPairing.extensionVersion + ")" : ""}. The name is self-reported, so check the extension ID below against the browser you just used.</p></div></div>
        <div className="notice">{linkPairing.originId ? "Extension ID: " + linkPairing.originId + ". " : "No extension ID was sent, so this identity is unverified. "}Allowing lets it send downloads to ThunderLoad and see their progress. You can remove it any time in Settings, under Browser link. Only allow browsers you installed the extension in yourself.{linkPairings.length > 1 ? " " + linkPairings.length + " browsers are waiting; each one is answered separately." : ""}</div>
        <div className="dialog-foot">
          <button className="quiet-button" disabled={decidingPairing} onClick={() => void decideLinkPairing(false)}>Deny</button>
          <button className="primary-button" disabled={decidingPairing} onClick={() => void decideLinkPairing(true)}>Allow</button>
        </div>
      </div>
    </div>;
  }
  function addDialog() {
    if (!addOpen) return null;
    const closeAdd = () => { setAddOpen(false); setScheduleAt(""); setScheduleRepeat("off"); setScheduleEnd(""); };
    return <div className="dialog-overlay" role="dialog" aria-label="Add a download" onClick={closeAdd}>
      <div className="dialog" onClick={(event) => event.stopPropagation()}>
        <div className="dialog-head"><div><h2>Add a download</h2><p>Direct file links and supported HLS playlists.</p></div><button className="remove-button" title="Close" aria-label="Close" onClick={closeAdd}>×</button></div>
        <form onSubmit={(event) => { event.preventDefault(); if (addingUrl) return; setAddingUrl(true); const recurrence = scheduleRepeat === "off" || !scheduleAt ? undefined : { kind: scheduleRepeat, endMs: scheduleEnd ? new Date(scheduleEnd).getTime() : undefined }; void add(url, filename, undefined, undefined, undefined, undefined, scheduleAt || undefined, true, recurrence).finally(() => setAddingUrl(false)); }}>
          <label htmlFor="download-url">Download URL</label>
          <input id="download-url" className="field" value={url} onChange={(event) => setUrl(event.target.value)} placeholder="https://example.com/archive.zip" autoFocus />
          <div className="add-actions"><div className="filename-field"><label htmlFor="download-name">Save as <small>OPTIONAL</small></label><input id="download-name" className="field" value={filename} onChange={(event) => setFilename(event.target.value)} placeholder="Use original filename" /></div><button type="submit" className="primary-button" disabled={addingUrl}>{addingUrl ? "Adding…" : "Add to queue ↗"}</button></div>
          <div className="schedule-row"><label htmlFor="schedule-at">Start later <small>OPTIONAL</small></label><input id="schedule-at" type="datetime-local" className="field schedule-field" min={scheduleMin} value={scheduleAt} onChange={(event) => setScheduleAt(event.target.value)} /></div>
          {scheduleAt && <div className="schedule-row"><label htmlFor="schedule-repeat">Repeat <small>OPTIONAL</small></label><select id="schedule-repeat" className="field schedule-field" value={scheduleRepeat} onChange={(event) => setScheduleRepeat(event.target.value as "off" | "daily" | "weekly")}><option value="off">Just once</option><option value="daily">Every day</option><option value="weekly">Every week, same weekday</option></select></div>}
          {scheduleAt && scheduleRepeat !== "off" && <div className="schedule-row"><label htmlFor="schedule-end">Stop repeating <small>OPTIONAL</small></label><input id="schedule-end" type="datetime-local" className="field schedule-field" min={scheduleMin} value={scheduleEnd} onChange={(event) => setScheduleEnd(event.target.value)} /></div>}
        </form>
        <div className="notice">{notice}</div>
        {url.trim() && <button className="text-link" onClick={() => { const clean = url.trim(); setVariants([]); setVideoNotice(""); setInspectedUrl(""); setVideoUrl(clean); closeAdd(); setGrabberOpen(true); void inspect(clean); }}>Inspect media qualities instead →</button>}
        <div className="dialog-foot"><span className="connection-tag">{connections} CONNECTIONS</span><button className="quiet-button" onClick={closeAdd}>Done</button></div>
      </div>
    </div>;
  }
  // LinkGrabber dialog (same dialog shape as the grabber). It lists
  // links the clipboard watcher caught — one Download button per link,
  // nothing else inside. A YouTube/social page URL goes through the same
  // inspect flow a paste would take, so the user still picks a format.
  function linkGrabberDialog() {
    if (!linkGrabberOpen) return null;
    return <div className="dialog-overlay" role="dialog" aria-label="Link grabber" onClick={() => setLinkGrabberOpen(false)}>
      <div className="dialog" onClick={(event) => event.stopPropagation()}>
        <div className="dialog-head"><div><h2>Link grabber</h2></div><button className="remove-button" title="Close" aria-label="Close" onClick={() => setLinkGrabberOpen(false)}>×</button></div>
        {grabbedLinks.length === 0
          ? <div className="notice">No links waiting.</div>
          : <div className="variants">
            {grabbedLinks.map((url) => <div className="variant" key={url}>
              <div><strong title={url}>{url.length > 64 ? url.slice(0, 64) + "…" : url}</strong></div>
              <button className="secondary-button" disabled={linkGrabberBusy === url} onClick={async () => {
                // Double-click guard, one add per link at a time,
                // and a failed add says so here in the dialog.
                if (linkGrabberBusy !== null) return;
                setLinkGrabberBusy(url);
                setLinkGrabberNotice("");
                try {
                  const queued = await add(url);
                  if (queued) {
                    setGrabbedLinks((current) => current.filter((entry) => entry !== url));
                  } else {
                    setLinkGrabberNotice("That link could not be queued.");
                  }
                } catch (error) {
                  setLinkGrabberNotice(String(error));
                } finally {
                  setLinkGrabberBusy(null);
                }
              }}>{linkGrabberBusy === url ? "Queueing…" : "Download"}</button>
            </div>)}
          </div>}
        {linkGrabberNotice && <div className="notice">{linkGrabberNotice}</div>}
        <div className="dialog-foot"><span className="connection-tag">{grabbedLinks.length} LINK{grabbedLinks.length === 1 ? "" : "S"}</span><button className="quiet-button" onClick={() => setLinkGrabberOpen(false)}>Done</button></div>
      </div>
    </div>;
  }
  // Video grabber dialog (Direction A: the grabber is not a main-window
  // page — it is a dialog reachable from the Queues page and from the
  // Add form's "Inspect media qualities" link). Content is the old
  // Video page, unchanged.
  function grabberDialog() {
    if (!grabberOpen) return null;
    const closeGrabber = () => { setGrabberOpen(false); setGrabScheduleAt(""); };
    // Subtitles come from ALL inspected variants, deduplicated by
    // URL — the old code only showed variants[0]'s tracks.
    const allSubtitles = Array.from(new Map(variants.flatMap((variant) => variant.subtitles ?? []).map((subtitle) => [subtitle.url, subtitle])).values());
    return <div className="dialog-overlay" role="dialog" aria-label="Video grabber" onClick={closeGrabber}>
      <div className="dialog dialog-wide" onClick={(event) => event.stopPropagation()}>
        <div className="dialog-head"><div><h2>Video grabber</h2></div><button className="remove-button" title="Close" aria-label="Close" onClick={closeGrabber}>×</button></div>
        <div className="video-panel">
          <div className="panel-heading"><div><h2>Inspect a media URL</h2><p>Quality choices appear only when the source exposes them.</p></div></div>
          <form onSubmit={(event) => { event.preventDefault(); void inspect(); }}>
            <label htmlFor="video-url">Page or media URL</label>
            <input id="video-url" className="field" value={videoUrl} onChange={(event) => setVideoUrl(event.target.value)} placeholder="https://cdn.example.com/master.m3u8" />
            <div className="video-submit"><button className="primary-button" type="submit" disabled={inspecting}>{inspecting ? "Inspecting…" : "Inspect URL"}</button></div>
          </form>
          {videoNotice && <div className="notice">{videoNotice}</div>}
          {variants.length > 0 && <div className="variants"><div className="variants-heading"><h3>Available streams</h3><span>{variants.length} OPTIONS</span></div>
            {variants.map((variant, index) => <div className="variant" key={variant.url + index}>
              <div><strong>{variant.isLive ? "Live · " : ""}{variant.quality}</strong><small>{variant.kind.toUpperCase()}{variant.width && variant.height ? " · " + variant.width + " × " + variant.height : ""}{variant.sizeBytes ? " · " + (variant.sizeEstimated ? "~" : "") + bytes(variant.sizeBytes) : variant.bandwidth ? " · " + Math.round(variant.bandwidth / 1000) + " kbps" : ""}{variant.fps ? " · " + Math.round(variant.fps) + " fps" : ""}</small>{variant.note && <p>{variant.note}</p>}</div>
              <button className="secondary-button" disabled={!variant.downloadable || grabberVariantBusy === variant.url + index} onClick={() => void downloadVariant(variant, variant.url + index)}>{grabberVariantBusy === variant.url + index ? "Queueing…" : variant.downloadable ? "Download" : "Unavailable"}</button>
            </div>)}
            {allSubtitles.length > 0 && <div className="variants"><div className="variants-heading"><h3>Subtitles</h3><span>{allSubtitles.length} TRACKS</span></div>
              {allSubtitles.map((subtitle) => <div className="variant" key={subtitle.url}>
                <div><strong>{subtitle.name || subtitle.language}</strong><small>{subtitle.language} · {subtitle.format.toUpperCase()}</small></div>
                <button className="secondary-button" onClick={() => void downloadSubtitle(subtitle)}>Download</button>
              </div>)}
            </div>}
          </div>}
          <div className="rule" />
          <div className="variants-heading"><h3>Grab a page</h3><span>{grabCrawl ? "CRAWL · SAME SITE · MAX 100 ITEMS" : "SAME-PAGE ONLY · MAX 100"}</span></div>
          <p className="footnote">Collect every media file linked from one page — video, audio, playlists, documents and archives. Turn on crawling to follow links on the same site and collect media from those pages too, up to the depth and page limits below. This reads each page's static HTML only, so pages that need a login or load media with JavaScript may show nothing; the browser extension scans the live page instead.</p>
          <form onSubmit={(event) => { event.preventDefault(); void grabPage(); }}>
            <label htmlFor="grab-url">Page URL</label>
            <input id="grab-url" className="field" value={grabUrl} onChange={(event) => setGrabUrl(event.target.value)} placeholder="https://example.com/gallery" />
            <label className="grab-item"><input type="checkbox" checked={grabCrawl} onChange={(event) => setGrabCrawl(event.target.checked)} /><span><strong>Follow links on this site</strong><small>Same site only · pages fetched one at a time</small></span></label>
            {grabCrawl && <><div className="schedule-row"><label htmlFor="grab-crawl-depth">Crawl depth</label><select id="grab-crawl-depth" className="field" value={grabCrawlDepth} onChange={(event) => setGrabCrawlDepth(Number(event.target.value))}><option value={1}>1 — pages linked from here</option><option value={2}>2 — plus pages linked from those</option><option value={3}>3 — one level further</option></select></div>
            <div className="schedule-row"><label htmlFor="grab-crawl-pages">Max pages</label><input id="grab-crawl-pages" type="number" className="field" min={1} max={100} value={grabCrawlPages} onChange={(event) => setGrabCrawlPages(Math.max(1, Math.min(100, Number(event.target.value) || 1)))} /></div></>}
            <div className="video-submit"><button className="primary-button" type="submit" disabled={grabbing}>{grabbing ? "Grabbing…" : grabCrawl ? "Crawl site" : "Grab page"}</button></div>
          </form>
          {grabNotice && <div className="notice">{grabNotice}</div>}
          {grabbed.length > 0 && <div className="variants">
            <div className="variants-heading"><h3>{grabPagesVisited > 1 ? "Found across " + grabPagesVisited + " pages" : "Found on this page"}</h3><span>{grabbed.length} ITEMS</span></div>
            <div className="grab-actions">
              <button className="quiet-button" onClick={() => setGrabChecked(Object.fromEntries(grabbed.map((item) => [item.url, true])))}>Select all</button>
              <button className="quiet-button" onClick={() => setGrabChecked({})}>Select none</button>
              <button className="primary-button" onClick={() => void downloadGrabbed()} disabled={downloadingGrabbed || !grabbed.some((item) => grabChecked[item.url])}>{downloadingGrabbed ? "Queueing…" : "Download selected (" + grabbed.filter((item) => grabChecked[item.url]).length + ")"}</button>
            </div>
            <div className="schedule-row"><label htmlFor="grab-schedule-at">Start later <small>OPTIONAL</small></label><input id="grab-schedule-at" type="datetime-local" className="field schedule-field" min={scheduleMin} value={grabScheduleAt} onChange={(event) => setGrabScheduleAt(event.target.value)} /></div>
            {grabScheduleAt && <div className="schedule-row"><label htmlFor="grab-schedule-repeat">Repeat <small>OPTIONAL</small></label><select id="grab-schedule-repeat" className="field schedule-field" value={grabScheduleRepeat} onChange={(event) => setGrabScheduleRepeat(event.target.value as "off" | "daily" | "weekly")}><option value="off">Just once</option><option value="daily">Every day</option><option value="weekly">Every week, same weekday</option></select></div>}
            {grabScheduleAt && grabScheduleRepeat !== "off" && <div className="schedule-row"><label htmlFor="grab-schedule-end">Stop repeating <small>OPTIONAL</small></label><input id="grab-schedule-end" type="datetime-local" className="field schedule-field" min={scheduleMin} value={grabScheduleEnd} onChange={(event) => setGrabScheduleEnd(event.target.value)} /></div>}
            {grabTruncated && <div className="notice">{grabCrawl ? "Showing the first 100 items — the crawl stopped at its page, depth or item limit. Raise the limits above, or narrow the site." : "Showing the first 100 items — download in batches, or narrow the page."}</div>}
            {grabbed.map((item) => <div className="variant" key={item.url}>
              <label className="grab-item"><input type="checkbox" checked={!!grabChecked[item.url]} onChange={(event) => setGrabChecked((current) => ({ ...current, [item.url]: event.target.checked }))} /><span><strong>{item.name}</strong><small>{item.kind.toUpperCase()} · {hostOf(item.url)}</small></span></label>
            </div>)}
          </div>}
          <div className="support-note"><strong>Format support</strong><p>Direct HTTP/HTTPS files use resumable transfers. HLS supports completed VOD, unencrypted or AES-128 encrypted, with Pause/Resume/Cancel. Live HLS streams can be recorded as they arrive — the partial file is kept when you stop. DASH supports static MPDs with SegmentTemplate/SegmentTimeline, SegmentList, SegmentBase and multi-period, with Pause/Resume/Cancel; separate audio/video requires FFmpeg. Live/dynamic MPDs and DRM are not supported. YouTube and social video pages are inspected with yt-dlp — paste a video page URL above and pick a format; yt-dlp and Deno download on first use from Settings. "Grab a page" below lists media files a page links to directly.</p></div>
        </div>
      </div>
    </div>;
  }

  return <div className="app-shell">
    <aside className="sidebar">
      <div className="brand"><div className="brand-mark">↯</div><div><strong>ThunderLoad</strong></div></div>
      <nav>
        <button title="Downloads" aria-label="Downloads" className={"nav-item " + (page === "downloads" ? "selected" : "")} onClick={() => goTo("downloads")}><span>↓</span>Downloads</button>
        <button title="Queues" aria-label="Queues" className={"nav-item " + (page === "queues" ? "selected" : "")} onClick={() => goTo("queues")}><span>≡</span>Queues{queued > 0 && <em>{queued}</em>}</button>
        <button title="Scheduler" aria-label="Scheduler" className={"nav-item " + (page === "scheduler" ? "selected" : "")} onClick={() => goTo("scheduler")}><span>◷</span>Scheduler{scheduledItems.length > 0 && <em>{scheduledItems.length}</em>}</button>
      </nav>
      <div className="sidebar-bottom">
        <div className="engine-line"><i />Local engine</div>
        <button title="Settings" aria-label="Settings" className={"nav-item " + (page === "settings" ? "selected" : "")} onClick={() => goTo("settings")}><span>⚙</span>Settings</button>
        {/* Version shown here is display-only; the release version lives in thunderload/Cargo.toml [workspace.package]. */}
        <div className="version">ThunderLoad · 0.3.17</div>
      </div>
    </aside>

    <main className="main">
      <header className="topbar"><div>THUNDERLOAD <span>/</span> {title.toUpperCase()}</div><button className="quiet-button folder-button" onClick={openFolder}>Open downloads folder ↗</button></header>
      <div className="content-row">
      <div className="page">
        <div className="page-heading"><div><h1>{title}</h1></div>{page !== "settings" && <button className="primary-button" onClick={() => setAddOpen(true)}>＋ Add</button>}</div>
        {/* P1-25: the global notice lives here, above the view switch,
          so it shows on every page — it used to render only on
          Downloads (and inside the Add dialog), leaving Queues,
          Scheduler and Settings silent. */}
        {jobStoreError && <div className="notice store-error" role="alert">{jobStoreErrorText(jobStoreError)}</div>}
        {notice !== "Ready." && <div className="notice">{notice}</div>}

        {page === "downloads" && <>
          <div className="list-toolbar">
            <div className="tabs" role="tablist" aria-label="Filter by status">
              {(["all", "active", "completed", "failed"] as StatusTab[]).map((tab) => <button key={tab} role="tab" aria-selected={statusTab === tab} className={"tab" + (statusTab === tab ? " selected" : "")} onClick={() => setStatusTab(tab)}>{tab === "all" ? "All" : tab === "active" ? "Active" : tab === "completed" ? "Completed" : "Failed"} <em>{tabCounts[tab]}</em></button>)}
            </div>
            <input className="field search-field" type="search" value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Search downloads…" aria-label="Search downloads" />
            <button className={"quiet-button" + (showKind ? " toggle-on" : "")} aria-pressed={showKind} title="Show or hide the Transfer kind column" onClick={() => setShowKind((current) => !current)}>Transfer kind column</button>
            {(done > 0 || items.some((item) => item.status === "Cancelled")) && <button className="quiet-button" onClick={clearFinished}>Clear finished</button>}
          </div>
          <div className="chips" role="group" aria-label="Filter by file type">
            {(["all", "video", "music", "documents", "compressed", "programs", "other"] as KindFilter[]).map((type) => <button key={type} className={"chip" + (kindFilter === type ? " selected" : "")} aria-pressed={kindFilter === type} onClick={() => setKindFilter(type)}>{type === "all" ? "All" : type === "video" ? "Video" : type === "music" ? "Music" : type === "documents" ? "Documents" : type === "compressed" ? "Compressed" : type === "programs" ? "Programs" : "Other"} <em>{kindCounts[type]}</em></button>)}
          </div>
          {downloadTable(kindFiltered,
            statusTab === "all" ? "Download list is empty." : statusTab === "active" ? "No active transfers." : statusTab === "completed" ? "No completed downloads yet." : "No failed downloads.",
            statusTab === "all" ? "Add new download URL." : statusTab === "active" ? "" : statusTab === "completed" ? "" : "Failed transfers appear here with a Retry action.",
            showKind)}
        </>}

        {page === "queues" && <>
          <section className="summary">
            <div><strong>{active}</strong><span>Active</span></div><div><strong>{queued}</strong><span>Waiting</span></div><div><strong>{done}</strong><span>Completed</span></div><div><strong>{attention}</strong><span>Failed</span></div>
          </section>
          <div className="list-toolbar">
            <p className="queue-note">Jobs start automatically, up to your active transfer limit.</p>
            <button className="secondary-button" onClick={() => setGrabberOpen(true)}>Video grabber ▷</button>
          </div>
          {downloadTable(queueItems, "Queue is empty.", "Add a download to begin.")}
          <p className="footnote">Partial files are kept on disk, so Pause and Resume work across restarts. The queue survives an app restart.</p>
        </>}

        {page === "scheduler" && <>
          {scheduledItems.length ? <div className="sched-list">{scheduledItems.map((item) => <div className="sched-row" key={item.id}>
            <div><strong title={item.name}>{item.name}</strong><small title={item.url}>{hostOf(item.url) || item.kind} · </small><Status value={item.status} /></div>
            <div className="sched-time">{item.scheduledAt ? new Date(item.scheduledAt).toLocaleString() : "—"}{item.recurrence && <><br /><small>Repeats {repeatLabel(item)}{item.recurrenceEndMs ? " · ends " + new Date(item.recurrenceEndMs).toLocaleString() : " · no end date"}</small></>}</div>
            {canCancel(item) && <button className="quiet-button transfer-control" onClick={() => void cancel(item)}>Cancel</button>}
          </div>)}</div> : <div className="empty-state"><span className="empty-icon">◷</span><strong>No scheduled downloads</strong><p>Add a download and choose a start time.</p><button className="secondary-button" onClick={() => setAddOpen(true)}>＋ Add download</button></div>}
          <p className="footnote">Scheduled downloads start automatically at their time — a wake task is registered when you schedule one. Cancelling a scheduled download also removes its wake task.</p>
        </>}

        {page === "settings" && <section className="panel settings-panel">
          <div className="settings-section"><div><h2>Transfer behaviour</h2><p>Saved locally. Applies to new downloads.</p></div>
            <label className="setting-row"><span><strong>Connections per file</strong><small>Parallel connections per file, for direct, HLS and DASH downloads. Applies to new downloads; a resumed direct download keeps the connections it started with, when one was recorded — a job with no recorded count resumes at the current setting; HLS/DASH resumes use the current setting.</small></span><select className="select-field" value={connections} onChange={(event) => setConnections(Number(event.target.value))}>{[1, 2, 4, 8, 16].map((n) => <option key={n} value={n}>{n} {n === 1 ? "connection" : "connections"}</option>)}</select></label>
            <label className="setting-row"><span><strong>Simultaneous downloads</strong></span><select className="select-field" value={parallel} onChange={(event) => setParallel(Number(event.target.value))}>{[1, 2, 3, 4].map((n) => <option key={n} value={n}>{n} {n === 1 ? "download" : "downloads"}</option>)}</select></label>
            <label className="setting-row"><span><strong>Speed limit</strong><small>Applies to active direct, HLS and DASH transfers, including browser-started downloads. Zero means unlimited.</small></span><select className="select-field" value={speedLimit} onChange={(event) => setSpeedLimit(Number(event.target.value))}>
              <option value={0}>Unlimited</option><option value={262144}>256 KB/s</option><option value={524288}>512 KB/s</option><option value={1048576}>1 MB/s</option><option value={2097152}>2 MB/s</option><option value={5242880}>5 MB/s</option><option value={10485760}>10 MB/s</option>
            </select></label>
          </div>
          <div className="rule" />
          <div className="settings-section"><div><h2>Clipboard watcher</h2></div>
            <label className="setting-row"><span><strong>Watch clipboard for links</strong><small>Off by default. When on, a copied media link opens the LinkGrabber dialog — nothing downloads on its own. Only while this app is focused.</small></span><input type="checkbox" checked={clipboardWatch} onChange={(event) => setClipboardWatch(event.target.checked)} /></label>
          </div>
          <div className="rule" />
          <div className="settings-section"><div><h2>Storage</h2></div><div className="storage-row"><span>Downloads / ThunderLoad</span><button className="secondary-button" onClick={openFolder}>Open folder ↗</button></div></div>
          <div className="rule" />
          <div className="settings-section">
            <div><h2>DASH video support</h2><p>Static DASH VOD with separate audio/video tracks needs FFmpeg to combine the selected quality into one MP4 file.</p></div>
            <div className="ffmpeg-row">
              <label htmlFor="ffmpeg-path">FFmpeg executable path</label>
              <input id="ffmpeg-path" className="field" value={ffmpegPath} onChange={(event) => setFfmpegPath(event.target.value)} placeholder="ffmpeg" />
              <button className="secondary-button" onClick={saveFfmpegPath} disabled={ffmpegSaving}>{ffmpegSaving ? "Checking…" : "Verify & save"}</button>
            </div>
            {ffmpegStatus && <div className="notice settings-notice">{ffmpegStatus}</div>}
            <p className="footnote">ThunderLoad verifies the executable by running <code>ffmpeg -version</code>, then saves its path in your local app configuration. An empty value clears the custom path and falls back to FFmpeg on PATH.</p>
          </div>
          <div className="rule" />
          <div className="settings-section">
            <div><h2>Browser link</h2><p>The extension connects straight to this app on your own machine. No extension ID to copy: the first time a browser connects, ThunderLoad asks you to allow it here, once. After that it reconnects on its own.</p></div>
            <div className="setting-row">
              <div><strong>{linkStatus ? (linkStatus.listening ? "Listening on 127.0.0.1:" + linkStatus.port : "Not running") : "Checking…"}</strong><small>{linkStatus && !linkStatus.listening && linkStatus.error ? linkStatus.error : "Only programs on this computer can reach it, and only browsers you allow can send downloads."}</small></div>
            </div>
            {linkStatus?.pairedBrowsers.map((item) => (
              <div className="setting-row" key={item.id}>
                <div><strong>{item.browser}</strong><small>Paired {new Date(item.pairedAtMs).toLocaleDateString()}{item.extensionVersion ? " · extension " + item.extensionVersion : ""}{item.originId ? " · extension ID " + item.originId : item.legacy ? " · paired before extension IDs were recorded" : " · identity unverified"}</small></div>
                <button className="quiet-button" disabled={revokingLinkBrowser !== null} onClick={() => void revokeLinkBrowser(item.id)}>{revokingLinkBrowser === item.id ? "Removing…" : "Remove"}</button>
              </div>
            ))}
            {linkStatus && linkStatus.pairedBrowsers.length === 0 && (
              <div className="setting-row"><div><strong>No browser paired yet</strong><small>When the extension connects for the first time, an Allow prompt appears here in the app.</small></div></div>
            )}
            <ol className="setup-steps">
              <li><strong>Install the extension first</strong> — download it below in Browser extension files and load it in your browser (Chromium: Load unpacked in developer mode; Firefox: Install Add-on From File).</li>
              <li><strong>Connect from the extension</strong> — open the ThunderLoad extension in the browser and click <strong>Connect</strong>. No extension ID to copy.</li>
              <li><strong>Allow it here</strong> — ThunderLoad shows an Allow prompt naming the browser. Choose <strong>Allow</strong> once and that browser stays paired; it reconnects on its own after that. Remove a browser above to unpair it.</li>
            </ol>
          </div>
          <div className="rule" />
          <div className="settings-section">
            <div><h2>Browser extension files</h2><p>Download the extension package for your browser and load it in developer mode.</p></div>
            <div className="setting-row">
              <div><strong>Chrome · Edge · Brave · Opera · Vivaldi — ThunderLoad-Chromium.zip</strong><small>Extract the ZIP, then open chrome://extensions (Edge: edge://extensions, Brave: brave://extensions, Opera: opera://extensions, Vivaldi: vivaldi://extensions), turn Developer mode on, click “Load unpacked” and select the extracted folder.</small></div>
              <button className="secondary-button" onClick={() => downloadExtensionFile("chromium")} disabled={extensionFileSaving}>Download ZIP</button>
            </div>
            <div className="setting-row">
              <div><strong>Firefox — ThunderLoad-Firefox.xpi</strong><small>Open about:addons, click the gear icon, choose “Install Add-on From File” and select the .xpi file.</small></div>
              <button className="secondary-button" onClick={() => downloadExtensionFile("firefox")} disabled={extensionFileSaving}>Download XPI</button>
            </div>
            <p className="footnote">Firefox release only accepts Mozilla-signed add-ons, so until the AMO-signed build exists this file loads on Firefox Developer Edition or Nightly (with xpinstall.signatures.required switched off). It is not promised to work on release Firefox today.</p>
            {extensionFileStatus && <div className="notice settings-notice">{extensionFileStatus}</div>}
          </div>
          <div className="rule" />
          <div className="settings-section">
            <div><h2>YouTube &amp; social downloads</h2><p>YouTube and social video pages are downloaded with yt-dlp (Deno runs its JavaScript for full quality). Neither tool is bundled with the installer. Download each once, here, and ThunderLoad verifies it before use. An installed tool shows its version and can be updated from here.</p></div>
            <div className="setting-row">
              <div><strong>yt-dlp {ytdlpTools ? (ytdlpTools.ytdlp.present ? (ytdlpTools.ytdlp.verified !== true ? "· Verification failed" : "· Installed" + (ytdlpTools.ytdlp.version ? " · " + ytdlpTools.ytdlp.version : "")) : "· Not installed") : "· Checking…"}</strong><small>Extracts video formats from YouTube, Instagram, TikTok, X, Facebook, Reddit, Twitch and Vimeo.</small></div>
              {ytdlpTools?.ytdlp.present && ytdlpTools.ytdlp.verified === true
                ? <button className="secondary-button" onClick={() => void updateTool("ytdlp", "yt-dlp")} disabled={ytdlpDownloading !== null || ytdlpUpdating !== null}>{ytdlpUpdating === "ytdlp" ? "Updating…" : "Update yt-dlp"}</button>
                : <button className="secondary-button" onClick={() => void downloadYtDlpTool("ytdlp", "yt-dlp")} disabled={ytdlpDownloading !== null || ytdlpUpdating !== null}>{ytdlpTools?.ytdlp.present ? "Re-download yt-dlp" : "Download yt-dlp"}</button>}
            </div>
            {ytdlpToolProgress?.tool === "yt-dlp" && <div className="notice settings-notice">yt-dlp download ho raha hai{ytdlpToolProgress.percent !== undefined ? " — " + Math.round(ytdlpToolProgress.percent) + "%" : "…"}{toolSpeedEta()}</div>}
            <div className="setting-row">
              <div><strong>Deno {ytdlpTools ? (ytdlpTools.deno.present ? (ytdlpTools.deno.verified !== true ? "· Verification failed" : "· Installed" + (ytdlpTools.deno.version ? " · " + ytdlpTools.deno.version : "")) : "· Not installed") : "· Checking…"}</strong><small>JavaScript runtime yt-dlp needs for YouTube's full quality. Without it, YouTube falls back to fewer formats.</small></div>
              {ytdlpTools?.deno.present && ytdlpTools.deno.verified === true
                ? <button className="secondary-button" onClick={() => void updateTool("deno", "Deno")} disabled={ytdlpDownloading !== null || ytdlpUpdating !== null}>{ytdlpUpdating === "deno" ? "Updating…" : "Update Deno"}</button>
                : <button className="secondary-button" onClick={() => void downloadYtDlpTool("deno", "Deno")} disabled={ytdlpDownloading !== null || ytdlpUpdating !== null}>{ytdlpTools?.deno.present ? "Re-download Deno" : "Download Deno"}</button>}
            </div>
            {ytdlpToolProgress?.tool === "Deno" && <div className="notice settings-notice">Deno download ho raha hai{ytdlpToolProgress.percent !== undefined ? " — " + Math.round(ytdlpToolProgress.percent) + "%" : "…"}{toolSpeedEta()}</div>}
            {ytdlpUpdateStatus && <div className="notice settings-notice">{ytdlpUpdateStatus}</div>}
            <p className="footnote">YouTube changes often, so an extractor error usually means yt-dlp or Deno needs an update. Update checks the latest release and installs it only after it verifies; if the installed copy is already current, nothing is downloaded.</p>
            <div className="setting-row">
              <div><strong>Download it yourself instead</strong><small>Only the pinned yt-dlp release dropped in the tools folder is picked up. Other copies are not run until ThunderLoad downloads and verifies them here.</small></div>
              <div style={{ display: "flex", gap: "8px" }}>
                <button className="secondary-button" onClick={() => void invoke("open_ytdlp_release_page", { tool: "ytdlp" }).catch((error) => setYtdlpUpdateStatus("Could not open the yt-dlp release page: " + String(error)))}>yt-dlp release page</button>
                <button className="secondary-button" onClick={() => void invoke("open_ytdlp_release_page", { tool: "deno" }).catch((error) => setYtdlpUpdateStatus("Could not open the Deno release page: " + String(error)))}>Deno release page</button>
                <button className="secondary-button" onClick={() => void invoke("open_tools_folder").catch((error) => setYtdlpUpdateStatus("Could not open the tools folder: " + String(error)))}>Open tools folder</button>
              </div>
            </div>
            <p className="footnote">Tools folder: {ytdlpTools ? ytdlpTools.toolsDir : "…"}</p>
          </div>
          <div className="rule" />
          <div className="settings-section"><div><h2>About</h2><p>Local desktop transfer engine · Version 0.3.17</p>{/* Display-only; the release version lives in thunderload/Cargo.toml [workspace.package]. */}</div><div className="about-line"><span>Supported media</span><strong>Direct files · HLS VOD · Live HLS recording · Static DASH VOD · YouTube &amp; social (yt-dlp)</strong></div><div className="about-line"><span>Direct downloads</span><strong>Pause · Resume · Cancel · Speed limit · Schedule</strong></div><div className="about-line"><span>Still in development</span><strong>Live DASH</strong></div></div>
        </section>}

      </div>
      {inspectorPanel()}
      </div>
      <footer className="statusbar"><span className="statusbar-speed">↓ {aggregateLabel}</span><span>{active} active · {queued} queued · {done} completed · {attention} failed</span><span className="statusbar-right"><i className="engine-dot" />Local engine · Downloads stay on this device.</span></footer>
    </main>
    {addDialog()}
    {linkPairingDialog()}
    {grabberDialog()}
    {linkGrabberDialog()}
    {contextMenuPanel()}
  </div>;
}
