const api = globalThis.browser ?? chrome;
const sourceList = document.getElementById("sourceList");
const toast = document.getElementById("toast");
const rescanBtn = document.getElementById("rescanBtn");
const interceptToggle = document.getElementById("interceptToggle");
const interceptRow = document.getElementById("interceptRow");
let pageUrl = "";
let activeTabId = null;
let sources = [];
// H7: false when the browser reports <all_urls> host access revoked
// (about:addons toggle) — content scripts and webRequest silently
// stop, so the popup must say so instead of "No media found".
let hostPermissionGranted = true;
// False when the desktop app is not connected: either the native
// messaging permission is missing, or the native host does not
// answer its ping. The note stays up in both cases, with a button
// to retry from here.
let nativePermissionGranted = true;
// Slice 3 (PR-3): the background worker can start before the
// nativeMessaging permission is present, so the worker reloads once
// to pick it up, which kills the in-flight ping. Present-but-no-ping
// is the reconnecting state, not a missing permission: the note says
// reconnecting (with a retry) while the worker reloads.
let nativeReconnecting = false;
// True only once a native ping has actually answered in this
// popup session. The status line may claim the old native
// connection only then; before that, a silent app is just
// app-not-running.
let nativePingOk = false;
let scanRun = 0;
// Slice 7c (Gemini claim 8): the background caps the list at
// MAX_SOURCES_PER_TAB and reports it as `truncated` — the popup must
// say so instead of silently showing a partial list.
let sourcesTruncated = false;
// The first DASH/HLS source on the page (or the first source of any
// kind when the page has no manifest). Its qualities are inspected
// automatically on scan — no "Other qualities" click needed.
let primarySource = null;
let primaryVariants = null;
// Slice 3: yt-dlp formats for this tab's page. null = no inspect has
// run (or it returned nothing usable yet); an array (possibly empty)
// means an inspect ran. The popup auto-inspects a YouTube/social
// page; the background cache stops a re-open from re-spawning yt-dlp.
let ytdlpVariants = null;
let ytdlpTitle = "";
let ytdlpInspecting = false;
// PR 2: the last yt-dlp inspect failure text, kept on the card
// persistently (like the panel's panelYtDlp.error) instead of a
// 4.2 s toast that leaves the card saying "No media found". The
// text is what the host returned; a later successful inspect (or
// the generic fallback finding formats) clears it.
let ytdlpInspectError = null;
// X4: the raw detail for the inspect failure above (one yt-dlp
// stderr line, capped in the engine), rendered under the label on
// the card. Null when the host sent no detail.
let ytdlpInspectDetail = null;
// 1b M-A1: the last download-job failure, kept on the popup
// persistently like the inspect error above instead of a 4.2 s
// toast that leaves no trace of why it failed. The label is the
// host's error text; the detail is the raw underlying cause when
// the host sent one. Cleared when a download completes.
let lastDownloadError = null;
let lastDownloadDetail = null;
let lastFallbackNotice = null;
let ytdlpToolsMissing = null;
let ytdlpDenoMissing = false;
let ytdlpGeneric = false;
let ytdlpToolProgressText = "";
const YTDLP_HOSTS = ["youtube.com", "youtu.be", "instagram.com", "tiktok.com", "twitter.com", "x.com", "facebook.com", "fb.watch", "reddit.com", "twitch.tv", "vimeo.com"];
function isYtDlpPageUrl(url) {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return YTDLP_HOSTS.some((listed) => host === listed || host.endsWith("." + listed));
  } catch (_) { return false; }
}
function normalizeMissingTool(missing) {
  if (Array.isArray(missing)) return typeof missing[0] === "string" && missing[0] ? missing[0] : null;
  return typeof missing === "string" && missing ? missing : null;
}
function sanitizeSubtitleFilename(name) {
  const cleaned = String(name || "subtitles.vtt").replace(/[\u0000-\u001f\\/:*?"<>|]+/g, "_");
  const dot = cleaned.lastIndexOf(".");
  if (dot > 0) {
    return (cleaned.slice(0, dot).slice(0, 180) || "subtitles") + cleaned.slice(dot);
  }
  return cleaned.slice(0, 180) || "subtitles.vtt";
}

const INTERCEPT_SETTING_KEY = "interceptBrowserDownloads";

// Fix 3: the ThunderLoad app / native host is required for Direct
// media. A googlevideo segment downloaded by the browser is one
// audio/video chunk, not the video, so there is no silent browser
// fallback any more: a missing permission or a disconnected host
// surfaces this error instead, pointing at the desktop app's
// Settings → Browser connection step (the setup steps themselves
// live in the desktop app, not here).
const NATIVE_NOT_CONNECTED_ERROR = "ThunderLoad app is not connected. Open the ThunderLoad desktop app, go to Settings → Browser connection, and choose Connect browser, then try again.";
// X3: same cause split as background.js. One generic string hid
// whether the permission, the host registration, the extension ID,
// a dead host, or a timeout was the cause. Keep the two copies in
// sync; the popup maps what it receives, the background maps what
// it sends, and a message already mapped matches no cause pattern,
// so double-mapping is a no-op.
const NATIVE_CONNECTION_MESSAGES = {
  permission: "ThunderLoad is missing the desktop app permission. Disable and re-enable the extension from the browser extension settings, then try again.",
  "not-found": "ThunderLoad desktop app is not installed or not registered. Open the ThunderLoad desktop app, go to Settings → Browser connection, select this browser, and choose Connect browser, then try again.",
  forbidden: "This extension is not registered in the ThunderLoad desktop app. Open Settings in the desktop app and enter this extension ID again, then try again.",
  died: "The ThunderLoad desktop app closed unexpectedly. Open the desktop app again, then try again.",
  timeout: "The ThunderLoad desktop app is taking too long to answer. Wait a few seconds and try again. If it keeps happening, restart the desktop app."
};
function nativeConnectionCause(message) {
  const text = String(message || "");
  if (/permission has not been granted|permission was not granted|desktop engine permission was not granted/i.test(text)) return "permission";
  if (/native messaging host not found|specified native messaging host not found|no such native application/i.test(text)) return "not-found";
  if (/forbidden/i.test(text)) return "forbidden";
  if (/native host has exited|native host disconnected/i.test(text)) return "died";
  if (/timed out/i.test(text)) return "timeout";
  if (/disconnected/i.test(text)) return "died";
  return null;
}
function isNativeConnectionError(message) {
  return /permission has not been granted|permission was not granted|disconnected|timed out|native messaging host not found|no such native application|forbidden|native host has exited/i.test(String(message || ""));
}
function nativeErrorMessage(error) {
  const text = error?.message || String(error || "");
  const cause = nativeConnectionCause(text);
  if (cause) return NATIVE_CONNECTION_MESSAGES[cause];
  return isNativeConnectionError(text) ? NATIVE_NOT_CONNECTED_ERROR : text;
}
// X7: every awaited runtime.sendMessage races against a timeout
// (same shape as content.js sendMessageTimeout and the pingNative
// 5 s race below). A background that never answers, a stuck worker
// or a dead listener, used to hang the popup on "Scanning this
// tab…" or a disabled button forever. Each call passes the
// background's own timeout for that call plus margin, so the
// background's own answer (including its timeout error) normally
// wins; this race only fires when no answer comes at all. The
// error text carries "timed out", so the cause mapping above
// turns it into the timeout message.
function sendMessageTimeout(message, timeoutMs) {
  let send;
  try {
    send = api.runtime.sendMessage(message);
  } catch (error) {
    return Promise.reject(error);
  }
  send.catch(() => {});
  return Promise.race([
    send,
    new Promise((_, reject) => setTimeout(() => reject(new Error("ThunderLoad timed out waiting for the desktop app.")), timeoutMs))
  ]);
}

function showToast(text) {
  toast.textContent = text;
  toast.classList.add("show");
  window.clearTimeout(showToast.timer);
  showToast.timer = window.setTimeout(() => toast.classList.remove("show"), 4200);
}
async function requestNative(action, payload, userInitiated = false) {
  // No permission prompt here: nativeMessaging is a required
  // permission, so there is no grant step to offer. A missing
  // permission fails in the background with the permission error,
  // which the caller maps to the re-enable message.
  // X7: the background waits 30 s for a native call; 45 s here so
  // its own answer normally wins. A user-initiated download may
  // pair first (the Allow prompt waits up to 60 s in the app), so
  // those calls get 120 s; the download itself starts in the
  // background either way, even if this popup closes meanwhile.
  return sendMessageTimeout(
    { type: "NATIVE_REQUEST", action, payload, userInitiated },
    userInitiated ? 120000 : 45000
  );
}
// The ping may never settle (a slow host, a stuck worker), so race it and show the reconnecting state instead of hanging on "Scanning this tab…" or a disabled button.
// The race result is { ok, timedOut }: timedOut is true only when
// the 5 s race fired before any answer. A null at 5 s does not mean
// the host is gone, only that it has not answered yet.
// m11: the race is 5 s but the background's native request timeout
// is 30 s. A timed-out ping shows "waiting" until 30 s have passed
// since the ping started, and only then "reconnecting" (see
// notePingWaiting). A settled failure ({ ok: false } or a rejected
// send) is final, so it never enters the waiting state: callers
// send it straight to reconnecting, as base did. If the ping
// answers after the race, the waiting or reconnecting state clears
// (see the .then below).
const PING_TIMEOUT_MS = 5000;
const NATIVE_PING_SETTLE_MS = 30000;
let nativeWaiting = false;
let nativeWaitingTimer = null;
let lastPingStartedAt = 0;
let pingRun = 0;
// M1: the cause of the last settled ping failure, from the X3 split
// (permission, not-found, forbidden, died, timeout), or null when
// the failure carried no classifiable cause. The note names this
// cause instead of saying "reconnecting" for a host that was never
// registered, where retrying can never succeed.
let nativeFailureCause = null;
// 1b m-1: the cause of a ping that settled AFTER the 5 s race
// fired (for example the host died while the popup was waiting).
// The waiting timer labels the failure with this cause instead of
// calling every late settle a timeout. Null when the ping has not
// settled late, or settled with no classifiable cause.
let settledPingCause = null;
function pingNative() {
  lastPingStartedAt = Date.now();
  settledPingCause = null;
  const run = ++pingRun;
  const pingPromise = api.runtime.sendMessage({ type: "NATIVE_REQUEST", action: "ping", payload: {} });
  pingPromise.then(
    (result) => {
      if (run !== pingRun) return;
      if (result?.ok) {
        if (nativeWaiting || nativeReconnecting) {
          if (nativeWaitingTimer) { clearTimeout(nativeWaitingTimer); nativeWaitingTimer = null; }
          nativeWaiting = false;
          nativeReconnecting = false;
          nativeFailureCause = null;
          nativePermissionGranted = true;
          nativePingOk = true;
          renderLinkStatus();
          render();
        }
      } else {
        // 1b m-1: the ping settled after the 5 s race (the host
        // died while waiting, or the background's own timeout
        // fired). Remember the real cause for the waiting timer.
        settledPingCause = nativeConnectionCause(result?.error || "") || null;
      }
    },
    (error) => {
      // 1b m-1: same as above for a rejected ping send.
      if (run === pingRun) settledPingCause = nativeConnectionCause(error?.message || "") || null;
    }
  );
  return Promise.race([
    pingPromise.then(
      (result) => ({ ok: !!result?.ok, timedOut: false, cause: result?.ok ? null : nativeConnectionCause(result?.error || ""), error: result?.error || null }),
      (error) => ({ ok: false, timedOut: false, cause: nativeConnectionCause(error?.message || ""), error: error?.message || null })
    ),
    new Promise((resolve) => setTimeout(() => resolve({ ok: false, timedOut: true, cause: null, error: null }), PING_TIMEOUT_MS))
  ]);
}
// Clear a pending waiting state (the ping definitively failed,
// or no ping is being attempted): the 30 s timer must not flip
// the note to "reconnecting" afterwards.
function clearPingWaiting() {
  nativeWaiting = false;
  settledPingCause = null;
  if (nativeWaitingTimer) { clearTimeout(nativeWaitingTimer); nativeWaitingTimer = null; }
}
// The ping timed out at 5 s: the host may still answer (the
// background waits 30 s), so show "waiting" until 30 s have passed
// since the ping started, then flip to "reconnecting". Only a
// timed-out ping enters this state, never a settled failure.
function notePingWaiting() {
  nativeWaiting = true;
  nativeReconnecting = false;
  nativeFailureCause = null;
  nativePermissionGranted = false;
  render();
  if (nativeWaitingTimer) clearTimeout(nativeWaitingTimer);
  const remaining = Math.max(0, NATIVE_PING_SETTLE_MS - (Date.now() - lastPingStartedAt));
  nativeWaitingTimer = setTimeout(() => {
    nativeWaiting = false;
    nativeReconnecting = true;
    // M6: the background's own 30 s timeout has now elapsed, so a
    // host that still has not answered is a timeout, not a mystery.
    // 1b m-1: unless the ping settled late with a real cause (the
    // host died while waiting), which names the failure instead.
    nativeFailureCause = settledPingCause || "timeout";
    renderLinkStatus();
    render();
  }, remaining);
}
function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}
function filenameFromUrl(url, fallback) {
  try {
    const name = decodeURIComponent(new URL(url).pathname.split("/").pop() || fallback);
    return name.replace(/[\\/:*?"<>|\u0000-\u001f]/g, "_").slice(0, 180) || fallback;
  } catch (_) { return fallback; }
}

// Slice 7c (Gemini claim 9): only a KNOWN media/subtitle extension is
// replaced — the old `filename.replace(/\.[^.]+$/, "")` stripped
// whatever followed the last dot, so "my.video" became "my.mp4". A name
// with no extension, or one ending in something that is not a media
// extension, keeps its full name and gains the extension
// ("my.video.mp4"). Mirrored in background.js (same helper, same cases).
const KNOWN_FILE_EXTENSIONS = new Set(["mp4", "mkv", "webm", "mov", "avi", "m4v", "ts", "m2ts", "mp3", "m4a", "aac", "opus", "flac", "wav", "ogg", "oga", "wmv", "flv", "3gp", "m3u8", "mpd", "vtt", "srt", "ass", "ssa"]);
function withExtension(name, extension) {
  const trimmed = name.replace(/\.+$/, "");
  const dot = trimmed.lastIndexOf(".");
  if (dot > 0 && KNOWN_FILE_EXTENSIONS.has(trimmed.slice(dot + 1).toLowerCase())) {
    return trimmed.slice(0, dot) + "." + extension;
  }
  return trimmed + "." + extension;
}
// Quality label from a real variant only: "{height}p" (+ " HD" at
// 720p and up), "Audio" for audio-only streams, otherwise the
// engine's own quality string ("Adaptive" for an HLS master).
// Slice 6: a live row is prefixed "Live · ", and the frame rate rides
// next to the quality when the source carries it — never guessed.
function qualityLabel(variant) {
  const height = variant?.height || 0;
  let label;
  if (height > 0) label = height + "p" + (height >= 720 ? " HD" : "");
  else if (variant?.audioOnly || variant?.audio_only) label = "Audio";
  else label = variant?.quality || "Stream";
  if (variant?.isLive || variant?.is_live) label = "Live · " + label;
  if (variant?.fps) label += " · " + Math.round(variant.fps) + " fps";
  return label;
}
// Byte counts the way the desktop shows them: 1024-based, one
// decimal above bytes ("5.4 GB", "856.0 MB").
function bytes(value) {
  if (!Number.isFinite(value) || value <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const unit = Math.min(Math.floor(Math.log(value) / Math.log(1024)), units.length - 1);
  return (value / Math.pow(1024, unit)).toFixed(unit ? 1 : 0) + " " + units[unit];
}
// Size next to a quality row: the engine's byte count when it knows
// one ("~" when it estimated it from bitrate x duration), the
// bitrate when it does not, nothing when it knows neither.
function variantSizeLabel(variant) {
  if (variant?.sizeBytes) return (variant.sizeEstimated ? "~" : "") + bytes(variant.sizeBytes);
  if (variant?.bandwidth) return Math.round(variant.bandwidth / 1000) + " kbps";
  return "";
}

// ThunderLink status and live downloads. The background owns the
// connection; the popup renders what it reports: connected, app
// not running, pairing needed, or the old native connection when
// the app does not answer but the native host does. The Connect
// button starts pairing in the background, so it completes even
// if this popup closes when the app window comes forward for the
// Allow prompt.
const linkStatusEl = document.getElementById("linkStatus");
const linkJobsEl = document.getElementById("linkJobs");
let linkStatus = null;
let linkJobs = [];
let linkPairError = null;
// Slice 3: the Open ThunderLoad tap. linkOpening covers the
// bounded poll after the protocol attempt; linkOpenError is the
// plain failure line when the app never answered.
let linkOpening = false;
let linkOpenError = null;
function renderLinkStatus() {
  if (!linkStatusEl) return;
  linkStatusEl.replaceChildren();
  if (!linkStatus) return;
  // The background already pings the native host (cached) when
  // the app is silent, so its status normally says
  // native-fallback itself; the popup's own ping result is the
  // second proof here, so the line always names the path
  // downloads will actually take.
  let state = linkStatus.state;
  if (state === "app-not-running" && nativePingOk && !nativeReconnecting && !nativeWaiting) {
    state = "native-fallback";
  }
  // Something answering ends the opening state: the flip the
  // poll was waiting for has landed.
  if (state !== "app-not-running") {
    linkOpening = false;
    linkOpenError = null;
  }
  linkStatusEl.className = "link-status " + state;
  linkStatusEl.append(el("span", "link-dot"));
  let text = linkPairError && state === "pairing-needed"
    ? linkPairError
    : (globalThis.ThunderLink?.LINK_STATUS_TEXT[state] || linkStatus.text || "");
  if (state === "app-not-running" && linkOpening) {
    text = globalThis.ThunderLink?.OPEN_APP_OPENING_TEXT || "Opening ThunderLoad…";
  } else if (state === "app-not-running" && linkOpenError) {
    text = linkOpenError;
  }
  linkStatusEl.append(el("span", "link-text", text));
  if (state === "pairing-needed") {
    const button = el("button", "download-btn", "Connect");
    button.addEventListener("click", () => { void connectLink(button); });
    linkStatusEl.append(button);
  } else if (globalThis.ThunderLink?.shouldShowOpenAppButton(state)) {
    // Nothing is answering: one tap fires thunderload://open and
    // the background polls until the app answers or the bound
    // runs out. When the native host answers the state above is
    // native-fallback instead, and this button never shows.
    const button = el("button", "download-btn", "Open ThunderLoad");
    button.disabled = linkOpening;
    button.addEventListener("click", () => { void openLinkApp(button); });
    linkStatusEl.append(button);
  } else if (state === "native-fallback") {
    const button = el("button", "download-btn", "Check again");
    button.addEventListener("click", () => { void scanActiveTab(); });
    linkStatusEl.append(button);
  }
}
// Fires the registered thunderload:// protocol from this page
// context. An anchor click is the attempt every browser treats
// as a user-gesture external-protocol navigation: Chrome shows
// its open-app confirmation, and with no handler registered the
// popup simply stays. The URL is the bare open URL; it carries
// no download and no arguments.
function attemptOpenAppProtocol() {
  const url = globalThis.ThunderLink?.OPEN_APP_URL || "thunderload://open";
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.style.display = "none";
  document.body.append(anchor);
  anchor.click();
  anchor.remove();
}
async function openLinkApp(button) {
  if (linkOpening) return;
  linkOpening = true;
  linkOpenError = null;
  if (button) button.disabled = true;
  renderLinkStatus();
  attemptOpenAppProtocol();
  try {
    // The background poll is bounded at about 30 s; 40 s here so
    // its settled answer wins. The status flip itself arrives
    // earlier over LINK_STATUS_CHANGED, so this popup updates
    // without reopening; pairing still needs the Connect tap.
    const result = await sendMessageTimeout({ type: "LINK_OPEN_APP" }, 40000);
    if (result?.status) linkStatus = result.status;
    if (Array.isArray(result?.jobs)) { linkJobs = result.jobs; renderLinkJobs(); }
    if (!result?.ok) {
      linkOpenError = result?.error
        || globalThis.ThunderLink?.OPEN_APP_FAILED_TEXT
        || "ThunderLoad did not start. Open the app yourself, then check again.";
    }
  } catch (_) {
    linkOpenError = globalThis.ThunderLink?.OPEN_APP_FAILED_TEXT
      || "ThunderLoad did not start. Open the app yourself, then check again.";
  }
  linkOpening = false;
  renderLinkStatus();
}
async function connectLink(button) {
  if (button) button.disabled = true;
  linkPairError = null;
  linkStatus = { state: "pairing", path: "link" };
  renderLinkStatus();
  try {
    // The app waits 60 s for the Allow tap; 80 s here so its own
    // answer wins. If the popup closes meanwhile, pairing still
    // completes in the background and the next open shows it.
    const result = await sendMessageTimeout({ type: "LINK_PAIR" }, 80000);
    if (result?.status) linkStatus = result.status;
    if (Array.isArray(result?.jobs)) { linkJobs = result.jobs; renderLinkJobs(); }
    if (result?.ok) {
      linkPairError = null;
      renderLinkStatus();
      // Formats that failed for lack of pairing load now.
      void scanActiveTab();
      return;
    }
    linkPairError = result?.error || "Could not connect to the ThunderLoad app.";
  } catch (error) {
    linkPairError = nativeErrorMessage(error);
  }
  renderLinkStatus();
}
async function refreshLinkStatus() {
  try {
    const result = await sendMessageTimeout({ type: "LINK_STATUS" }, 10000);
    if (result?.status) linkStatus = result.status;
    if (Array.isArray(result?.jobs)) linkJobs = result.jobs;
  } catch (_) { /* The native note below still reports honestly. */ }
  renderLinkStatus();
  renderLinkJobs();
  return linkStatus;
}
// Active downloads from the app, with live progress, speed, time
// left and working pause/cancel. Rendered into its own section
// so a progress tick never rebuilds the source list under it.
function renderLinkJobs() {
  if (!linkJobsEl) return;
  // Bounded the same way the background bounds its broadcast:
  // active jobs plus failures from the last day, capped, so a
  // long app history never renders row after row here.
  const shown = globalThis.ThunderLink?.visibleLinkJobs
    ? ThunderLink.visibleLinkJobs(linkJobs || [], Date.now())
    : (linkJobs || []).filter((job) =>
      job && (job.state === "Downloading" || job.state === "Paused" || job.state === "Queued")).slice(0, 8);
  linkJobsEl.hidden = !shown.length;
  linkJobsEl.replaceChildren();
  for (const job of shown) {
    const row = el("div", "link-job");
    row.append(el("div", "link-job-name", job.name || "Download"));
    const percent = typeof job.percent === "number"
      ? job.percent
      : (typeof job.total === "number" && job.total > 0 && typeof job.downloaded === "number"
        ? (job.downloaded * 100) / job.total
        : null);
    if (percent !== null && Number.isFinite(percent)) {
      const bar = el("div", "link-job-bar");
      const fill = el("div", "link-job-fill");
      fill.style.width = Math.max(0, Math.min(100, Math.round(percent))) + "%";
      bar.append(fill);
      row.append(bar);
    }
    const meta = el("div", "link-job-meta");
    meta.append(el("span", "link-job-text",
      globalThis.ThunderLink ? ThunderLink.jobProgressText(job, job.speedBps) : (job.state || "")));
    if (job.state === "Downloading" || job.state === "Paused" || job.state === "Queued") {
      const actions = el("span", "link-job-actions");
      const toggle = el("button", "download-btn", job.state === "Paused" ? "Resume" : "Pause");
      toggle.addEventListener("click", () => { void controlLinkJob(job.id, job.state === "Paused" ? "resume" : "pause", toggle); });
      const cancel = el("button", "download-btn", "Cancel");
      cancel.addEventListener("click", () => { void controlLinkJob(job.id, "cancel", cancel); });
      actions.append(toggle, cancel);
      meta.append(actions);
    }
    row.append(meta);
    linkJobsEl.append(row);
  }
}
async function controlLinkJob(jobId, action, button) {
  if (button) button.disabled = true;
  try {
    const result = await sendMessageTimeout({ type: "LINK_JOB_CONTROL", jobId, action }, 20000);
    if (!result?.ok) showToast(result?.error || "The ThunderLoad app could not do that.");
  } catch (error) {
    showToast(nativeErrorMessage(error));
  } finally {
    if (button) button.disabled = false;
    void refreshLinkStatus();
  }
}

// Slice 6: subtitle tracks the engine surfaced for the first variant
// (they ride on every variant). One row per language with its own
// Download button — the format is what the source carries.
function renderSubtitleRows(list, variants) {
  const subtitles = variants?.[0]?.subtitles || [];
  if (!subtitles.length) return;
  list.append(el("div", "quality-sub-head", "Subtitles"));
  for (const subtitle of subtitles) {
    const row = el("div", "quality");
    row.append(el("strong", "", subtitle.name || subtitle.language || "Subtitles"));
    const download = el("button", "download-btn", "Download");
    download.addEventListener("click", async () => {
      download.disabled = true;
      await downloadSubtitle(subtitle);
      download.disabled = false;
    });
    row.append(download);
    list.append(row);
  }
}
async function downloadSubtitle(subtitle) {
  try {
    if (subtitle.format === "m3u8") {
      // X7: background waits 30 s for a native call; 45 s here.
      const result = await sendMessageTimeout({
        type: "NATIVE_REQUEST",
        action: "hls.subtitles.download",
        payload: { playlistUrl: subtitle.url, url: subtitle.url, filename: sanitizeSubtitleFilename((subtitle.language || "subtitles") + ".vtt"), referer: pageUrl }
      }, 45000);
      if (!result?.ok) throw new Error(result?.error || "Could not download subtitles.");
    } else {
      const result = await sendMessageTimeout({
        type: "BROWSER_DOWNLOAD",
        url: subtitle.url,
        filename: sanitizeSubtitleFilename((subtitle.language || "subtitles") + "." + (subtitle.format || "vtt"))
      }, 30000);
      if (!result?.ok) throw new Error(result?.error || "Could not download subtitles.");
    }
    showToast("Subtitles saved.");
  } catch (error) {
    showToast(nativeErrorMessage(error));
  }
}

// Slice 6: downloads intercepted while the desktop app was down are
// still waiting for the handoff — the popup says so instead of
// leaving the user wondering where the file went.
let pendingIntercepts = [];
function appendInterceptNote() {
  if (!pendingIntercepts.length) return;
  sourceList.append(el("div", "intercept-note",
    pendingIntercepts.length === 1
      ? "1 download is waiting for the desktop app."
      : pendingIntercepts.length + " downloads are waiting for the desktop app."));
}
// When the desktop app is not connected, the popup names the cause
// and offers a connect tap. The flag is set only after a ping proves
// the native host answers: if the ping fails (host not running or
// not registered), the button is re-enabled and the note stays, so
// the user can retry from here without reopening the popup.
function appendNativePermissionNote() {
  if (nativePermissionGranted) return;
  // m11: the ping has not answered in 5 s, but the background
  // waits 30 s, so the host may still answer. Say waiting, not
  // reconnecting, until the wait settles (notePingWaiting flips
  // it to reconnecting at 30 s).
  if (nativeWaiting) {
    const note = el("div", "intercept-note", "Waiting for the desktop app…");
    sourceList.append(note);
    return;
  }
  // M1: the note names the actual failure (nativeFailureCause,
  // from the X3 split) instead of "reconnecting" for every cause.
  // A host that was never registered cannot be fixed by retrying,
  // so not-found and forbidden point at Settings and offer only a
  // re-check after setup; died and timeout offer a retry. A
  // permission failure falls through to the permission note below:
  // the fix is a reload of the extension, and the button re-checks
  // after that.
  if (nativeReconnecting) {
    if (nativeFailureCause !== "permission") {
      const causeText = nativeFailureCause ? NATIVE_CONNECTION_MESSAGES[nativeFailureCause] : null;
      const note = el("div", "intercept-note", causeText || "ThunderLoad desktop app is not answering. Tap Retry if it doesn't connect in a few seconds.");
      const button = el("button", "primary primary-btn", nativeFailureCause === "not-found" || nativeFailureCause === "forbidden" ? "Check again" : "Retry connection");
      button.style.marginTop = "8px";
      button.addEventListener("click", async () => {
        button.disabled = true;
        await scanActiveTab();
      });
      note.append(button);
      sourceList.append(note);
      return;
    }
  }
  // No grant step here: nativeMessaging is a required permission,
  // so there is nothing to ask for. The button re-checks the
  // connection (scanActiveTab re-pings and re-renders); the note
  // clears on its own once the permission is back.
  const note = el("div", "intercept-note", NATIVE_CONNECTION_MESSAGES.permission);
  const button = el("button", "primary primary-btn", "Check again");
  button.style.marginTop = "8px";
  button.addEventListener("click", async () => {
    button.disabled = true;
    await scanActiveTab();
  });
  note.append(button);
  sourceList.append(note);
}
// H7: when host access was revoked, detection is silently dead —
// the notice names the cause and offers a re-enable tap. The request
// runs directly from this click handler first, so the user gesture
// survives; the background REQUEST_HOST_PERMISSION message is the
// fallback when the permissions API is unavailable here. Either way
// a denied/failed prompt leaves the notice up (with the manual path
// in the text) instead of erroring.
function appendHostPermissionNote() {
  if (hostPermissionGranted) return;
  const note = el("div", "intercept-note", "Site access is off — ThunderLoad can't see media on this page. Turn it back on in the browser's extension settings, or tap below.");
  const button = el("button", "secondary", "Enable site access");
  button.addEventListener("click", async () => {
    button.disabled = true;
    try {
      if (typeof api.permissions?.request === "function") {
        const granted = await api.permissions.request({ origins: ["<all_urls>"] });
        if (granted) { hostPermissionGranted = true; render(); return; }
      }
    } catch (_) { /* Fall through to the background path. */ }
    try {
      // X7: a permission prompt waits on the user, so this race
      // is long; it only fires when the background itself never
      // answers.
      const result = await sendMessageTimeout({ type: "REQUEST_HOST_PERMISSION" }, 120000);
      hostPermissionGranted = result?.granted === true;
    } catch (_) { /* Stays revoked; the notice remains. */ }
    button.disabled = false;
    render();
  });
  note.append(button);
  sourceList.append(note);
}
function appendTruncatedNote() {
  if (!sourcesTruncated || !sources.length) return;
  sourceList.append(el("div", "truncated-note",
    "Showing the first " + sources.length + " of more media on this page."));
}
// 1b M-A1: a failed download stays visible (label, plus the raw
// detail on its own line) until another download completes. A
// toast alone vanished after 4.2 s and left no trace of the cause.
function appendDownloadErrorNote() {
  if (!lastDownloadError) return;
  sourceList.append(el("div", "ytdlp-note", "Download failed: " + lastDownloadError));
  if (lastDownloadDetail) sourceList.append(el("div", "ytdlp-note", lastDownloadDetail));
}
// m4/m5/m13: a browser-fallback outcome from an earlier open (the
// intercept queue, the context menu, or a panel download) stays
// visible like a download failure instead of vanishing with the
// toast that reported it at the time.
function appendFallbackNote() {
  if (!lastFallbackNotice) return;
  sourceList.append(el("div", "ytdlp-note", lastFallbackNotice));
}
function otherLabel(source) {
  const name = filenameFromUrl(source.url, "");
  if (name) return name;
  try { return new URL(source.url).hostname; } catch (_) { return source.kind || "Media"; }
}
function renderQualityRows(list, variants, source) {
  list.replaceChildren();
  if (!variants.length) {
    list.append(el("div", "quality-empty", "No downloadable qualities are exposed."));
    return;
  }
  for (const variant of variants) {
    const row = el("div", "quality");
    row.append(el("strong", "", qualityLabel(variant)));
    const sizeLabel = variantSizeLabel(variant);
    if (sizeLabel) row.append(el("span", "quality-size", sizeLabel));
    const download = el("button", "download-btn", "Download");
    download.addEventListener("click", async () => {
      download.disabled = true;
      try {
        const result = await startVariant(variant, source, variant.kind === "hls" ? "video.download" : variant.kind === "dash" ? "dash.download" : "download.start");
        showToast(result.message || "Download started in ThunderLoad.");
      } catch (error) { showToast(nativeErrorMessage(error)); }
      finally { download.disabled = false; }
    });
    row.append(download);
    list.append(row);
  }
  renderSubtitleRows(list, variants);
}
function renderOtherMedia(others) {
  if (!others.length) return null;
  const details = el("details", "other-media");
  details.append(el("summary", "", "Other media on this page (" + others.length + ")"));
  const list = el("div", "other-list");
  for (const source of others) {
    const row = el("div", "other-row");
    row.append(el("span", "other-label", otherLabel(source)));
    const download = el("button", "download-btn", "Download");
    download.addEventListener("click", async () => {
      download.disabled = true;
      const result = await downloadOne(source);
      showToast(result?.ok ? (result.message || "Download started.") : (result?.error || "Could not start this download."));
      download.disabled = false;
    });
    row.append(download);
    list.append(row);
  }
  details.append(list);
  return details;
}
function render() {
  // A bulk run owns the Rescan button: a mid-run render (a download
  // event, a settled ping) rebuilds the list but must not re-enable
  // it — only downloadAll() re-enables it, when the run ends. This
  // only ever disables; scanActiveTab still owns re-enabling after
  // a scan, so a render during a scan leaves that alone.
  if (bulkRunning) rescanBtn.disabled = true;
  sourceList.replaceChildren();
  appendNativePermissionNote();
  appendHostPermissionNote();
  appendDownloadErrorNote();
  appendFallbackNote();
  // M-31: the inspected quality list belongs to the primary source
  // it was inspected from. A re-render must not wipe it: a download
  // completing or erroring, a late ping success, or a host-permission
  // re-check re-renders with the same source objects, so the list
  // stays. Only a different primary source drops it — a new tab/URL
  // or a Rescan hands render fresh source objects — and
  // scanActiveTab re-inspects right after that render, so the card
  // never keeps a stale list from a different video.
  const isYtDlpCard = ytdlpInspecting || ytdlpVariants !== null || ytdlpToolsMissing || ytdlpInspectError;
  const nextPrimary = !isYtDlpCard && sources.length
    ? (sources.find((source) => source.kind === "DASH manifest" || source.kind === "HLS playlist") || sources[0])
    : null;
  if (nextPrimary !== primarySource) primaryVariants = null;
  primarySource = nextPrimary;
  // Slice 3: a yt-dlp page gets the yt-dlp card as its primary —
  // loading, consent, or formats — with the sniffed sources below
  // it (already suppressed by the background when formats exist;
  // the sniffed manifest stays as the fallback when they do not).
  if (isYtDlpCard) {
    renderYtDlpCard();
    appendDownloadAllButton();
    const others = sources.filter((source) => source !== primarySource);
    const otherSection = renderOtherMedia(others);
    if (otherSection) sourceList.append(otherSection);
    appendInterceptNote();
    appendTruncatedNote();
    return;
  }
  if (!sources.length) {
    sourceList.append(el("div", "empty", "No media found on this page."));
    appendInterceptNote();
    return;
  }
  const others = sources.filter((source) => source !== primarySource);
  const card = el("section", "primary-card");
  const primaryBtn = el("button", "primary primary-btn", "Download this video");
  primaryBtn.addEventListener("click", () => downloadPrimary(primaryBtn));
  card.append(primaryBtn);
  if (primarySource.kind === "DASH manifest" || primarySource.kind === "HLS playlist") {
    const list = el("div", "quality-list");
    list.append(el("div", "quality-empty", "Checking qualities…"));
    card.append(list);
  }
  sourceList.append(card);
  // M-31: the card above is rebuilt from scratch on every render,
  // so a preserved list must be painted back into it — otherwise
  // the rebuild shows "Checking qualities…" forever. null still
  // means no inspect has returned yet, so the placeholder stays
  // until autoInspectPrimary fills it in.
  if (primaryVariants) updatePrimaryCard();
  appendDownloadAllButton();
  const otherSection = renderOtherMedia(others);
  if (otherSection) sourceList.append(otherSection);
  appendInterceptNote();
  appendTruncatedNote();
}
function renderYtDlpCard() {
  const card = el("section", "primary-card");
  if (ytdlpInspecting) {
    card.append(el("div", "quality-empty", "Getting formats…"));
    sourceList.append(card);
    return;
  }
  if (ytdlpToolsMissing) {
    const name = ytdlpToolsMissing === "deno" ? "Deno" : "yt-dlp";
    card.append(el("div", "ytdlp-note", name + " is not installed yet. Download it to get formats from this page."));
    card.append(ytdlpToolDownloadButton(ytdlpToolsMissing, () => { void inspectYtDlpPage(); }));
    sourceList.append(card);
    return;
  }
  // PR 2: the inspect failed and the generic fallback found nothing
  // either. Keep the host's error text on the card instead of the
  // generic "No downloadable formats" line. X4: the raw detail
  // rides under the label on its own line, so a TLS, DNS, or 429
  // failure does not read the same as any other failure.
  if (ytdlpInspectError) {
    card.append(el("div", "ytdlp-note", ytdlpInspectError));
    if (ytdlpInspectDetail) card.append(el("div", "ytdlp-note", ytdlpInspectDetail));
    sourceList.append(card);
    return;
  }
  if (!ytdlpVariants?.length) {
    card.append(el("div", "quality-empty", "No downloadable formats found for this page."));
    sourceList.append(card);
    return;
  }
  const primaryBtn = el("button", "primary primary-btn", "Download this video · " + qualityLabel(ytdlpVariants[0]));
  primaryBtn.addEventListener("click", async () => {
    primaryBtn.disabled = true;
    // m2: same status treatment as downloadPrimary. The yt-dlp
    // download can take seconds to start, so the button says so
    // while it runs instead of sitting disabled with a stale label.
    const originalText = primaryBtn.textContent;
    primaryBtn.textContent = "Starting download…";
    try {
      const result = await startYtDlpVariant(ytdlpVariants[0]);
      showToast(result.message || "Download started in ThunderLoad.");
    } catch (error) { showToast(nativeErrorMessage(error)); }
    finally { primaryBtn.textContent = originalText; primaryBtn.disabled = false; }
  });
  card.append(primaryBtn);
  const list = el("div", "quality-list");
  renderYtDlpQualityRows(list, ytdlpVariants);
  card.append(list);
  if (ytdlpGeneric) {
    card.append(el("div", "ytdlp-note", "Generic formats from the page itself, not the video service."));
  }
  if (ytdlpDenoMissing) {
    card.append(el("div", "ytdlp-note", "Deno is not installed — YouTube shows fewer formats without it."));
    card.append(ytdlpToolDownloadButton("deno", () => { ytdlpDenoMissing = false; render(); }));
  }
  sourceList.append(card);
}
function renderYtDlpQualityRows(list, variants) {
  list.replaceChildren();
  for (const variant of variants) {
    const row = el("div", "quality");
    row.append(el("strong", "", qualityLabel(variant)));
    const sizeLabel = variantSizeLabel(variant);
    if (sizeLabel) row.append(el("span", "quality-size", sizeLabel));
    const download = el("button", "download-btn", "Download");
    download.addEventListener("click", async () => {
      download.disabled = true;
      try {
        const result = await startYtDlpVariant(variant);
        showToast(result.message || "Download started in ThunderLoad.");
      } catch (error) { showToast(nativeErrorMessage(error)); }
      finally { download.disabled = false; }
    });
    row.append(download);
    list.append(row);
  }
  renderSubtitleRows(list, variants);
}
// One named tool-download button (consent + progress, FINAL
// requirement): the button names the tool ("Download yt-dlp" /
// "Download Deno"), the progress line names it too ("yt-dlp download
// ho raha hai — 45%") — never a generic label
// anywhere. The tap itself is the consent: nothing is fetched until
// the user presses this button. The manual link is only the backup.
function ytdlpToolDownloadButton(tool, onDone) {
  const toolId = normalizeMissingTool(tool) || "ytdlp";
  const wrap = el("div", "ytdlp-consent");
  const name = toolId === "deno" ? "Deno" : "yt-dlp";
  const button = el("button", "secondary-btn", "Download " + name);
  const progress = el("div", "ytdlp-progress" + (ytdlpToolProgressText ? "" : " hidden"), ytdlpToolProgressText);
  const manual = el("button", "ytdlp-manual", "or download it yourself");
  button.addEventListener("click", async () => {
    button.disabled = true;
    try {
      // X7: background waits 600 s for a tool download; 630 s here.
      const result = await sendMessageTimeout({ type: "YTDLP_ENSURE_TOOL", tool: toolId }, 630000);
      if (!result?.ok) throw new Error(result?.error || "Download failed.");
      if (typeof onDone === "function") onDone();
    } catch (error) {
      showToast(nativeErrorMessage(error));
      button.disabled = false;
    }
  });
  manual.addEventListener("click", () => {
    api.runtime.sendMessage({ type: "YTDLP_OPEN_MANUAL_PAGE", tool: toolId }).catch(() => {});
  });
  wrap.append(button, progress, manual);
  return wrap;
}
async function startYtDlpVariant(variant) {
  // The engine's formatSelector already carries the fallback chain
  // (picked format / same height / best), the one-click "Download
  // this video" button uses the same chain as the desktop Inspect
  // path, so a probed format that vanishes on the download run
  // degrades instead of failing. Older variants without it fall
  // back to the plain representationId+audio build.
  const formatSelector = variant.formatSelector
    || (variant.audioRepresentationId
      ? variant.representationId + "+" + variant.audioRepresentationId
      : variant.representationId);
  const filename = ytdlpTitle ? ytdlpTitle + ".mp4" : "video.mp4";
  // X7: background waits 30 s for the start call; 120 s here
  // because a first download may pair first (Allow prompt, 60 s).
  const result = await sendMessageTimeout({ type: "YTDLP_DOWNLOAD", pageUrl, formatSelector, filename }, 120000);
  if (!result?.ok) throw new Error(nativeErrorMessage(result?.error || "Could not start this download."));
  return { ok: true, message: result.message || "Download started in ThunderLoad." };
}
async function inspectYtDlpPage() {
  ytdlpInspecting = true;
  ytdlpInspectError = null;
  ytdlpInspectDetail = null;
  try {
    // X7: background waits 90 s for a yt-dlp inspect; 100 s here.
    const result = await sendMessageTimeout({ type: "YTDLP_INSPECT", pageUrl, tabId: activeTabId }, 100000);
    if (!result?.ok) {
      ytdlpToolsMissing = normalizeMissingTool(result?.toolsMissing);
      // PR 2: keep the host's error text for the card instead of a
      // toast that vanishes while the card says something else.
      // X3: the error is mapped to its cause here (the background
      // maps it too; double-mapping is a no-op). X4: the detail
      // rides alongside it for the card.
      if (!ytdlpToolsMissing) {
        ytdlpInspectError = nativeErrorMessage(result?.error || "Could not inspect this page.");
        ytdlpInspectDetail = result?.detail || null;
      }
      ytdlpVariants = null;
      ytdlpGeneric = false;
      // Slice 6 fix (MINOR 1): the normal inspect found nothing
      // usable — try the GenericIE fallback. toolsMissing is the
      // exception: generic needs the same yt-dlp binary, so it
      // cannot run either.
      if (!ytdlpToolsMissing) void inspectGenericPage(++genericInspectRun);
    } else {
      const variants = (result.variants || []).filter((item) => item?.downloadable && item?.url);
      variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
      ytdlpVariants = variants;
      ytdlpTitle = result.title || "";
      ytdlpToolsMissing = null;
      ytdlpInspectError = null;
      ytdlpInspectDetail = null;
      ytdlpGeneric = false;
      if (!variants.length) void inspectGenericPage(++genericInspectRun);
      else void checkYtDlpDeno();
    }
  } catch (error) {
    // PR 2: same persistent treatment for a thrown inspect failure.
    ytdlpInspectError = nativeErrorMessage(error);
    ytdlpInspectDetail = null;
    ytdlpVariants = null;
    ytdlpGeneric = false;
    // A failed inspect is not the end — try the GenericIE fallback.
    void inspectGenericPage(++genericInspectRun);
  } finally {
    ytdlpInspecting = false;
    render();
  }
}
async function checkYtDlpDeno() {
  try {
    // X7: background waits 30 s for a native call; 45 s here.
    const status = await sendMessageTimeout({ type: "YTDLP_TOOLS_STATUS" }, 45000);
    if (status?.ok && status.deno && status.deno.present === false) {
      ytdlpDenoMissing = true;
      render();
    }
  } catch (_) { /* Tools status is best-effort here. */ }
}
function updatePrimaryCard() {
  const card = sourceList.querySelector(".primary-card");
  if (!card || !primarySource) return;
  const button = card.querySelector(".primary-btn");
  const list = card.querySelector(".quality-list");
  if (button && primaryVariants?.length) button.textContent = "Download this video · " + qualityLabel(primaryVariants[0]);
  if (list) renderQualityRows(list, primaryVariants || [], primarySource);
}
async function downloadPrimary(button) {
  button.disabled = true;
  // m2: the primary download can take seconds (it re-inspects when
  // no variants are known yet). Say so on the button itself while
  // it runs, instead of leaving a disabled button with a stale
  // label and no feedback. The original label is restored after.
  const originalText = button.textContent;
  button.textContent = "Starting download…";
  try {
    let result;
    if (primaryVariants?.length) {
      const best = primaryVariants[0];
      const action = best.kind === "hls" ? "video.download" : best.kind === "dash" ? "dash.download" : "download.start";
      result = await startVariant(best, primarySource, action);
    } else {
      // No inspected variants (inspect failed, or a Direct media
      // primary): downloadOne inspects again and picks the best.
      result = await downloadOne(primarySource);
    }
    showToast(result?.ok ? (result.message || "Download started.") : (result?.error || "Could not start this download."));
  } catch (error) { showToast(nativeErrorMessage(error)); }
  finally { button.textContent = originalText; button.disabled = false; }
}
async function downloadOne(source) {
  // Single-item download core, shared by the primary button and the
  // other-media rows. Returns a result instead of touching the UI,
  // so the caller can summarize.
  //
  // M-28: every kind is inspected with video.inspect BEFORE anything
  // is downloaded. Previously only HLS/DASH rows were inspected and
  // a Direct-media row went straight to download.start, which
  // downloads the URL as-is (the host checks only http(s) and
  // reserves a path) — so a googlevideo segment row downloaded a
  // single audio/video chunk as "the video", the Fix 3 audio-only
  // bug. The inspect picks the best downloadable variant and this
  // function routes by its kind, exactly like the sniffed-manifest
  // branch always did: HLS to video.download, DASH to
  // dash.download, and download.start only for a variant the
  // inspect confirmed as a single file.
  //
  // The inspect alone does not prove a single file: a lone segment
  // answers the inspect's HEAD probe with video/mp4, so the engine
  // blesses it as a "direct" variant. A URL shaped like a segment
  // is therefore refused outright (isMediaSegmentUrl, mirroring the
  // background's googlevideo/fragment checks) instead of being
  // handed to download.start.
  //
  // Fail safe: an inspect failure, no downloadable variant, or a
  // segment-shaped URL returns a clear error and downloads nothing.
  // There is no browser-download path in this function and no
  // permission prompt on click: nativeMessaging is a required
  // permission, and a missing permission or a disconnected/erroring
  // host returns the clear "app not connected" error pointing at
  // the desktop app's Settings → Browser connection step.
  try {
    const inspected = await requestNative("video.inspect", { url: source.url, referer: pageUrl }, true);
    if (!inspected?.ok) throw new Error(nativeErrorMessage(inspected?.error || "Could not inspect this media source."));
    const variants = (inspected.data?.variants || []).filter((item) => item?.downloadable && item?.url);
    variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
    const selected = variants[0];
    if (!selected) throw new Error(inspected.data?.variants?.[0]?.note || "No downloadable quality is exposed.");
    const action = selected.kind === "hls" ? "video.download" : selected.kind === "dash" ? "dash.download" : "download.start";
    if (action === "download.start" && isMediaSegmentUrl(selected.url)) {
      throw new Error("This looks like a single chunk of a streamed video, not the whole file, so it was not downloaded.");
    }
    return await startVariant(selected, source, action);
  } catch (error) {
    return { ok: false, error: nativeErrorMessage(error) };
  }
}
// M-28: a URL shaped like one fragment of a streamed video, not a
// file of its own. Mirrors the background's checks: a googlevideo
// segment carries its media type in query params (mime=audio/mp4 vs
// mime=video/mp4, itag=140 for audio-only AAC), and other CDNs
// serve fragments as seg-3/chunk_12 paths or seq=/seg=/range=
// query params. The engine's inspect cannot make this call — the
// HEAD probe sees video/mp4 on a chunk too — so the popup makes it
// here, at the one place a lone segment could reach download.start.
function isMediaSegmentUrl(candidate) {
  try {
    const parsed = new URL(candidate);
    if (/\.googlevideo\.com$/i.test(parsed.hostname)) {
      const mime = parsed.searchParams.get("mime") || "";
      const itag = parsed.searchParams.get("itag") || "";
      if (mime || itag) {
        const mediaType = /^audio\//i.test(mime) ? "audio" : /^video\//i.test(mime) ? "video" : null;
        if (mediaType || /^\d+$/.test(itag)) return true;
      }
    }
    if (/(seg|segment|chunk|part)[-_ ]?\d+/i.test(parsed.pathname)) return true;
    if (/(?:^|[?&])(?:seq|seg|segment|chunk|part|range)=\d/i.test(parsed.search)) return true;
    return false;
  } catch (_) { return false; }
}
// M-10: one-click Download All. The items are exactly what the
// popup lists: the primary video's best variant plus every
// other-media row. Each item runs through its own existing per-row
// download function — downloadOne for a sniffed source (which
// inspects the source and picks its best variant, exactly like
// the primary button does when no variants are known yet) and
// startYtDlpVariant for the yt-dlp best format — so every gate
// that applies to a single click applies here too, per item. The
// scan-time gates (segment/manifest exclusion, single-file
// handling) apply by construction: only listed items are ever
// queued. Subtitles are not media items and are left out.
//
// The yt-dlp card and the sniffed rows can describe the same video:
// render() returns early in the yt-dlp branch without ever setting
// primarySource, so the old `item !== primarySource` filter
// excluded nothing and a sniffed row for the same video queued a
// second download of it. The background only suppresses googlevideo
// rows and YouTube DASH manifests when yt-dlp formats exist, and
// deliberately never suppresses rows for a generic-fallback result
// — so the dedupe has to happen here, in downloadAllItems.
let bulkRunning = false;
let bulkTotal = 0;
let bulkDone = 0;
let bulkFailed = 0;
function downloadAllItems() {
  const items = [];
  // A sniffed row for the same video is dropped on the only
  // identity both sides carry: the media URL. A yt-dlp variant's
  // `url` is the format's own URL (the manifest URL for an HLS/DASH
  // format, the direct file URL for a generic format) and a sniffed
  // row's `url` is the URL sniffing caught — equal URLs are the same
  // stream. A row whose URL is the page URL itself (a tab opened
  // straight on a media file) is the same video too. Neither side
  // carries any other shared identity (no page/master link on a
  // variant, no video id on a sniffed row), so a sniffed master
  // manifest whose URL yt-dlp never reports as a format URL — an
  // HLS master next to its rendition playlists — is not caught by
  // the URL dedupe; the kind check in the loop below covers it.
  let ytdlpUrls = null;
  if (ytdlpVariants?.length) {
    // Snapshot the best variant: the closure must not re-read the
    // module variable at run time, or a mid-run rescan replacing
    // ytdlpVariants would make it download a different format — or
    // throw on an undefined variant when the new list is empty.
    const bestYtDlp = ytdlpVariants[0];
    items.push({ label: ytdlpTitle || "This video", download: () => startYtDlpVariant(bestYtDlp) });
    ytdlpUrls = new Set(ytdlpVariants.map((variant) => variant.url).filter(Boolean));
  } else if (primarySource) {
    items.push({ label: otherLabel(primarySource), download: () => downloadOne(primarySource) });
  }
  for (const source of sources.filter((item) => item !== primarySource)) {
    if (ytdlpUrls && (ytdlpUrls.has(source.url) || source.url === pageUrl)) continue;
    // A manifest/playlist row is the same video the yt-dlp card
    // already represents: yt-dlp's format URLs are the rendition
    // playlist URLs, never the master manifest URL, so the exact-URL
    // dedupe above cannot catch the master row and Download All
    // would queue the video twice — once via the yt-dlp card, once
    // via downloadOne re-inspecting the master. Skip it here, in the
    // yt-dlp branch only: with no yt-dlp card the manifest row is
    // the only way to download that video, so it stays in the bulk
    // list. The row itself stays listed with its per-row button
    // working — only the bulk list skips it.
    //
    // Known limitation: on a page with a second, different video
    // whose manifest row is listed, Download All will not bulk-queue
    // that second video either — it stays available via its per-row
    // button. That is the accepted cost of this extension-only fix:
    // true manifest identity would need an engine field (the
    // manifest URL on the yt-dlp format) outside this fix's file
    // boundary. No directory-prefix or substring match is used here
    // for the same reason: a genuinely different video sharing a
    // CDN directory must never be silently skipped.
    if (ytdlpUrls && (source.kind === "HLS playlist" || source.kind === "DASH manifest")) continue;
    items.push({ label: otherLabel(source), download: () => downloadOne(source) });
  }
  return items;
}
// The Download All button: hidden when there is less than a list
// to download (one item already has its own button; zero items
// means nothing to download), disabled with a running count while
// a bulk download is in progress. render() rebuilds it from the
// bulk state, so a re-render mid-run (a download event, a settled
// ping) keeps the same label and disabled state.
function appendDownloadAllButton() {
  const items = downloadAllItems();
  if (items.length < 2) return;
  const button = el("button", "primary primary-btn",
    bulkRunning ? "Downloading all… " + bulkDone + "/" + bulkTotal : "Download all (" + items.length + ")");
  button.id = "downloadAllBtn";
  button.disabled = bulkRunning;
  button.addEventListener("click", () => { void downloadAll(); });
  sourceList.append(button);
}
function updateBulkButton() {
  const button = document.getElementById("downloadAllBtn");
  if (!button) return;
  button.disabled = true;
  button.textContent = "Downloading all… " + bulkDone + "/" + bulkTotal;
}
// Closing the popup mid-run abandons the rest of the run: this
// loop lives in the popup's own JS context, so items that have not
// started yet never start once the popup is gone, while downloads
// already started keep running in the desktop engine — the popup
// only starts them, it does not carry them. This cannot be fixed
// from the popup; a run that must survive the popup closing would
// have to live in the background worker instead.
async function downloadAll() {
  if (bulkRunning) return;
  const items = downloadAllItems();
  if (items.length < 2) return;
  bulkRunning = true;
  bulkTotal = items.length;
  bulkDone = 0;
  bulkFailed = 0;
  const failures = [];
  // A rescan mid-run replaces sources/ytdlpVariants while the loop
  // is still working through the list built at click time, so the
  // not-yet-started items would act on the new state. Rescan stays
  // disabled until the run ends; render() re-asserts this on every
  // mid-run rebuild, and the finally below re-enables it.
  rescanBtn.disabled = true;
  updateBulkButton();
  // One item at a time, in list order: the native host handles one
  // inspect + start per call, and a failure must not abort the
  // items after it.
  try {
    for (const item of items) {
      try {
        const result = await item.download();
        if (result?.ok === false) throw new Error(result?.error || "Could not start this download.");
      } catch (error) {
        bulkFailed++;
        failures.push(item.label + ": " + nativeErrorMessage(error));
      } finally {
        bulkDone++;
        updateBulkButton();
      }
    }
  } finally {
    bulkRunning = false;
    rescanBtn.disabled = false;
  }
  // A failure stays visible like a single download failure
  // (appendDownloadErrorNote) instead of vanishing with the toast;
  // a clean run clears any earlier failure note.
  if (failures.length) {
    lastDownloadError = "Download all: " + (bulkTotal - bulkFailed) + " of " + bulkTotal + " started.";
    lastDownloadDetail = failures.join(" · ");
  } else {
    lastDownloadError = null;
    lastDownloadDetail = null;
  }
  showToast(failures.length
    ? "Download all: " + (bulkTotal - bulkFailed) + " of " + bulkTotal + " started, " + bulkFailed + " failed."
    : "Download all: " + bulkTotal + " downloads started.");
  render();
}
async function startVariant(variant, source, action) {
  const filename = filenameFromUrl(source.url, "video");
  const result = await requestNative(action, {
    url: variant.url,
    // Slice 4: the master playlist URL, so the engine can re-resolve it
    // with the selected variant + audio instead of downloading the child
    // media playlist alone (which drops the audio track).
    masterUrl: source.url,
    referer: pageUrl,
    filename: variant.kind === "hls" || variant.kind === "dash" ? withExtension(filename, "mp4") : filename,
    representationId: variant.representationId,
    audioRepresentationId: variant.audioRepresentationId || "",
    // Slice 6: a live row records the stream as it arrives.
    live: !!(variant.isLive || variant.is_live)
  }, true);
  if (!result?.ok) throw new Error(nativeErrorMessage(result?.error || "Could not start the selected quality."));
  return { ok: true, message: "Downloading " + (variant.quality || "media") + " in ThunderLoad." };
}
async function autoInspectPrimary() {
  if (!primarySource) return;
  if (primarySource.kind !== "DASH manifest" && primarySource.kind !== "HLS playlist") return;
  const target = primarySource;
  try {
    // No prompt here: if the permission is missing, the inspect
    // fails quietly and the download shows the error instead.
    const inspected = await requestNative("video.inspect", { url: target.url, referer: pageUrl });
    if (primarySource !== target) return;
    if (!inspected?.ok) return;
    const variants = (inspected.data?.variants || []).filter((item) => item?.downloadable && item?.url);
    variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
    primaryVariants = variants;
    updatePrimaryCard();
  } catch (_) { /* Primary button falls back to downloadOne. */ }
}
async function scanActiveTab() {
  const run = ++scanRun;
  // PR 2: a fresh scan clears the previous inspect error; a new
  // failure sets it again from the fresh result.
  ytdlpInspectError = null;
  ytdlpInspectDetail = null;
  rescanBtn.disabled = true;
  sourceList.replaceChildren(el("div", "empty", "Scanning this tab…"));
  try {
    // ThunderLink first: when the app answers, its status line
    // is the truth and the native ping (and its note) would only
    // describe the fallback that is not in use.
    const link = await refreshLinkStatus();
    if (run !== scanRun) return;
    const linkAnswers = link && (link.state === "connected" || link.state === "pairing-needed" || link.state === "pairing");
    if (linkAnswers) {
      clearPingWaiting();
      nativePermissionGranted = true;
      nativeReconnecting = false;
      nativeFailureCause = null;
    } else {
    // The desktop connection is the permission AND a host that
    // answers: the permission alone does not prove the app is
    // reachable, so a failed ping keeps the note up and the user
    // can retry from it. (The host answers ping itself, so this
    // is a fast round-trip, not an engine inspect.)
    // Present-but-no-ping is the reconnecting state: the host may still be starting.
    // The scan below still runs; only the note changes.
    if (typeof api.permissions?.contains === "function") {
      try {
        nativePermissionGranted = await api.permissions.contains({ permissions: ["nativeMessaging"] });
      } catch (_) {}
    }
    if (nativePermissionGranted) {
      try {
        const ping = await pingNative();
        if (ping?.ok) { nativeReconnecting = false; nativeFailureCause = null; nativePingOk = true; }
        else if (ping?.timedOut) notePingWaiting();
        else { clearPingWaiting(); nativePermissionGranted = false; nativeReconnecting = true; nativeFailureCause = ping?.cause || null; }
      } catch (error) {
        clearPingWaiting();
        nativePermissionGranted = false;
        nativeReconnecting = true;
        nativeFailureCause = nativeConnectionCause(error?.message || "") || null;
      }
    } else {
      clearPingWaiting();
      nativeReconnecting = false;
      nativeFailureCause = null;
    }
    renderLinkStatus();
    }
    if (run !== scanRun) return;
    // X7: the scan injects a script, waits 250 ms, then pulls
    // results; 30 s bounds a scan whose background never answers.
    const result = await sendMessageTimeout({ type: "GET_ACTIVE_SOURCES" }, 30000);
    if (run !== scanRun) return;
    if (!result?.ok) throw new Error(result?.error || "Cannot scan this page");
    pageUrl = result.pageUrl || "";
    activeTabId = result.tabId ?? null;
    sources = result.sources || [];
    sourcesTruncated = result.truncated === true;
    // H7: undefined (an older background without the field) means
    // granted — only an explicit false counts as revoked.
    hostPermissionGranted = result.hostPermissionGranted !== false;
    // Slice 6: downloads intercepted while the desktop app was down.
    pendingIntercepts = Array.isArray(result.pendingIntercepts) ? result.pendingIntercepts : [];
    // m6: the stored failure/fallback from a previous open. A live
    // error already on screen wins over the stored one.
    const storedNotice = result.lastDownloadNotice || null;
    if (storedNotice?.kind === "download-error") {
      if (!lastDownloadError) {
        lastDownloadError = storedNotice.error || "Download failed.";
        lastDownloadDetail = storedNotice.detail || null;
      }
    } else if (storedNotice) {
      // N1: a fallback carries no tabId, so the background passes it
      // through for every tab. Match it against this tab first, or a
      // fallback recorded for a video on tab A would show in the
      // popup on tab B. The notice URL is the download URL, so it is
      // matched against this tab's page URL or its sources, not the
      // page URL alone. A notice with no URL still shows, as before.
      const noticeForThisTab = !storedNotice.url || storedNotice.url === pageUrl || sources.some((source) => source.url === storedNotice.url);
      if (noticeForThisTab && !lastFallbackNotice) lastFallbackNotice = storedNotice.ok ? (storedNotice.message || "Downloaded in the browser.") : ("Browser download failed: " + (storedNotice.error || "Unknown error."));
    }
    if (result.ytdlp) {
      // An inspect already ran for this tab (this popup session or
      // the cached background entry): show its formats, no re-spawn.
      ytdlpVariants = result.ytdlp.variants || [];
      ytdlpTitle = result.ytdlp.title || "";
      ytdlpInspecting = false;
      ytdlpToolsMissing = null;
      ytdlpGeneric = false;
      render();
      // Slice 6 fix (MINOR 1): a cached inspect that found nothing
      // usable is not the end — try the GenericIE fallback.
      if (!ytdlpVariants.length) void inspectGenericPage(++genericInspectRun);
      else void checkYtDlpDeno();
    } else if (isYtDlpPageUrl(pageUrl)) {
      // First open on a YouTube/social page: inspect it (loading
      // state first — inspect takes 2–10 s; the background cache
      // stops a re-open from re-spawning yt-dlp).
      ytdlpInspecting = true;
      ytdlpVariants = null;
      ytdlpGeneric = false;
      render();
      await inspectYtDlpPage();
    } else {
      ytdlpVariants = null;
      ytdlpGeneric = false;
      ytdlpInspecting = false;
      ytdlpToolsMissing = null;
      render();
      autoInspectPrimary();
      // Slice 6: GenericIE fallback — sniffing found nothing usable
      // for this page, so ask yt-dlp's generic extractor what the
      // page itself exposes. A stale result (user rescanned while
      // the inspect ran) is dropped by the run guard.
      if (!sources.length) void inspectGenericPage(++genericInspectRun);
    }
  } catch (error) {
    if (run !== scanRun) return;
    sources = []; sourcesTruncated = false; render();
    showToast(error.message || String(error));
  } finally {
    // A bulk run owns the Rescan button too: if one started while
    // this scan was in flight (a stale list re-rendered mid-scan
    // can show the Download All button), the scan ending must not
    // re-enable Rescan under it — downloadAll() re-enables it when
    // the run ends.
    if (run === scanRun) rescanBtn.disabled = bulkRunning;
  }
}
// Slice 6: the GenericIE fallback inspect for the popup. Runs only
// when the scan found nothing; the run guard drops results from a
// superseded scan.
let genericInspectRun = 0;
async function inspectGenericPage(run) {
  try {
    // X7: background waits 90 s for a yt-dlp inspect; 100 s here.
    const result = await sendMessageTimeout({ type: "YTDLP_INSPECT_GENERIC", pageUrl }, 100000);
    if (run !== genericInspectRun) return;
    if (!result?.ok) return;
    const variants = (result.variants || []).filter((item) => item?.downloadable && item?.url);
    if (!variants.length) return;
    variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
    ytdlpVariants = variants;
    ytdlpTitle = result.title || "";
    ytdlpToolsMissing = null;
    // PR 2: the generic fallback found formats, so the earlier
    // inspect error no longer applies.
    ytdlpInspectError = null;
    ytdlpInspectDetail = null;
    ytdlpGeneric = true;
    render();
  } catch (_) { /* A failed generic inspect leaves the empty state. */ }
}
async function loadInterceptToggle() {
  // M12: no flicker. The toggle ships hidden + disabled with NO
  // hardcoded checked state (popup.html) and is only revealed once
  // the stored value is applied below — the user never sees it flip
  // from the hardcoded `checked` to the stored false. An inline
  // script in popup.html could not do this instead: MV3 extension
  // pages block inline scripts under the default CSP, so
  // hide-until-loaded from the external script is the correct fix.
  // The unhide runs on every path (including the catch), so a
  // storage failure can never leave the toggle hidden forever.
  try {
    const stored = await api.storage.local.get({ [INTERCEPT_SETTING_KEY]: true });
    interceptToggle.checked = stored?.[INTERCEPT_SETTING_KEY] !== false;
  } catch (_) { interceptToggle.checked = true; }
  interceptToggle.disabled = false;
  if (interceptRow) interceptRow.hidden = false;
}
rescanBtn.addEventListener("click", scanActiveTab);
interceptToggle.addEventListener("change", () => {
  // Mirror loadInterceptToggle's guard (:248): evaluating
  // api.storage.local throws a synchronous TypeError when the
  // storage API is unavailable, and .catch only handles the
  // promise — so the access itself must be guarded.
  try { api.storage?.local?.set({ [INTERCEPT_SETTING_KEY]: interceptToggle.checked })?.catch(() => {}); }
  catch (_) { /* Storage unavailable; the toggle still applies to this session. */ }
});
api.runtime.onMessage.addListener((message) => {
  if (message?.type === "NATIVE_EVENT") {
    const event = message.event;
    if (event?.event === "download.complete") {
      lastDownloadError = null;
      lastDownloadDetail = null;
      lastFallbackNotice = null;
      showToast("Download complete: " + event.path);
      render();
    }
    if (event?.event === "download.error") {
      // 1b M-A1: keep the label and the detail on the popup, not
      // just in the toast. The host sends the detail beside the
      // label for direct, HLS, DASH and yt-dlp job failures.
      lastDownloadError = event.error || "Download failed.";
      lastDownloadDetail = event.detail || null;
      showToast("Download failed: " + event.error);
      render();
    }
    // Group 5: a host reply with no matching request (a malformed
    // frame answered as id "unknown") is broadcast when nothing is
    // waiting for it. Show it instead of dropping it silently.
    if (event?.ok === false && typeof event?.error === "string") {
      showToast(event.error);
    }
    // Slice 3: tool-download progress — the line names the tool.
    if (event?.event === "ytdlp.tool_progress") {
      const tool = event.tool === "deno" ? "Deno" : "yt-dlp";
      ytdlpToolProgressText = tool + " download ho raha hai"
        + (typeof event.percent === "number" ? " — " + Math.round(event.percent) + "%" : "…");
      for (const node of sourceList.querySelectorAll(".ytdlp-progress")) {
        node.textContent = ytdlpToolProgressText;
        node.classList.remove("hidden");
      }
    }
  }
  if (message?.type === "LINK_STATUS_CHANGED" || message?.type === "LINK_JOBS") {
    if (message.status) linkStatus = message.status;
    if (Array.isArray(message.jobs)) linkJobs = message.jobs;
    if (linkStatus?.state === "connected") linkPairError = null;
    renderLinkStatus();
    renderLinkJobs();
  }
  // The native host dying only matters when a native job died
  // with it; link downloads keep running in the app.
  if (message?.type === "NATIVE_DISCONNECTED" && message.hasNativeJobs) showToast("Engine disconnected");
  if (message?.type === "CONTEXT_DOWNLOAD_RESULT" && !message.result?.ok) showToast(message.result?.error || "Download failed");
});
loadInterceptToggle();
scanActiveTab();
