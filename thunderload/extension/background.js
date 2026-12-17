const api = globalThis.browser ?? chrome;
const HOST_NAME = "com.thunderload.host";
// ThunderLink (link.js): the direct connection to the desktop app
// on 127.0.0.1:47823. Chrome loads it with importScripts in the
// service worker; Firefox lists it as a background script before
// this file, so the namespace is already there. If the file is
// missing from a package the namespace stays null and every
// action keeps using the native host, exactly as before.
if (!globalThis.ThunderLink && typeof importScripts === "function") {
  try { importScripts("link.js"); } catch (_) { /* Native path only. */ }
}
const ThunderLink = globalThis.ThunderLink || null;
let nativePort = null;
// Whether the old native host answered recently, for the status
// line: app silent plus host answering is native-fallback, and
// the Open ThunderLoad button only shows when neither answers.
// Any ok reply from the host proves it; a disconnect clears it.
// nativeHostAnswering below refreshes it with a bounded ping
// when it is stale, cached so status checks and the open-app
// poll never turn into a ping storm.
let nativePingCache = { at: 0, ok: false };
let nativePingInFlight = null;
// nativeMessaging is a required permission (manifest.json), so a
// worker always starts with it granted: there is no worker that
// started before the permission was present, and no stale worker
// to reload. (Chrome snapshots runtime.connectNative at context
// creation, so such a worker could never gain the function, but
// that case cannot occur for a required permission.) If
// connectNative is still missing, the permission error below
// surfaces instead of a reload that could never help.
let nextRequestId = 1;
const pendingRequests = new Map();
// Timeout handle per pending requestNative call, so a response (or a
// port disconnect) can cancel the timer instead of letting it fire
// later against an already-resolved request.
const pendingRequestTimers = new Map();
// 2b: ids of requests whose caller already got a timeout answer.
// A late reply for one of these is dropped by the port listener
// instead of being broadcast as a NATIVE_EVENT. Bounded: once the
// set passes the cap the oldest id is dropped, so a host that
// never answers cannot grow it without bound.
const timedOutRequestIds = new Set();
const MAX_TIMED_OUT_IDS = 100;
function noteTimedOutRequest(id) {
  timedOutRequestIds.add(id);
  if (timedOutRequestIds.size > MAX_TIMED_OUT_IDS) {
    timedOutRequestIds.delete(timedOutRequestIds.values().next().value);
  }
}
const jobTabById = new Map();
// The URL the panel can match a stored failure against, per job.
// Set wherever jobTabById is set; cleared with it on terminal
// events, disconnect and tab close.
const jobUrlById = new Map();
// Which transport started each tracked job ("link" or "native").
// The panel only offers pause/cancel for link jobs (the native
// host has no control action), and a native host death must not
// error a link job that is still downloading in the app.
const jobPathById = new Map();
const sourcesByTab = new Map();
const truncatedByTab = new Map();
const MAX_SOURCES_PER_TAB = 100;

// Slice 3: yt-dlp routing for YouTube/social pages (option b —
// neither tool is bundled; both download on first use from Settings).
// The extension never downloads YouTube itself: it sends the PAGE URL
// to the native host, which runs yt-dlp and returns formats. The
// per-page cache stops a panel re-open from re-spawning yt-dlp
// (inspect takes 2–10 s); ytdlpByTab remembers which tab an inspect
// belongs to so GET_ACTIVE_SOURCES can suppress the raw googlevideo
// rows once yt-dlp formats exist.
const YTDLP_HOSTS = ["youtube.com", "youtu.be", "instagram.com", "tiktok.com", "twitter.com", "x.com", "facebook.com", "fb.watch", "reddit.com", "twitch.tv", "vimeo.com"];
const YTDLP_CACHE_TTL_MS = 5 * 60 * 1000;
const YTDLP_CACHE_MAX = 50;
const ytdlpCache = new Map();
const ytdlpByTab = new Map();
// The cache is bounded: stale entries are dropped and the oldest
// entries are evicted past the cap, on every write. A hit-only check
// would let dead entries pile up forever in a long-lived worker.
function pruneYtdlpCache() {
  const now = Date.now();
  for (const [key, entry] of ytdlpCache) {
    if (now - entry.at >= YTDLP_CACHE_TTL_MS) ytdlpCache.delete(key);
  }
  while (ytdlpCache.size > YTDLP_CACHE_MAX) {
    const oldest = ytdlpCache.keys().next().value;
    if (oldest === undefined) break;
    ytdlpCache.delete(oldest);
  }
}
function isYtDlpPageUrl(url) {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return YTDLP_HOSTS.some((listed) => host === listed || host.endsWith("." + listed));
  } catch (_) { return false; }
}
function isGoogleVideoRow(item) {
  try { return /\.googlevideo\.com$/i.test(new URL(item?.url || "").hostname); } catch (_) { return false; }
}
const YTDLP_RELEASE_PAGES = {
  ytdlp: "https://github.com/yt-dlp/yt-dlp/releases/tag/2026.10.26",
  deno: "https://github.com/denoland/deno/releases/tag/v2.9.8"
};
function normalizeMissingTool(missing) {
  if (Array.isArray(missing)) return typeof missing[0] === "string" && missing[0] ? missing[0] : null;
  return typeof missing === "string" && missing ? missing : null;
}
async function getActiveTab() {
  try {
    const [tab] = await api.tabs.query({ active: true, currentWindow: true });
    return tab || null;
  } catch (_) {
    return null;
  }
}

// Fix 3: the ThunderLoad app / native host is required for Direct
// media. A googlevideo segment downloaded by the browser is one
// audio/video chunk, not the video, so there is no silent browser
// fallback any more: a missing permission or a disconnected host
// surfaces this error instead, pointing at the desktop app's
// Settings → Browser connection step (the setup steps themselves
// live in the desktop app, not here).
// X3: one "not connected" string used to cover five unrelated
// causes (permission gate, host not found, forbidden extension ID,
// host died, timeout), so the user could not tell which one had
// happened. Each cause gets its own plain, actionable message.
// The messages name the cause and the next step, nothing else.
const NATIVE_NOT_CONNECTED_ERROR = "ThunderLoad app is not connected. Open the ThunderLoad desktop app, go to Settings → Browser connection, and choose Connect browser, then try again.";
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
  return /permission has not been granted|disconnected|timed out|native messaging host not found|no such native application|forbidden|native host has exited/i.test(String(message || ""));
}
function nativeErrorMessage(message) {
  const text = String(message || "");
  const cause = nativeConnectionCause(text);
  if (cause) return NATIVE_CONNECTION_MESSAGES[cause];
  return isNativeConnectionError(text) ? NATIVE_NOT_CONNECTED_ERROR : text;
}

// PR 2 fallback, shared sentence: every browser-fallback outcome
// (panel, intercept queue, context menu) reports this same line,
// so the user always knows the file came from the browser, not the
// engine, and what to do about it.
const BROWSER_FALLBACK_MESSAGE = "Downloaded in the browser. Connect the desktop app for engine downloads.";

async function browserDownload(url, filename) {
  const options = { url, filename: filename || undefined, saveAs: false, conflictAction: "uniquify" };
  try {
    if (globalThis.browser && typeof globalThis.browser.downloads?.download === "function") {
      const downloadId = await globalThis.browser.downloads.download(options);
      return { ok: true, browserDownloadId: downloadId };
    }
    const downloadId = await new Promise((resolve, reject) => {
      api.downloads.download(options, (id) => {
        const error = api.runtime.lastError;
        if (error) reject(new Error(error.message));
        else resolve(id);
      });
    });
    return { ok: true, browserDownloadId: downloadId };
  } catch (error) {
    return { ok: false, error: error?.message || String(error) };
  }
}
// Slice 3 (PR-3): the Firefox intercept gate needs the permission
// state synchronously, but permissions.contains() is async — so the
// background keeps a cache. It is NEVER seeded true: a stale-true
// cache would cancel downloads if the permission were absent,
// and a stale-false one under-intercepts. It starts false, is
// filled at startup, is refreshed on every hasNativePermission()
// call, and is kept fresh by the permission-change listeners below.
let nativePermissionKnown = false;
async function hasNativePermission() {
  try {
    const granted = await api.permissions.contains({ permissions: ["nativeMessaging"] });
    nativePermissionKnown = !!granted;
    return nativePermissionKnown;
  } catch (_) {
    nativePermissionKnown = typeof api.runtime?.connectNative === "function";
    return nativePermissionKnown;
  }
}
void hasNativePermission();
if (typeof api.permissions?.onAdded?.addListener === "function") {
  api.permissions.onAdded.addListener(() => { void hasNativePermission(); });
}
if (typeof api.permissions?.onRemoved?.addListener === "function") {
  api.permissions.onRemoved.addListener(() => { void hasNativePermission(); });
}
// H7: Firefox MV3 <all_urls> host access is granted at install (FF
// >=127) but the user can revoke it with one click in about:addons,
// after which content-script injection and webRequest observation
// silently stop — no error surfaces anywhere, and there is no
// permissions event the popup could rely on. So the background
// carries the hostPermissionGranted field on GET_ACTIVE_SOURCES,
// which the popup reads on every open, and also answers the
// standalone GET_HOST_PERMISSION_STATUS check for any caller that
// needs the status without a source scan; REQUEST_HOST_PERMISSION
// re-prompts when revoked. A missing permissions API or a thrown check fails OPEN
// (assumes granted) so a browser quirk can never cry wolf; only an
// explicit `false` from contains() counts as revoked.
const HOST_ORIGINS = ["<all_urls>"];
async function hasHostPermission() {
  try {
    if (typeof api.permissions?.contains !== "function") return true;
    return await api.permissions.contains({ origins: HOST_ORIGINS });
  } catch (_) { return true; }
}
// One job event from either transport, in the native host's
// shape ({ event: "download.progress", jobId, progress }). The
// native port forwards everything the host sends; the link event
// stream forwards only jobs this extension started, so a download
// started in the desktop app never toasts or records a failure
// here as if the browser had started it.
function handleEngineEvent(message) {
  // m6: a download failure is recorded even when nobody is
  // listening, so the popup/panel can show it on a later open.
  if (message?.event === "download.error") {
    recordDownloadNotice({ kind: "download-error", jobId: message.jobId || null, tabId: jobTabById.get(message.jobId) ?? null, url: jobUrlById.get(message.jobId) || null, error: message.error || "Download failed.", detail: message.detail || null });
  }
  if (message?.event === "download.complete" && message?.jobId) void clearDownloadNoticeForJob(message.jobId);
  api.runtime.sendMessage({ type: "NATIVE_EVENT", event: message }).catch(() => {});
  // F3: intercept and context-menu downloads are tracked by URL
  // only (no tab to forward to), so the terminal cleanup must
  // cover a job that is in jobUrlById but not jobTabById, or the
  // URL entry leaks and a later failure keeps attributing to it.
  if (message?.jobId && (jobTabById.has(message.jobId) || jobUrlById.has(message.jobId))) {
    const tabId = jobTabById.get(message.jobId);
    if (typeof tabId === "number") api.tabs?.sendMessage?.(tabId, { type: "NATIVE_EVENT", event: message })?.catch?.(() => {});
    if (message.event === "download.complete" || message.event === "download.error" || message.event === "download.cancelled") {
      jobTabById.delete(message.jobId);
      jobUrlById.delete(message.jobId);
      jobPathById.delete(message.jobId);
    }
  }
  if (message?.event === "ytdlp.tool_progress" && typeof api.tabs?.query === "function") {
    api.tabs.query({ active: true }).then((tabs) => {
      for (const tab of tabs || []) {
        if (typeof tab?.id === "number") {
          api.tabs?.sendMessage?.(tab.id, { type: "NATIVE_EVENT", event: message })?.catch?.(() => {});
        }
      }
    }).catch(() => {});
  }
}

function ensureNativePort() {
  if (nativePort) return nativePort;
  // Chrome only exposes runtime.connectNative while the required
  // nativeMessaging permission is present; without it the function
  // is undefined and calling it throws a raw TypeError ("... is not
  // a function") that would reach the user as a toast. Check first
  // and fail with the clean permission error instead — requestNative's
  // catch turns it into { ok: false, error }, and quickDownloadMedia
  // maps it to the "app is not connected" message. No reload here:
  // the permission is required, so a worker without it cannot exist
  // and a reload could never help.
  if (typeof api.runtime.connectNative !== "function") {
    throw new Error("Desktop-engine permission has not been granted");
  }
  nativePort = api.runtime.connectNative(HOST_NAME);
  nativePort.onMessage.addListener((message) => {
    if (message && message.id && timedOutRequestIds.has(message.id)) {
      // 2b: the caller already got its timeout answer and the
      // pending entry is gone, so this reply is late. Drop it
      // instead of broadcasting it as a NATIVE_EVENT.
      timedOutRequestIds.delete(message.id);
      return;
    }
    // M-32: a host reply with id "unknown" is NEVER resolved
    // against a pending request. The host sends it when a frame
    // it received was malformed (native-host reader), and the
    // frame carries no id, so the extension cannot tell which
    // request it belonged to. The old code resolved the oldest
    // pending request on the assumption that frames are processed
    // in order, but with two or more requests in flight (popup
    // scan + panel inspect + intercept retry routinely overlap)
    // the malformed frame may belong to a different request: the
    // wrong caller got the error and the real caller waited out
    // its full timeout. That holds with exactly one request
    // pending too: a request that already timed out may be the
    // malformed one, and its "unknown" reply may arrive after a
    // new request was posted, so even "only one pending" is a
    // guess, not an attribution. The frame is left unassigned on
    // purpose: it falls through below and is broadcast as a
    // NATIVE_EVENT, so the popup shows the host's own error, and
    // every pending request still resolves by its own id or its
    // own timeout. Failing every pending request would be wrong
    // as well: a malformed frame keeps the host stream in sync
    // and the host reads on, so the other in-flight replies still
    // arrive with their real ids; only a fatal frame error shuts
    // the host down, and that already rejects all pending via
    // onDisconnect. No new matching heuristic replaces the old
    // one — there is nothing in the frame to match on.
    if (message && message.id && pendingRequests.has(message.id)) {
      const resolve = pendingRequests.get(message.id);
      if (message.ok) nativePingCache = { at: Date.now(), ok: true };
      pendingRequests.delete(message.id);
      clearTimeout(pendingRequestTimers.get(message.id));
      pendingRequestTimers.delete(message.id);
      resolve(message);
      return;
    }
    handleEngineEvent(message);
  });
  nativePort.onDisconnect.addListener(() => {
    nativePort = null;
    nativePingCache = { at: 0, ok: false };
    const disconnectError = api.runtime.lastError?.message || "Native host disconnected";
    // Only native jobs die with the host. A link job keeps
    // downloading in the app, so it keeps its tracking entries
    // and its panel progress; erroring it here would report a
    // failure that never happened.
    const nativeJobIds = new Set(Array.from(jobPathById.entries()).filter(([, path]) => path !== "link").map(([jobId]) => jobId));
    // Jobs tracked before jobPathById existed in this worker's
    // life (none: every start records its path) would read as
    // native, which is the safe side for a host death.
    for (const jobId of jobUrlById.keys()) if (!jobPathById.has(jobId)) nativeJobIds.add(jobId);
    for (const [jobId, tabId] of jobTabById) {
      if (!nativeJobIds.has(jobId)) continue;
      api.tabs?.sendMessage?.(tabId, {
        type: "NATIVE_EVENT",
        event: { event: "download.error", jobId, error: disconnectError }
      })?.catch?.(() => {});
    }
    const nativeTabJobs = Array.from(jobTabById.keys()).filter((jobId) => nativeJobIds.has(jobId));
    const nativeUrlJobs = Array.from(jobUrlById.keys()).filter((jobId) => nativeJobIds.has(jobId));
    if (nativeTabJobs.length) {
      const firstJobId = nativeTabJobs[0];
      recordDownloadNotice({ kind: "download-error", jobId: firstJobId, tabId: jobTabById.get(firstJobId) ?? null, url: jobUrlById.get(firstJobId) || null, error: disconnectError, detail: null });
    } else if (nativeUrlJobs.length) {
      // N2: an intercept or context-menu job has no tab, so it is
      // tracked by URL only. Without this it was cleared below with
      // no notice, and a user whose intercepted download was in
      // flight when the host died saw nothing later. Same
      // first-job-only shape as above; the panel matches it by URL.
      const firstJobId = nativeUrlJobs[0];
      recordDownloadNotice({ kind: "download-error", jobId: firstJobId, tabId: null, url: jobUrlById.get(firstJobId) || null, error: disconnectError, detail: null });
    }
    for (const jobId of nativeJobIds) {
      jobTabById.delete(jobId);
      jobUrlById.delete(jobId);
      jobPathById.delete(jobId);
    }
    for (const [id, resolve] of pendingRequests) resolve({ id, ok: false, error: disconnectError });
    pendingRequests.clear();
    for (const timer of pendingRequestTimers.values()) clearTimeout(timer);
    pendingRequestTimers.clear();
    // When the direct link is connected the host death changes
    // nothing the user can see: downloads run in the app, and the
    // panel must not flip to a disconnected state. The popup
    // still hears it, with hasNativeJobs saying whether anything
    // it shows actually died.
    const linkConnected = linkStatusCache.state === "connected";
    api.runtime.sendMessage({ type: "NATIVE_DISCONNECTED", hasNativeJobs: nativeJobIds.size > 0 }).catch(() => {});
    // X6: runtime.sendMessage never reaches content scripts, so a
    // panel with an in-flight download would never learn the host
    // died. Tell every tab directly; content.js clears a
    // non-terminal panel download to a real error on this message.
    if (!linkConnected && typeof api.tabs?.query === "function") {
      api.tabs.query({}).then((tabs) => {
        for (const tab of tabs || []) {
          if (typeof tab?.id === "number") api.tabs?.sendMessage?.(tab.id, { type: "NATIVE_DISCONNECTED" })?.catch?.(() => {});
        }
      }).catch(() => {});
    }
  });
  // Slice 6: the port is back — retry any intercepted download that
  // was waiting for the desktop app.
  setTimeout(() => { flushInterceptQueue(); }, 0);
  return nativePort;
}
// M4: the timeout used to be armed only AFTER the two pre-flight
// awaits below (hasNativePermission, sessionForUrl), so a stall
// there left the caller hanging with no timer running at all. The
// timer is armed here, before any of that work starts, and the
// whole call races against it. The inner work still carries its
// own timer, which cleans up the pending request when it fires.
// 2b: the outer timeout used to only release the caller. The
// inner work kept running, posted to the host anyway, and left
// its pending request behind until the inner timer fired. The race
// now shares a cancellation flag with the work: the timeout marks
// the call cancelled and drops any pending request the work
// already posted (resolving it, so no promise is left unsettled),
// and the work checks the flag after each pre-flight await and
// never posts once cancelled. Two limits stay, by design. The host
// side of an already-posted request cannot be recalled, native
// messaging has no cancel, so its late reply is dropped by the
// port listener via timedOutRequestIds. And the pre-flight awaits
// themselves (permissions, cookies) take no AbortSignal, so the
// cancellation there is cooperative at the checkpoints. Either way
// the waiting caller is released by the race and no pending
// request or timer is left behind.
async function requestNative(action, payload = {}, timeoutMs = 30000) {
  const cancelState = { cancelled: false, requestId: null };
  let timer;
  const timeout = new Promise((resolve) => {
    timer = setTimeout(() => {
      cancelState.cancelled = true;
      if (cancelState.requestId) {
        const id = cancelState.requestId;
        if (pendingRequests.has(id)) {
          const resolvePending = pendingRequests.get(id);
          pendingRequests.delete(id);
          clearTimeout(pendingRequestTimers.get(id));
          pendingRequestTimers.delete(id);
          noteTimedOutRequest(id);
          resolvePending({ id, ok: false, error: "Native host timed out" });
        }
      }
      resolve({ ok: false, error: "Native host timed out" });
    }, timeoutMs);
  });
  try {
    return await Promise.race([requestNativeWork(action, payload, timeoutMs, cancelState), timeout])
      .catch((error) => ({ ok: false, error: error?.message || String(error) }));
  } finally {
    clearTimeout(timer);
  }
}
async function requestNativeWork(action, payload = {}, timeoutMs = 30000, cancelState = null) {
  if (!(await hasNativePermission())) return { ok: false, error: "Desktop-engine permission has not been granted" };
  if (cancelState?.cancelled) return { ok: false, error: "Native host timed out" };
  // Cookie/header handoff (Slice 6): a browser-started download carries
  // the session its own URL needs — the browser's cookies for that URL
  // only, plus the browser user-agent. The referer stays a top-level
  // payload field (the native host merges it into the bundle). The host
  // validates the bundle against the download URL and the engine
  // re-checks the origin on every request, so the session never leaves
  // the user's machine and is never sent to any other origin. Only the
  // six download/inspect actions get a session.
  if (["download.start", "video.download", "dash.download", "video.inspect", "ytdlp.inspect", "ytdlp.download", "hls.subtitles.download"].includes(action) && payload?.url) {
    payload = { ...payload, session: await sessionForUrl(payload.url) };
  }
  if (cancelState?.cancelled) return { ok: false, error: "Native host timed out" };
  return new Promise((resolve) => {
    const id = "ext-" + Date.now() + "-" + nextRequestId++;
    try {
      const port = ensureNativePort();
      pendingRequests.set(id, resolve);
      if (cancelState) cancelState.requestId = id;
      if (cancelState?.cancelled) {
        // The outer timeout fired while the port was being opened:
        // never post, drop the pending entry at once. No reply can
        // arrive for a message that was never sent.
        pendingRequests.delete(id);
        resolve({ id, ok: false, error: "Native host timed out" });
        return;
      }
      port.postMessage({ ...payload, id, action });
      // Slice 3: tool downloads (22 MB yt-dlp + 41 MB Deno) outlast
      // the 30 s default, so ensure_tool passes a 10-minute timeout.
      // The handle is stored so a response or disconnect clears it.
      const timer = setTimeout(() => {
        if (pendingRequests.has(id)) { pendingRequests.delete(id); pendingRequestTimers.delete(id); resolve({ id, ok: false, error: "Native host timed out" }); }
      }, timeoutMs);
      pendingRequestTimers.set(id, timer);
    } catch (error) {
      pendingRequests.delete(id);
      resolve({ id, ok: false, error: error?.message || String(error) });
    }
  });
}
// Builds the session handoff for one download URL: the browser's
// cookies for that URL only — `cookies.getAll({ url })` is URL-scoped,
// never a broad cookie read — plus the browser user-agent. A cookie
// whose name or value cannot appear in a Cookie header (control chars,
// `; , " \` or whitespace, per RFC 6265) is skipped, matching the
// engine's validation: a malformed cookie is dropped, never sent.
// Returns null when there is nothing to hand off (or the cookies
// permission is unavailable), so the download proceeds without a session.
async function sessionForUrl(url) {
  try {
    const cookies = await api.cookies.getAll({ url });
    const parts = [];
    for (const cookie of cookies || []) {
      if (!cookie?.name || !cookie.value) continue;
      if (/[\x00-\x1f\x7f;,\"\\\s]/.test(cookie.name) || /[\x00-\x1f\x7f;,\"\\\s]/.test(cookie.value)) continue;
      parts.push(cookie.name + "=" + cookie.value);
    }
    const userAgent = typeof navigator !== "undefined" && navigator.userAgent ? navigator.userAgent : null;
    if (!parts.length && !userAgent) return null;
    // The origin the cookies were captured for — the engine refuses
    // cookies without it (fail-closed), and only ever sends them to
    // requests on this exact origin.
    return { cookies: parts.length ? parts.join("; ") : null, userAgent, origin: new URL(url).origin };
  } catch (_) {
    return null;
  }
}
// ThunderLink routing. Every engine action (inspect, download)
// goes through requestEngine, which picks the transport per
// action: the direct link to the app when it answers its health
// check, the native host otherwise. The choice rules themselves
// live in link.js (choosePath) so they are unit tested; this
// section owns the state around them: the token, the health
// cache, the status the popup and panel show, the live job list,
// and the event stream.
//
// Pairing starts only from a user action (a Download tap, the
// Connect button). Automatic inspects and intercepted-download
// retries never pop the Allow dialog; without a token they keep
// using the native host, so the transition cannot regress a
// working setup before the first pairing.
const linkStorageFallback = new Map();
const linkStorage = {
  get: async (key) => {
    if (api.storage?.local) return api.storage.local.get(key);
    return { [key]: linkStorageFallback.get(key) };
  },
  set: async (object) => {
    if (api.storage?.local) return api.storage.local.set(object);
    for (const [key, value] of Object.entries(object)) linkStorageFallback.set(key, value);
  },
  remove: async (key) => {
    if (api.storage?.local) return api.storage.local.remove(key);
    linkStorageFallback.delete(key);
  }
};
async function linkBrowserLabel() {
  let isBrave = false;
  try {
    if (typeof navigator !== "undefined" && typeof navigator.brave?.isBrave === "function") {
      isBrave = await Promise.race([
        navigator.brave.isBrave(),
        new Promise((resolve) => setTimeout(() => resolve(false), 500))
      ]);
    }
  } catch (_) { /* The user agent still names most browsers. */ }
  const brands = typeof navigator !== "undefined" && Array.isArray(navigator.userAgentData?.brands)
    ? navigator.userAgentData.brands.map((brand) => brand.brand)
    : [];
  return ThunderLink.detectBrowserLabel({
    userAgent: typeof navigator !== "undefined" ? navigator.userAgent || "" : "",
    brands,
    isFirefox: typeof globalThis.browser?.runtime?.getBrowserInfo === "function",
    isBrave: !!isBrave
  });
}
let linkStatusCache = { state: "checking", path: "none", appVersion: "", text: ThunderLink ? ThunderLink.LINK_STATUS_TEXT.checking : "" };
let linkHealthCache = { at: 0, ok: false, version: "" };
let linkTokenKnown = false;
const linkJobsById = new Map();
const linkJobSamples = new Map();
let linkJobsBroadcastTimer = null;
let linkJobsRefreshTimer = null;
const linkClient = ThunderLink ? ThunderLink.createLinkClient({
  fetchFn: (...args) => fetch(...args),
  WebSocketCtor: typeof WebSocket === "function" ? WebSocket : null,
  storage: linkStorage,
  browserLabel: linkBrowserLabel,
  extensionVersion: () => {
    try { return api.runtime.getManifest?.().version || ""; } catch (_) { return ""; }
  },
  onEvent: (event) => handleLinkEvent(event),
  onResync: () => { void refreshLinkJobs(); },
  onAuthLost: () => {
    linkTokenKnown = false;
    linkJobsById.clear();
    void refreshLinkStatus({ force: true });
  },
  onSocketState: (connected) => {
    if (!connected) return;
    // The stream is up: fill any gap from while the worker was
    // asleep, and retry intercepted downloads that were waiting
    // for the app.
    void refreshLinkJobs();
    flushInterceptQueue();
  }
}) : null;

function linkJobsList() {
  // Bounded before it is broadcast or handed to the popup:
  // active jobs plus failures from the last day, capped, so a
  // long app history never rides every progress tick. The full
  // map stays here for event folding.
  return ThunderLink.visibleLinkJobs(Array.from(linkJobsById.values()), Date.now());
}
function broadcastLinkJobs() {
  if (linkJobsBroadcastTimer) return;
  linkJobsBroadcastTimer = setTimeout(() => {
    linkJobsBroadcastTimer = null;
    api.runtime.sendMessage({ type: "LINK_JOBS", jobs: linkJobsList(), status: linkStatusCache }).catch(() => {});
  }, 400);
}
function broadcastLinkStatus() {
  const message = { type: "LINK_STATUS_CHANGED", status: linkStatusCache, jobs: linkJobsList() };
  api.runtime.sendMessage(message).catch(() => {});
  // The panel lives in content scripts, which runtime.sendMessage
  // never reaches; tell every tab directly, the same way the
  // native disconnect broadcast does.
  if (typeof api.tabs?.query === "function") {
    api.tabs.query({}).then((tabs) => {
      for (const tab of tabs || []) {
        if (typeof tab?.id === "number") api.tabs?.sendMessage?.(tab.id, message)?.catch?.(() => {});
      }
    }).catch(() => {});
  }
}
async function refreshLinkHealth(force = false) {
  if (!linkClient) return { ok: false, version: "" };
  if (!force && Date.now() - linkHealthCache.at < 1500) return linkHealthCache;
  const health = await linkClient.health();
  linkHealthCache = { at: Date.now(), ok: health.ok, version: health.version || "" };
  return linkHealthCache;
}
// Whether the old native host is answering, from the cache
// above. A stale cache earns one bounded ping (2 s: a missing
// host disconnects at once, a present one answers fast, and a
// hung one must not stall the status line); concurrent callers
// share that ping, and the answer is cached for 5 s either
// way. So the 1 s open-app poll pings the host at most once
// per 5 s, and a panel that just opened learns native-fallback
// from the background instead of having to prove it itself
// before the Open button can stay hidden. The ping only reads:
// it never pairs and never starts a download.
async function nativeHostAnswering() {
  if (Date.now() - nativePingCache.at < 5000) return nativePingCache.ok;
  if (nativePingInFlight) return nativePingInFlight;
  nativePingInFlight = requestNative("ping", {}, 2000)
    .then((result) => {
      nativePingCache = { at: Date.now(), ok: !!result?.ok };
      return nativePingCache.ok;
    })
    .catch(() => {
      nativePingCache = { at: Date.now(), ok: false };
      return false;
    })
    .finally(() => { nativePingInFlight = null; });
  return nativePingInFlight;
}
// Recomputes the status the popup and panel show. When the app
// does not answer, the native host is asked (cached, above) so
// a working old connection reads as native-fallback here, in
// the one place both surfaces take their status from, instead
// of app-not-running until a surface proves it locally. That
// is also what lets the open-app poll stop on native-fallback:
// something is already answering, so there is nothing to open.
async function refreshLinkStatus({ force = false } = {}) {
  if (!linkClient) return linkStatusCache;
  const health = await refreshLinkHealth(force);
  const nativeOk = health.ok ? false : await nativeHostAnswering();
  const hasToken = await linkClient.hasToken();
  linkTokenKnown = hasToken;
  const next = ThunderLink.linkStatusFrom({
    healthOk: health.ok,
    hasToken,
    pairing: linkClient.isPairing(),
    nativeOk
  });
  const changed = next.state !== linkStatusCache.state || next.path !== linkStatusCache.path;
  linkStatusCache = { ...next, appVersion: health.version || "", text: ThunderLink.LINK_STATUS_TEXT[next.state] };
  if (linkStatusCache.state === "connected") void linkClient.connectEvents();
  if (changed) broadcastLinkStatus();
  return linkStatusCache;
}
async function refreshLinkJobs() {
  if (!linkClient || !(await linkClient.hasToken())) return;
  const result = await linkClient.listJobs();
  if (!result.ok) {
    if (result.cause === "unauthorized") void refreshLinkStatus({ force: true });
    return;
  }
  const seen = new Set();
  for (const job of result.jobs) {
    if (!job || typeof job.id !== "string") continue;
    seen.add(job.id);
    const previous = linkJobsById.get(job.id);
    linkJobsById.set(job.id, { ...job, speedBps: previous?.speedBps ?? null });
  }
  for (const jobId of Array.from(linkJobsById.keys())) {
    if (!seen.has(jobId)) { linkJobsById.delete(jobId); linkJobSamples.delete(jobId); }
  }
  broadcastLinkJobs();
}
function scheduleLinkJobsRefresh() {
  if (linkJobsRefreshTimer) return;
  linkJobsRefreshTimer = setTimeout(() => {
    linkJobsRefreshTimer = null;
    void refreshLinkJobs();
  }, 1000);
}
// One event off the link stream. The job list folds it in for the
// popup; the panel and the stored-notice logic only hear about
// jobs this extension started (tracked in jobTabById/jobUrlById),
// through the same handleEngineEvent the native port uses.
function handleLinkEvent(event) {
  if (!event?.jobId) return;
  if (event.event === "download.progress" && event.progress && typeof event.progress.downloaded === "number") {
    const now = Date.now();
    const previous = linkJobSamples.get(event.jobId);
    const speed = ThunderLink.speedFromSamples(previous, { downloaded: event.progress.downloaded, at: now });
    if (speed !== null) {
      event.progress.speedBps = speed;
      if (typeof event.progress.total === "number") {
        event.progress.etaSecs = speed > 0 ? Math.max(0, (event.progress.total - event.progress.downloaded) / speed) : null;
      }
      linkJobSamples.set(event.jobId, { downloaded: event.progress.downloaded, at: now });
    } else if (!previous) {
      linkJobSamples.set(event.jobId, { downloaded: event.progress.downloaded, at: now });
    }
  }
  const known = linkJobsById.get(event.jobId);
  if (known) {
    const updated = ThunderLink.applyEventToJob(known, event);
    updated.updatedAtMs = Date.now();
    if (typeof event.progress?.speedBps === "number") updated.speedBps = event.progress.speedBps;
    if (event.event !== "download.progress") updated.speedBps = null;
    linkJobsById.set(event.jobId, updated);
    broadcastLinkJobs();
  } else if (event.event === "download.progress") {
    // A job this worker has not listed yet (started in the app,
    // or before a worker restart): read the list to name it.
    scheduleLinkJobsRefresh();
  }
  if (event.event === "download.complete" || event.event === "download.error" || event.event === "download.cancelled") {
    linkJobSamples.delete(event.jobId);
    scheduleLinkJobsRefresh();
  }
  if (jobTabById.has(event.jobId) || jobUrlById.has(event.jobId)) handleEngineEvent(event);
}
// The Connect button and the pairing step inside a download.
// Broadcasts the waiting state first so the popup and panel can
// say "Check the ThunderLoad app and tap Allow" while the prompt
// is up, then the settled status either way.
async function pairLink() {
  if (!linkClient) return { ok: false, error: "The direct connection is unavailable in this build." };
  linkStatusCache = { state: "pairing", path: "link", appVersion: linkStatusCache.appVersion, text: ThunderLink.LINK_STATUS_TEXT.pairing };
  broadcastLinkStatus();
  const result = await linkClient.pair();
  linkHealthCache.at = 0;
  if (result.ok) {
    linkTokenKnown = true;
    await refreshLinkStatus({ force: true });
    void linkClient.connectEvents();
    void refreshLinkJobs();
    flushInterceptQueue();
  } else {
    await refreshLinkStatus({ force: true });
  }
  return { ...result, status: linkStatusCache };
}
// Slice 3: the Open ThunderLoad tap. The popup or panel fires
// thunderload://open itself (only a page context can attempt an
// external protocol; a service worker cannot), then asks here
// for the bounded health poll. The poll lives in the background
// so the status flip broadcasts to the popup and every panel
// even if the popup closes while the app window comes forward,
// and so a second tap joins the same poll instead of starting
// another. It only reads status: pairing still needs the
// Connect or Download tap, never this poll.
let openAppPoll = null;
function pollForOpenedApp() {
  if (openAppPoll) return openAppPoll;
  openAppPoll = ThunderLink.pollForApp({
    checkStatus: () => refreshLinkStatus({ force: true })
  }).then((result) => {
    // The last word either way, even when the state never
    // changed: a popup or panel waiting on the flip re-renders
    // from this broadcast instead of sitting on "Opening".
    broadcastLinkStatus();
    return { ok: result.found, status: linkStatusCache, jobs: linkJobsList() };
  }).finally(() => { openAppPoll = null; });
  return openAppPoll;
}
// A declined, timed-out or cooling-down pairing must not block
// a download the old native host could still do: that one action
// runs on the native host, the status stays pairing-needed, and
// the next user tap offers pairing again. If the native host
// fails too, the reply names both causes.
async function nativeAfterPairingRefusal(paired, action, payload, timeoutMs) {
  const native = await requestNative(action, payload, timeoutMs);
  const plain = native?.ok ? native : {
    ...native,
    error: nativeErrorMessage(native?.error || "The old native connection did not answer."),
    cause: isNativeConnectionError(native?.error) ? "native-unavailable" : native?.cause
  };
  return ThunderLink.pairingFallbackReply(paired, plain);
}
// One engine action on whichever transport the choice rules
// pick. The reply keeps the native host's shape plus a path
// field naming the transport that carried it.
async function requestEngine(action, payload = {}, timeoutMs = 30000, { userInitiated = false } = {}) {
  const mappedProbe = ThunderLink ? ThunderLink.mapNativeActionToLink(action, payload) : null;
  if (!linkClient || !mappedProbe) {
    const native = await requestNative(action, payload, timeoutMs);
    return { ...native, path: "native" };
  }
  const health = await refreshLinkHealth();
  const hasToken = await linkClient.hasToken();
  linkTokenKnown = hasToken;
  const path = ThunderLink.choosePath({ healthOk: health.ok, hasToken, userInitiated, linkSupported: true });
  if (path === "native") {
    const native = await requestNative(action, payload, timeoutMs);
    return { ...native, path: "native" };
  }
  if (path === "pair-then-link") {
    const paired = await pairLink();
    if (!paired.ok) {
      if (ThunderLink.isPairingRefusal(paired.cause)) {
        return nativeAfterPairingRefusal(paired, action, payload, timeoutMs);
      }
      return { ok: false, error: paired.error, cause: paired.cause, path: "link" };
    }
  }
  const runLink = async () => {
    // The session bundle is captured for the URL the app will
    // fetch first: the master playlist for HLS/DASH (the native
    // host tried the variant URL, then the master; the link
    // request carries one bundle, validated against its url).
    const sessionUrl = payload.masterUrl || payload.url;
    const withSession = sessionUrl ? { ...payload, session: await sessionForUrl(sessionUrl) } : payload;
    const mapped = ThunderLink.mapNativeActionToLink(action, withSession);
    return linkClient.requestMapped(action, mapped, timeoutMs);
  };
  let reply = await runLink();
  if (!reply.ok && reply.cause === "unauthorized") {
    // The token was revoked or replaced. A user action pairs
    // again and retries once; an automatic action falls back to
    // the native host so an intercepted download is not lost
    // while the status line asks for pairing.
    if (userInitiated) {
      const paired = await pairLink();
      if (!paired.ok) {
        if (ThunderLink.isPairingRefusal(paired.cause)) {
          return nativeAfterPairingRefusal(paired, action, payload, timeoutMs);
        }
        return { ok: false, error: paired.error, cause: paired.cause, path: "link" };
      }
      reply = await runLink();
    } else {
      const native = await requestNative(action, payload, timeoutMs);
      return { ...native, path: "native" };
    }
  }
  if (!reply.ok && (reply.cause === "app-not-running" || reply.cause === "outcome-unknown")) {
    // The app answered health, then stopped. No native retry: a
    // download start may already have been accepted before the
    // connection dropped, and starting it again on the native
    // host would download the file twice.
    linkHealthCache.at = 0;
    void refreshLinkStatus({ force: true });
  }
  if (reply.ok && reply.data?.jobId) {
    void linkClient.connectEvents();
    scheduleLinkJobsRefresh();
  }
  return { ...reply, path: "link" };
}
// Worker startup: a stored token means the event stream should
// come back with the worker, so progress reaches the panel after
// a restart without waiting for the next download.
if (linkClient) {
  linkClient.hasToken().then((hasToken) => {
    linkTokenKnown = hasToken;
    if (hasToken) void linkClient.connectEvents();
  }).catch(() => {});
}

function safeFilenameFromUrl(url, fallback = "download.bin") {
  try {
    const raw = decodeURIComponent(new URL(url).pathname.split("/").pop() || fallback);
    return raw.replace(/[\\/:*?"<>|\u0000-\u001f]/g, "_").slice(0, 180) || fallback;
  } catch (_) { return fallback; }
}

// Slice 7c (Gemini claim 9): only a KNOWN media/subtitle extension is
// replaced — the old `name.replace(/\.[^.]+$/, "")` stripped whatever
// followed the last dot, so "my.video" became "my.mp4". A name with no
// extension, or one ending in something that is not a media extension,
// keeps its full name and gains the extension ("my.video.mp4").
// Mirrored in popup.js (same helper, same cases).
const KNOWN_FILE_EXTENSIONS = new Set(["mp4", "mkv", "webm", "mov", "avi", "m4v", "ts", "m2ts", "mp3", "m4a", "aac", "opus", "flac", "wav", "ogg", "oga", "wmv", "flv", "3gp", "m3u8", "mpd", "vtt", "srt", "ass", "ssa"]);
function withExtension(name, extension) {
  const trimmed = name.replace(/\.+$/, "");
  const dot = trimmed.lastIndexOf(".");
  if (dot > 0 && KNOWN_FILE_EXTENSIONS.has(trimmed.slice(dot + 1).toLowerCase())) {
    return trimmed.slice(0, dot) + "." + extension;
  }
  return trimmed + "." + extension;
}

// PR 2: standalone browser-download fallback. When the desktop
// app is not connected, a direct single-file download may still
// go through the browser: the file itself is the download, so
// there is no segment or manifest to get wrong. HLS/DASH
// manifests and yt-dlp formats stay engine-only: a browser fetch
// of those is a fragment or a playlist, not the video. The gate
// is the URL itself, a real media file extension on the path,
// never a googlevideo segment (no file extension, mime/itag
// params) and never a playlist. The connected check is the one
// the caller already makes (permission, then a native request
// failing as a connection error); nothing new is probed.
// M-29: hoisted to top level from quickDownloadMedia so the
// context-menu handler reuses this same gate instead of a second
// copy of the rule.
const SINGLE_FILE_EXT = /\.(?:mp4|m4v|mov|webm|mkv|avi|mp3|m4a|aac|wav|ogg|opus|flac|pdf|zip)(?:$|[?#])/i;
// A DASH/HLS fragment is often served as .mp4 from a non-googlevideo
// CDN, so the extension alone cannot prove a single file. A
// segment shaped path (seg-3, chunk_12) or a segment or sequence
// query param (?seq=, &seg=, range=) is a fragment, not the video.
const SEGMENT_PATH = /(seg|segment|chunk|part)[-_ ]?\d+/i;
const SEGMENT_QUERY = /(?:^|[?&])(?:seq|seg|segment|chunk|part|range)=\d/i;
function isSingleFileUrl(candidate) {
  try {
    const parsed = new URL(candidate);
    if (!/^https?:$/i.test(parsed.protocol)) return false;
    if (parseGoogleVideoSegment(candidate)) return false;
    if (/\.(?:m3u8|mpd)(?:$|[?#])/i.test(parsed.pathname)) return false;
    if (SEGMENT_PATH.test(parsed.pathname)) return false;
    if (SEGMENT_QUERY.test(parsed.search)) return false;
    return SINGLE_FILE_EXT.test(parsed.pathname);
  } catch (_) { return false; }
}

async function quickDownloadMedia({ url, kind, pageUrl, filename, selectedVariant, forceDirect = false }) {
  const name = filename || safeFilenameFromUrl(url, kind === "HLS playlist" ? "video.mp4" : "download.bin");

  async function browserFallbackDownload(candidate, fallbackName) {
    // The intercept guard reads byExtensionId, but Chrome leaves
    // that empty on the onCreated snapshot (verified live: a probe
    // download showed byExtensionId null at creation, and the
    // interceptor cancelled it). The fallbackUrls mark is the only
    // guard that works here, so mark the URL BEFORE the download
    // starts, exactly as tryIntercept does for its own fallback.
    fallbackUrls.add(candidate);
    const downloaded = await browserDownload(candidate, fallbackName);
    setTimeout(() => fallbackUrls.delete(candidate), 60000);
    if (!downloaded?.ok) {
      recordDownloadNotice({ kind: "browser-fallback", url: candidate, filename: fallbackName, ok: false, error: downloaded?.error || NATIVE_NOT_CONNECTED_ERROR });
      return { ok: false, error: downloaded?.error || NATIVE_NOT_CONNECTED_ERROR };
    }
    recordDownloadNotice({ kind: "browser-fallback", url: candidate, filename: fallbackName, ok: true, message: BROWSER_FALLBACK_MESSAGE });
    return { ok: true, browserDownload: true, message: BROWSER_FALLBACK_MESSAGE };
  }
  function mayBrowserFallback(candidate) {
    return kind === "Direct media" && !selectedVariant && isSingleFileUrl(candidate);
  }

  // Fix 3: no silent browser fallback. A "Direct media" entry is
  // often one googlevideo DASH segment — a single audio or video
  // chunk, not the video — so downloading it in the browser produced
  // the audio-only bug with no error at all. Every path below either
  // starts the download in the ThunderLoad engine or returns a clear
  // error telling the user the desktop app / native host is not
  // connected and to connect the browser in the desktop app's
  // Settings → Browser connection. There is no explicit "Download in browser" action
  // in the overlay; the only browser-download path left is the PR 2
  // standalone fallback for a direct single file, above.
  if (!(await hasNativePermission()) && !(linkClient && await linkClient.hasToken())) {
    // PR 2: the one exception to Fix 3. A direct single file is
    // the whole download, not a segment, so the browser may take
    // it while the app is not connected. Anything else keeps the
    // not-connected error. A paired link needs no native
    // permission at all, so this gate only fires when neither
    // transport is available; pairing itself is offered by
    // requestEngine below when the app answers.
    const health = await refreshLinkHealth();
    if (!health.ok) {
      if (mayBrowserFallback(url)) return browserFallbackDownload(url, name);
      return { ok: false, error: NATIVE_CONNECTION_MESSAGES.permission };
    }
  }
  // Slice 3 (PR-3): the inspect is skipped only when a variant is
  // already chosen, or on an explicit "Download anyway"
  // (forceDirect). It is NOT skipped for every "Direct media"
  // entry: such an entry is often one googlevideo DASH segment,
  // and downloading it uninspected would bring back the
  // single-segment download.
  let variants = [];
  let selected = selectedVariant && selectedVariant.downloadable && selectedVariant.url ? selectedVariant : null;
  if (!selected && forceDirect) {
    const inferredKind = kind === "HLS playlist" ? "hls" : kind === "DASH manifest" ? "dash" : "direct";
    selected = { url, kind: inferredKind, downloadable: true };
  }
  if (!selected) {
    // A Download tap is a user action: if the app is running but
    // this browser is not paired yet, requestEngine pairs first
    // (the Allow prompt in the app) and then inspects.
    const inspected = await requestEngine("video.inspect", { url, referer: pageUrl || "" }, 30000, { userInitiated: true });
    if (!inspected?.ok) {
      // PR 2: the inspect failed because the app/host is not
      // reachable, not because the media is bad. A direct single
      // file may fall back to the browser; any other failure
      // keeps the error, so a manifest never falls back. A
      // declined pairing already fell back to the native host
      // inside requestEngine; native-unavailable means that host
      // is dead too, so the browser fallback is the last resort
      // it was before the link existed.
      if ((inspected?.cause === "app-not-running" || inspected?.cause === "native-unavailable" || isNativeConnectionError(inspected?.error)) && mayBrowserFallback(url)) return browserFallbackDownload(url, name);
      return { ok: false, error: nativeErrorMessage(inspected?.error || "Could not inspect this media source."), detail: inspected?.detail || null };
    }
    variants = Array.isArray(inspected.data?.variants) ? inspected.data.variants : [];
    const downloadable = variants.filter((item) => item?.downloadable && item?.url);
    downloadable.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
    selected = downloadable[0];
    if (!selected) {
      return { ok: false, error: variants[0]?.note || "No downloadable stream was exposed by this page." };
    }
  }
  const action = selected.kind === "hls" ? "video.download" : selected.kind === "dash" ? "dash.download" : "download.start";
  const result = await requestEngine(action, {
    url: selected.url,
    // Slice 4: the master playlist URL, so the engine can re-resolve it
    // with the selected variant + audio instead of downloading the child
    // media playlist alone (which drops the audio track).
    masterUrl: url,
    filename: selected.kind === "hls" || selected.kind === "dash" ? withExtension(name, "mp4") : name,
    referer: pageUrl || "",
    representationId: selected.representationId,
    audioRepresentationId: selected.audioRepresentationId || "",
    // Slice 6: a live row records the stream as it arrives instead of
    // downloading a finished file — the host routes it to the live
    // recorder, which keeps the partial as the recording.
    live: !!(selected.isLive || selected.is_live)
  }, 30000, { userInitiated: true });
  if (result?.ok) {
    // jobId lets the panel show live progress for this download
    // (Slice 5): the native host reports download.progress events
    // with the same jobId, and the panel matches them to this start.
    return { ok: true, jobId: result.data?.jobId || null, path: result.path || "native", message: selected.quality && variants.length > 1
      ? "Downloading " + selected.quality + " in ThunderLoad."
      : "Download started in ThunderLoad." };
  }
  // PR 2: the host died between the inspect and the start. A direct
  // single-file start (download.start, never an HLS/DASH action,
  // kind Direct media, no selected variant) may fall back to the
  // browser; anything else keeps the error.
  // An outcome-unknown start is never in this branch: the app
  // may already be downloading the file, and a browser copy
  // would duplicate it.
  if ((result?.cause === "app-not-running" || result?.cause === "native-unavailable" || isNativeConnectionError(result?.error)) && action === "download.start" && mayBrowserFallback(selected.url)) {
    return browserFallbackDownload(selected.url, safeFilenameFromUrl(selected.url, name));
  }
  return { ok: false, error: nativeErrorMessage(result?.error || "ThunderLoad could not start this download.") };
}

// Download interception: every browser download goes through
// ThunderLoad instead of the browser. onCreated fires when the
// download starts, before any bytes land, so cancel + erase + a
// native start swaps the engine in with no partial file left behind.
// Fail-open: if the engine cannot start it, the browser download is
// restarted so the user still gets the file. Own downloads (started
// by this extension, e.g. the context-menu fallback) are never
// intercepted — that would loop forever. Incognito and non-http(s)
// downloads stay with the browser.
const INTERCEPT_SETTING_KEY = "interceptBrowserDownloads";
let interceptEnabled = true;
const interceptReady = (api.storage?.local?.get({ [INTERCEPT_SETTING_KEY]: true }) || Promise.resolve({}))
  .then((stored) => { interceptEnabled = stored?.[INTERCEPT_SETTING_KEY] !== false; })
  .catch(() => {});
api.storage?.onChanged?.addListener((changes, area) => {
  if (area === "local" && changes && Object.prototype.hasOwnProperty.call(changes, INTERCEPT_SETTING_KEY)) {
    interceptEnabled = changes[INTERCEPT_SETTING_KEY].newValue !== false;
  }
});
function downloadsCancel(id) {
  if (globalThis.browser && typeof globalThis.browser.downloads?.cancel === "function") return globalThis.browser.downloads.cancel(id);
  return new Promise((resolve) => { api.downloads.cancel(id, () => resolve()); });
}
function downloadsErase(id) {
  if (globalThis.browser && typeof globalThis.browser.downloads?.erase === "function") return globalThis.browser.downloads.erase(id);
  return new Promise((resolve) => { api.downloads.erase(id, () => resolve()); });
}
function cleanDownloadFilename(name, fallback) {
  const cleaned = String(name || "").replace(/[\\/:*?"<>|\u0000-\u001f]/g, "_").slice(0, 180);
  return cleaned || fallback;
}
async function interceptDownload(downloadItem) {
  await interceptReady;
  if (!interceptEnabled) return;
  if (!downloadItem || typeof downloadItem.id !== "number") return;
  // Fallback-once guard (see tryIntercept): this download was started
  // by our own fallback, so it must never be re-intercepted. The mark
  // is consumed here (one-shot); the byExtensionId check below stays
  // as the second line of defence for every other extension-started
  // download (subtitles, context menu).
  if (fallbackUrls.has(downloadItem.url)) { fallbackUrls.delete(downloadItem.url); return; }
  if (downloadItem.byExtensionId && downloadItem.byExtensionId === api.runtime.id) return;
  if (!/^https?:\/\//i.test(downloadItem.url || "")) return;
  if (downloadItem.state === "complete") return;
  if (downloadItem.incognito) return;
  if (!(await hasNativePermission()) && !(linkClient && await linkClient.hasToken())) return;
  const fromItem = String(downloadItem.filename || "").split(/[\\/]/).pop() || "";
  const filename = cleanDownloadFilename(fromItem, safeFilenameFromUrl(downloadItem.url, "download.bin"));
  try { await downloadsCancel(downloadItem.id); } catch (_) { /* Already finished or gone. */ }
  try { await downloadsErase(downloadItem.id); } catch (_) { /* History entry already gone. */ }
  // Slice 6: the handoff is queued, not fire-and-forget — if the
  // native port is down the download waits for the desktop app
  // instead of being silently dropped.
  queueIntercept(downloadItem.url, filename, downloadItem.referrer || "");
}
if (api.downloads?.onCreated) {
  api.downloads.onCreated.addListener((downloadItem) => { interceptDownload(downloadItem).catch(() => {}); });
}

// Slice 6: interception transport. An intercepted download that
// cannot reach the native host is QUEUED and retried (5s, 15s, 30s)
// — never silently dropped, never double-downloaded (dedupe by URL,
// in-flight guard, entry removed before any fallback). When the
// retries are exhausted the browser download runs exactly once as
// the last resort. That "exactly once" used to rest only on
// interceptDownload's byExtensionId check, but a failed engine
// download was observed looping back into the queue and downloading
// in the browser again and again — so the fallback now also marks
// its URL in fallbackUrls before starting the download, and
// interceptDownload skips a marked URL one-shot. The mark is the
// guarantee; byExtensionId is only the second line of defence. The
// queue is flushed when the native port comes back (ensureNativePort)
// and every 30 s, so a download intercepted while the desktop app
// was closed starts once the app opens.
const INTERCEPT_RETRY_DELAYS_MS = [5000, 15000, 30000];
const interceptQueue = new Map();
// URLs of downloads our own fallback just started (see tryIntercept).
// A marked URL is skipped one-shot by interceptDownload, so the
// fallback can never loop back into the queue. The mark is added
// BEFORE downloads.download is called: the download's own onCreated
// event can fire before that call resolves, so an id recorded after
// the call would race. A mark is consumed on first sight; the 60 s
// timeout clears one whose onCreated never fires, so a later manual
// download of the same URL is skipped for one minute at most — and
// skipping only means it downloads in the browser, which is the
// fallback outcome anyway.
const fallbackUrls = new Set();
// Slice 6: the queue survives a service-worker restart. A plain
// in-memory Map would silently drop a download intercepted while the
// desktop app was down the moment the worker was killed — the exact
// loss this queue exists to prevent. Only the resumable fields are
// stored (url, filename, referer, attempts); timers and the in-flight
// flag are rebuilt on rehydrate, and a rehydrated entry retries at
// once instead of waiting for its next delay.
const INTERCEPT_QUEUE_KEY = "thunderload.interceptQueue.v1";
function persistInterceptQueue() {
  const saved = Array.from(interceptQueue.values()).map((entry) => ({ url: entry.url, filename: entry.filename, referer: entry.referer, attempts: entry.attempts }));
  api.storage?.local?.set({ [INTERCEPT_QUEUE_KEY]: saved }).catch(() => {});
}
function pendingIntercepts() {
  return Array.from(interceptQueue.values()).map((entry) => ({ url: entry.url, filename: entry.filename, attempts: entry.attempts }));
}
// m6: the last download outcome worth showing later. A download
// failure or a browser fallback only reaches listeners that are
// open at that moment (popup, panel); a user who opens either one
// later would see nothing. The background keeps the last notice in
// storage so the popup (GET_ACTIVE_SOURCES) and the panel
// (GET_LAST_DOWNLOAD_NOTICE) can show it on open. A new engine
// download supersedes it; a completed job clears its own failure.
const LAST_DOWNLOAD_NOTICE_KEY = "thunderload.lastDownloadNotice.v1";
function recordDownloadNotice(notice) {
  try { api.storage?.local?.set({ [LAST_DOWNLOAD_NOTICE_KEY]: { ...notice, at: Date.now() } }).catch(() => {}); } catch (_) { /* Best-effort. */ }
}
function clearDownloadNotice() {
  try { api.storage?.local?.remove(LAST_DOWNLOAD_NOTICE_KEY).catch(() => {}); } catch (_) { /* Best-effort. */ }
}
async function readDownloadNotice() {
  try { return (await api.storage?.local?.get(LAST_DOWNLOAD_NOTICE_KEY))?.[LAST_DOWNLOAD_NOTICE_KEY] || null; } catch (_) { return null; }
}
async function clearDownloadNoticeForJob(jobId) {
  const notice = await readDownloadNotice();
  if (notice?.jobId && notice.jobId === jobId) clearDownloadNotice();
}
function flushInterceptQueue() {
  for (const entry of Array.from(interceptQueue.values())) tryIntercept(entry).catch(() => {});
}
async function tryIntercept(entry) {
  // A retry timer or alarm flush can fire after this entry was already
  // removed by another invocation — the entry object still exists in
  // the timer's closure, so without this check a stale run would start
  // a second fallback download for an entry that is already gone.
  if (!interceptQueue.has(entry.url)) return;
  if (entry.inFlight) return;
  entry.inFlight = true;
  // Automatic action: requestEngine uses the link when paired,
  // the native host otherwise, and never pops the Allow dialog
  // for a download the user did not start from the extension.
  const native = await requestEngine("download.start", { url: entry.url, filename: entry.filename, referer: entry.referer }, 30000, { userInitiated: false });
  entry.inFlight = false;
  if (native?.ok) {
    // F3: an intercepted download is an engine download like any
    // other, so it supersedes a stored failure and is tracked for
    // attribution. There is no tab to record (the queue carries no
    // tabId), so the URL alone is tracked: a later failure of this
    // job is matched by URL in the panel instead of showing on
    // every tab.
    const jobId = native.data?.jobId || null;
    if (jobId) {
      jobUrlById.set(jobId, entry.url);
      jobPathById.set(jobId, native.path || "native");
      clearDownloadNotice();
    }
    clearTimeout(entry.timer);
    interceptQueue.delete(entry.url);
    persistInterceptQueue();
    return;
  }
  if (native?.cause === "outcome-unknown") {
    // The app may have accepted this start before the answer
    // was lost. Retrying or falling back to the browser could
    // download the file twice, so the entry stops here and the
    // stored notice says to check the app.
    clearTimeout(entry.timer);
    interceptQueue.delete(entry.url);
    persistInterceptQueue();
    recordDownloadNotice({ kind: "intercept-unknown", url: entry.url, filename: entry.filename, ok: false, error: native.error });
    return;
  }
  entry.attempts += 1;
  if (entry.attempts > INTERCEPT_RETRY_DELAYS_MS.length) {
    // No retry timer may survive the entry: a pending timer firing
    // later would re-run this branch and start a second fallback.
    clearTimeout(entry.timer);
    interceptQueue.delete(entry.url);
    persistInterceptQueue();
    fallbackUrls.add(entry.url);
    const downloaded = await browserDownload(entry.url, entry.filename);
    setTimeout(() => fallbackUrls.delete(entry.url), 60000);
    if (downloaded?.ok) {
      recordDownloadNotice({ kind: "intercept-fallback", url: entry.url, filename: entry.filename, ok: true, message: BROWSER_FALLBACK_MESSAGE });
    } else {
      recordDownloadNotice({ kind: "intercept-fallback", url: entry.url, filename: entry.filename, ok: false, error: downloaded?.error || "Browser download failed." });
    }
    return;
  }
  persistInterceptQueue();
  // Never orphan the previous timer: each run replaces it, so at most
  // one retry is ever pending per entry.
  clearTimeout(entry.timer);
  entry.timer = setTimeout(() => { tryIntercept(entry).catch(() => {}); }, INTERCEPT_RETRY_DELAYS_MS[entry.attempts - 1]);
}
function queueIntercept(url, filename, referer) {
  if (interceptQueue.has(url)) return;
  const entry = { url, filename, referer, attempts: 0, timer: null, inFlight: false };
  interceptQueue.set(url, entry);
  persistInterceptQueue();
  tryIntercept(entry).catch(() => {});
}
// MV3 service workers are suspended, so a plain setInterval is not
// a reliable 30 s ticker — use chrome.alarms when the API is
// available (it needs the "alarms" manifest permission; without it
// api.alarms is undefined and the setInterval fallback below keeps
// the old behaviour). The alarm name is namespaced so a future
// alarm cannot collide with it.
const INTERCEPT_FLUSH_ALARM = "thunderload-intercept-flush";
if (typeof api.alarms?.create === "function" && typeof api.alarms?.onAlarm?.addListener === "function") {
  api.alarms.create(INTERCEPT_FLUSH_ALARM, { periodInMinutes: 0.5 });
  api.alarms.onAlarm.addListener((alarm) => {
    if (alarm?.name !== INTERCEPT_FLUSH_ALARM) return;
    flushInterceptQueue();
    // The worker may have slept through the socket's death; the
    // 30 s alarm is the heartbeat that reconnects it while a
    // pairing exists.
    if (linkClient && linkTokenKnown) void linkClient.connectEvents();
  });
} else {
  setInterval(() => { flushInterceptQueue(); }, 30000);
}
// Rehydrate the queue after a worker restart (see above): entries
// recorded before the restart retry at once — the desktop app may
// already be back by now, so waiting for the next delay would waste
// the restart.
api.storage?.local?.get(INTERCEPT_QUEUE_KEY)
  .then((stored) => {
    const saved = Array.isArray(stored?.[INTERCEPT_QUEUE_KEY]) ? stored[INTERCEPT_QUEUE_KEY] : [];
    for (const item of saved) {
      if (!item?.url || interceptQueue.has(item.url)) continue;
      interceptQueue.set(item.url, { url: item.url, filename: item.filename || safeFilenameFromUrl(item.url, "download.bin"), referer: item.referer || "", attempts: typeof item.attempts === "number" ? item.attempts : 0, timer: null, inFlight: false });
    }
    if (interceptQueue.size) flushInterceptQueue();
  })
  .catch(() => {});

// Slice 6: Firefox blocking build. Firefox supports blocking
// webRequest; Chrome MV3 does not. On Firefox only, a NAVIGATION to
// a direct media file (link click, address bar, open in new tab) is
// cancelled and handed to the intercept queue, so the desktop engine
// takes the download over. Playlists (.m3u8/.mpd), segments and media
// fetches are never blocked — cancelling those would break playback.
// Guarded by runtime.getBrowserInfo, a Firefox-only API: the
// `browser` namespace alone is NOT a Firefox signal anymore, since
// Chrome 148 exposes every extension API under `browser` too
// (developer.chrome.com/docs/extensions/develop/concepts/browser-namespace),
// so the old `typeof browser !== "undefined"` check ran this path on
// Chrome as well — and Chrome throws for a blocking listener because
// the Chrome manifest does not request webRequestBlocking. The
// registration is wrapped in try/catch as well, so a permission error
// can never kill the service worker at startup again.
const IS_FIREFOX = typeof globalThis.browser?.runtime?.getBrowserInfo === "function";
const MEDIA_FILE_NAV_EXT = /\.(?:mp4|m4v|mov|webm|mkv|avi|mp3|m4a|aac|wav|ogg|opus|flac|pdf|zip)(?:$|[?#])/i;
if (IS_FIREFOX && api.webRequest?.onBeforeRequest) {
  try {
    api.webRequest.onBeforeRequest.addListener((details) => {
      if (!interceptEnabled || (!nativePermissionKnown && !linkTokenKnown)) return {};
      if (!/^https?:\/\//i.test(details.url || "")) return {};
      if (!MEDIA_FILE_NAV_EXT.test(details.url)) return {};
      queueIntercept(details.url, safeFilenameFromUrl(details.url, "download.bin"), details.initiator || details.originUrl || details.documentUrl || "");
      return { cancel: true };
    }, { urls: ["<all_urls>"], types: ["main_frame", "sub_frame"] }, ["blocking"]);
  } catch (_) { /* Blocking webRequest is best-effort; a permission error must never kill the worker. */ }
}

api.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (message?.type === "VIDEO_SOURCES_FOUND") {
    const tabId = sender.tab?.id;
    if (typeof tabId === "number") {
      mergeTabSources(tabId, message.sources || [], message.truncated);
      persistTabSources(tabId, sender.tab?.url);
    }
    sendResponse({ ok: true });
    return false;
  }
  if (message?.type === "GET_ACTIVE_SOURCES") {
    (async () => {
      try {
        const [tab] = await api.tabs.query({ active: true, currentWindow: true });
        if (!tab?.id) return sendResponse({ ok: false, error: "No active tab" });
        // Rehydrate persisted detections for this exact page first,
        // so a restarted worker still shows sources even if the live
        // scan below finds nothing new. The return value carries the
        // persisted truncation signal: truncatedByTab is cleared
        // below before the live scan, so it must be captured here
        // and OR-ed into the final flag.
        const rehydratedTruncated = await rehydrateTabSources(tab.id, tab.url || "");
        // Recompute truncation from this scan (R1): clear the flag
        // before the fresh scan, so a page that shrank below the caps
        // stops reporting truncated. It is set again below from the
        // SCAN_NOW response, the scanned-media pull, and any
        // VIDEO_SOURCES_FOUND messages that arrive during the settle
        // wait.
        truncatedByTab.delete(tab.id);
        // M4: same shape as requestNative's pre-flights, an
        // unbounded await on a tab that never answers (a hung
        // renderer, a discarded tab) left the scan hanging on
        // "Scanning this tab…". Bound at 10 s; a tab that slow is
        // not going to answer SCAN_NOW either, and the scan below
        // still runs from the rehydrated sources. A fast failure
        // (a page the extension cannot touch) still throws into
        // the handler's catch below, as before.
        await Promise.race([
          api.scripting.executeScript({ target: { tabId: tab.id }, files: ["content.js"] }),
          new Promise((resolve) => setTimeout(resolve, 10000))
        ]);
        // 2b: SCAN_NOW was the one wait left unbounded here. A tab
        // whose content script takes the message but never answers
        // (a hung renderer) left the scan hanging on "Scanning this
        // tab…". Bound at 10 s like the injection above; a tab that
        // slow is not going to answer, and the scan below still runs
        // from the rehydrated sources and the scanned-media pull, so
        // a timeout reads as "no sources", never as a hang.
        const scanResult = await Promise.race([
          api.tabs.sendMessage(tab.id, { type: "SCAN_NOW" }).catch(() => null),
          new Promise((resolve) => setTimeout(() => resolve(null), 10000))
        ]);
        await new Promise((resolve) => setTimeout(resolve, 250));
        // Pull the content script's own scanned media (audit F1/F6):
        // add() only ever reports NEW items, so SCAN_NOW's count and
        // the VIDEO_SOURCES_FOUND messages from the settle window
        // cannot repopulate a sourcesByTab wiped by a worker restart.
        // GET_SCANNED_MEDIA returns the content script's full `found`
        // map, which survives worker restarts (it lives in the page).
        // Fail-open with a timeout: a tab still running a content
        // script from an older extension version has no such handler
        // and would never respond, so never await it unboundedly.
        const scanned = await Promise.race([
          api.tabs.sendMessage(tab.id, { type: "GET_SCANNED_MEDIA" }).catch(() => null),
          new Promise((resolve) => setTimeout(() => resolve(null), 250))
        ]);
        let mergedTruncated = false;
        if (scanned && Array.isArray(scanned.sources)) {
          mergedTruncated = mergeTabSources(tab.id, scanned.sources, scanned.truncated);
        }
        // Slice 2: merge service-worker (tabId === -1) sources that
        // match this tab's page — exact Referer first, initiator
        // origin as fallback. Runs after the live scan so the flag
        // below can include the merge-overflow signal.
        const unassignedTruncated = await mergeUnassignedForTab(tab.id, tab.url || "");
        // The scan results are authoritative for this scan (R1
        // follow-up): they overwrite the flag after the settle wait,
        // so a mid-scan notify from add() that disagreed with the
        // scan's own recompute cannot leave a stale true behind.
        // The merge overflow above is a third signal: network +
        // DOM sources combined can exceed the cap even when neither
        // scan flag is set. The persisted truncation signal from the
        // rehydrate above is a fourth: a stored truncated:true must
        // survive a live scan that reports truncated:false. The
        // unassigned merge is a fifth: it can push the list over
        // the cap after the live scan.
        if (scanResult?.truncated || mergedTruncated || rehydratedTruncated || unassignedTruncated) truncatedByTab.set(tab.id, true);
        else truncatedByTab.delete(tab.id);
        await persistTabSources(tab.id, tab.url || "");
        // Slice 3: yt-dlp formats replace the raw sniffed rows. Once
        // they exist for this tab's page, the googlevideo segments and
        // the DASH manifest are suppressed — they are fragments and a
        // manifest for the same video, not extra downloads. When yt-dlp
        // returned nothing, the sniffed manifest stays as the fallback
        // row (it is only suppressed when formats exist).
        const ytdlpEntry = ytdlpByTab.get(tab.id);
        const ytdlpForPage = ytdlpEntry && ytdlpEntry.pageUrl === (tab.url || "") ? ytdlpEntry : null;
        const hasYtDlpFormats = !!(ytdlpForPage && Array.isArray(ytdlpForPage.variants) && ytdlpForPage.variants.length);
        let sources = sortSources(sourcesByTab.get(tab.id) || []);
        if (hasYtDlpFormats) {
          sources = sources.filter((item) => !isGoogleVideoRow(item) && !item.isYouTubeDash);
        }
        // F2: the stored failure is tab-scoped. A download-error
        // recorded for another tab must not surface in this tab's
        // popup. Fallbacks carry no tabId and are matched by URL in
        // the panel, so they pass through here.
        const storedNotice = await readDownloadNotice();
        const scopedNotice = storedNotice?.tabId && storedNotice.tabId !== tab.id ? null : storedNotice;
        sendResponse({ ok: true, tabId: tab.id, sources, pageUrl: tab.url || "", truncated: !!truncatedByTab.get(tab.id),
          // H7: host access may have been revoked in about:addons
          // since install — the popup shows a re-enable notice when
          // this is false instead of a bare "No media found".
          hostPermissionGranted: await hasHostPermission(),
          ytdlp: ytdlpForPage ? { variants: ytdlpForPage.variants, title: ytdlpForPage.title } : null,
          // Slice 6: downloads intercepted while the desktop app was
          // down, still waiting for the handoff — the popup shows them
          // so the user knows the file is not lost.
          pendingIntercepts: pendingIntercepts(), lastDownloadNotice: scopedNotice,
          linkStatus: linkStatusCache, linkJobs: linkJobsList() });
      } catch (error) {
        sendResponse({ ok: false, error: error?.message || "This page does not allow extension scanning" });
      }
    })();
    return true;
  }
  if (message?.type === "NATIVE_REQUEST") {
    const senderTabId = sender.tab?.id;
    requestEngine(message.action, message.payload || {}, 30000, { userInitiated: message.userInitiated === true }).then((result) => {
      if (result?.ok && result.data?.jobId) {
        // Tracked by URL even without a tab (the popup): link
        // events forward only for tracked jobs, and the popup
        // still gets its complete/error toast.
        if (typeof senderTabId === "number") jobTabById.set(result.data.jobId, senderTabId);
        jobUrlById.set(result.data.jobId, message.payload?.masterUrl || message.payload?.url || "");
        jobPathById.set(result.data.jobId, result.path || "native");
        clearDownloadNotice();
      }
      sendResponse(result);
    });
    return true;
  }
  // ThunderLink status for the popup and panel: health, pairing
  // state and the live job list in one answer. Opening the popup
  // or panel is also the moment the event stream reconnects
  // after a worker restart.
  if (message?.type === "LINK_STATUS") {
    (async () => {
      const status = await refreshLinkStatus({ force: message.force === true });
      if (status.state === "connected") {
        void linkClient?.connectEvents();
        void refreshLinkJobs();
      }
      sendResponse({ ok: true, status, jobs: linkJobsList() });
    })();
    return true;
  }
  // The Connect button. Pairing runs in the background, so it
  // completes even if the popup closes when the app window comes
  // forward for the Allow prompt; the token is stored either way
  // and the next open shows connected.
  if (message?.type === "LINK_PAIR") {
    pairLink().then((result) => {
      sendResponse({ ok: result.ok, error: result.error || null, cause: result.cause || null, status: result.status, jobs: linkJobsList() });
    }).catch((error) => sendResponse({ ok: false, error: error?.message || String(error), status: linkStatusCache }));
    return true;
  }
  // The Open ThunderLoad button: the caller already attempted
  // thunderload://open from its page context; this runs the
  // bounded poll and answers with the settled status. The held
  // response also keeps the worker alive for the poll's life.
  if (message?.type === "LINK_OPEN_APP") {
    if (!linkClient || !ThunderLink) {
      sendResponse({ ok: false, error: ThunderLink ? ThunderLink.OPEN_APP_FAILED_TEXT : "ThunderLoad did not start.", status: linkStatusCache });
      return false;
    }
    pollForOpenedApp().then((result) => {
      sendResponse({
        ok: result.ok,
        error: result.ok ? null : ThunderLink.OPEN_APP_FAILED_TEXT,
        status: result.status,
        jobs: result.jobs
      });
    }).catch((error) => sendResponse({
      ok: false,
      error: ThunderLink.OPEN_APP_FAILED_TEXT,
      status: linkStatusCache
    }));
    return true;
  }
  if (message?.type === "LINK_JOB_CONTROL") {
    (async () => {
      if (!linkClient || !(await linkClient.hasToken())) {
        return sendResponse({ ok: false, error: "This browser is not paired with ThunderLoad yet. Tap Connect first." });
      }
      const result = await linkClient.controlJob(String(message.jobId || ""), String(message.action || ""));
      if (result.ok) void refreshLinkJobs();
      else if (result.cause === "unauthorized") void refreshLinkStatus({ force: true });
      sendResponse(result);
    })();
    return true;
  }
  // H7: host-permission status check and re-grant prompt. The
  // popup reads hostPermissionGranted from GET_ACTIVE_SOURCES on
  // every open; GET_HOST_PERMISSION_STATUS below is the standalone
  // check for callers that need the status without a source scan.
  // When revoked the popup shows a notice with a re-enable button. The button calls
  // permissions.request directly from the popup when it can (the
  // click's user gesture survives there); this background handler
  // is the fallback for callers without a gesture, e.g. the in-page
  // panel. A failed request is NOT an error — the notice stays and
  // points at the manual steps in about:addons / chrome://extensions.
  if (message?.type === "GET_HOST_PERMISSION_STATUS") {
    hasHostPermission().then((granted) => sendResponse({ ok: true, granted }));
    return true;
  }
  if (message?.type === "REQUEST_HOST_PERMISSION") {
    (async () => {
      try {
        if (typeof api.permissions?.request !== "function") return sendResponse({ ok: true, granted: false });
        const granted = await api.permissions.request({ origins: HOST_ORIGINS });
        sendResponse({ ok: true, granted: !!granted });
      } catch (error) {
        sendResponse({ ok: true, granted: false, error: error?.message || String(error) });
      }
    })();
    return true;
  }
  if (message?.type === "INSPECT_MEDIA") {
    requestEngine("video.inspect", { url: message.url, referer: message.pageUrl || "" }, 30000, { userInitiated: false }).then((result) => {
      sendResponse(result?.ok
        ? { ok: true, variants: Array.isArray(result.data?.variants) ? result.data.variants : [] }
        : { ok: false, error: nativeErrorMessage(result?.error || "The desktop engine could not inspect this stream."), detail: result?.detail || null });
    });
    return true;
  }
  // Slice 3: yt-dlp routing. The page URL (never a sniffed media
  // URL) goes to the native host, which runs `yt-dlp -j` with the
  // session handoff and returns formats mapped onto VideoVariant.
  if (message?.type === "YTDLP_INSPECT") {
    (async () => {
      const pageUrl = message.pageUrl || "";
      let tabId = typeof sender.tab?.id === "number"
        ? sender.tab.id
        : (typeof message.tabId === "number" ? message.tabId : undefined);
      if (typeof tabId !== "number") {
        const activeTab = await getActiveTab();
        if (typeof activeTab?.id === "number") tabId = activeTab.id;
      }
      const cached = ytdlpCache.get(pageUrl);
      if (cached && Date.now() - cached.at < YTDLP_CACHE_TTL_MS) {
        if (typeof tabId === "number") ytdlpByTab.set(tabId, { pageUrl, variants: cached.variants, title: cached.title });
        sendResponse({ ok: true, variants: cached.variants, title: cached.title, cached: true });
        return;
      }
      // 90 s: the engine allows 60 s for a slow inspect, and the
      // extension must wait LONGER than that — dispatch, permission
      // verify, spawn, kill and response overhead on a cold Windows
      // machine (Defender scan, first launch) eats a 5 s margin, so
      // the old 65 s timer fired first, the pending request was
      // deleted, and the engine's on-time answer was dropped as
      // unknown. 30 s of margin covers that overhead; the default
      // 30 s requestNative timeout would cut a 30–60 s inspect off in
      // the extension even though the engine would succeed.
      // Slice 5: the page URL is also the referer — yt-dlp passes it
      // to the site, so a login-walled video inspects with the session
      // instead of 403ing. (Cookies + UA were already attached by
      // requestNative; only the referer was missing here.)
      const result = await requestEngine("ytdlp.inspect", { url: pageUrl, referer: pageUrl }, 90000, { userInitiated: false });
      if (!result?.ok) {
        sendResponse({ ok: false, error: nativeErrorMessage(result?.error || "yt-dlp could not inspect this page."), detail: result?.detail || null, toolsMissing: normalizeMissingTool(result?.toolsMissing) });
        return;
      }
      const variants = Array.isArray(result.data?.variants) ? result.data.variants : [];
      const title = result.data?.title || "";
      ytdlpCache.set(pageUrl, { variants, title, at: Date.now() });
      pruneYtdlpCache();
      if (typeof tabId === "number") ytdlpByTab.set(tabId, { pageUrl, variants, title });
      sendResponse({ ok: true, variants, title, cached: false });
    })();
    return true;
  }
  // Slice 6: GenericIE fallback. When sniffing and the normal
  // yt-dlp inspect found nothing usable for a page, the panel/popup
  // ask for the generic extractor instead (`--force-generic-extractor`):
  // yt-dlp reads whatever formats the page itself exposes. The result
  // lives under a SEPARATE cache key (`generic:<url>`) and is never
  // written to ytdlpByTab — a generic result must never overwrite a
  // real inspect, and must never suppress the sniffed rows the way a
  // real yt-dlp result does. The rows carry `generic: true` from the
  // host and are rendered like any other quality rows — the quality
  // shown is what the page carries, never a guessed label.
  if (message?.type === "YTDLP_INSPECT_GENERIC") {
    (async () => {
      const pageUrl = message.pageUrl || "";
      const cacheKey = "generic:" + pageUrl;
      const cached = ytdlpCache.get(cacheKey);
      if (cached && Date.now() - cached.at < YTDLP_CACHE_TTL_MS) {
        sendResponse({ ok: true, variants: cached.variants, title: cached.title, cached: true, generic: true });
        return;
      }
      const result = await requestEngine("ytdlp.inspect", { url: pageUrl, referer: pageUrl, generic: true }, 90000, { userInitiated: false });
      if (!result?.ok) {
        sendResponse({ ok: false, error: nativeErrorMessage(result?.error || "yt-dlp could not inspect this page."), detail: result?.detail || null, toolsMissing: normalizeMissingTool(result?.toolsMissing) });
        return;
      }
      const variants = Array.isArray(result.data?.variants) ? result.data.variants : [];
      const title = result.data?.title || "";
      ytdlpCache.set(cacheKey, { variants, title, at: Date.now() });
      pruneYtdlpCache();
      sendResponse({ ok: true, variants, title, cached: false, generic: true });
    })();
    return true;
  }
  // X6: the panel's watchdog re-check. jobTabById is the worker's
  // only record of a started download; after a worker restart it
  // is empty, so a panel still waiting on a jobId from before the
  // restart learns the worker lost the job and can stop waiting.
  if (message?.type === "GET_DOWNLOAD_STATUS") {
    (async () => {
      const jobId = typeof message.jobId === "string" ? message.jobId : "";
      if (jobId && (jobTabById.has(jobId) || jobUrlById.has(jobId))) {
        return sendResponse({ ok: true, tracked: true });
      }
      // A link job outlives this worker in the app's queue. If
      // the app still lists it as active, re-attach this tab so
      // its events forward again instead of erroring the panel.
      if (jobId && linkClient && await linkClient.hasToken()) {
        const listed = await linkClient.listJobs();
        const job = listed.ok ? listed.jobs.find((item) => item?.id === jobId) : null;
        if (job && ThunderLink.isActiveJob(job)) {
          if (typeof sender.tab?.id === "number") jobTabById.set(jobId, sender.tab.id);
          jobUrlById.set(jobId, job.url || "");
          jobPathById.set(jobId, "link");
          void linkClient.connectEvents();
          return sendResponse({ ok: true, tracked: true });
        }
      }
      sendResponse({ ok: true, tracked: false });
    })();
    return true;
  }
  // Slice 6: the panel's live view of the intercept queue — how many
  // downloads are waiting for the desktop app right now.
  if (message?.type === "GET_INTERCEPT_STATUS") {
    sendResponse({ ok: true, pending: pendingIntercepts() });
    return false;
  }
  // m6: the panel's read of the stored failure. A download error
  // belongs to the tab that started it, so a tab only ever sees
  // its own failure; a fallback notice has no tab and is matched
  // by URL in the panel instead.
  if (message?.type === "GET_LAST_DOWNLOAD_NOTICE") {
    (async () => {
      const notice = await readDownloadNotice();
      if (notice?.tabId && notice.tabId !== sender.tab?.id) return sendResponse({ ok: true, notice: null });
      sendResponse({ ok: true, notice: notice || null });
    })();
    return true;
  }
  if (message?.type === "YTDLP_DOWNLOAD") {
    // Slice 5: same referer as the inspect — the download must carry
    // the same session, or a gated video fails after the inspect
    // succeeded. jobId is passed through so the panel can show live
    // progress for this download.
    const senderTabId = sender.tab?.id;
    requestEngine("ytdlp.download", { url: message.pageUrl, formatSelector: message.formatSelector, filename: message.filename, referer: message.pageUrl }, 30000, { userInitiated: true }).then((result) => {
      const jobId = result?.ok ? (result.data?.jobId || null) : null;
      if (jobId) {
        if (typeof senderTabId === "number") jobTabById.set(jobId, senderTabId);
        jobUrlById.set(jobId, message.pageUrl || "");
        jobPathById.set(jobId, result.path || "native");
        clearDownloadNotice();
      }
      sendResponse(result?.ok
        ? { ok: true, jobId, path: result.path || "native", message: result.message || "Download started in ThunderLoad." }
        : { ok: false, error: nativeErrorMessage(result?.error || "ThunderLoad could not start this download."), detail: result?.detail || null });
    });
    return true;
  }
  // Slice 3: on-demand tool download. Called ONLY from the direct
  // download button in the panel/popup/Settings — the tap is the
  // consent; nothing here ever fetches a tool silently. The 10-minute
  // timeout covers both the 22 MB yt-dlp and the 41 MB Deno zip.
  // Progress arrives as NATIVE_EVENTs (ytdlp.tool_progress) forwarded
  // by ensureNativePort, not through this response.
  if (message?.type === "YTDLP_ENSURE_TOOL") {
    const tool = Array.isArray(message.tool) ? (message.tool[0] || "ytdlp") : message.tool;
    requestNative("ytdlp.ensure_tool", { tool }, 600000).then((result) => {
      sendResponse(result?.ok
        ? { ok: true, path: result.data?.path || result.path || "" }
        : { ok: false, error: result?.error || "The tool could not be downloaded." });
    });
    return true;
  }
  if (message?.type === "YTDLP_TOOLS_STATUS") {
    requestNative("ytdlp.tools_status", {}).then((result) => {
      sendResponse(result?.ok ? { ok: true, ...(result.data || {}) } : { ok: false, error: result?.error || "Could not read the tool status." });
    });
    return true;
  }
  if (message?.type === "YTDLP_CHECK_UPDATE") {
    requestNative("ytdlp.check_update", {}).then((result) => {
      sendResponse(result?.ok ? { ok: true, message: result.data?.message || result.message || "" } : { ok: false, error: result?.error || "Could not check for updates." });
    });
    return true;
  }
  // Slice 3: manual alternative (backup only) — open the official
  // release page so the user can download the tool themselves; the
  // app picks it up from the tools dir.
  if (message?.type === "YTDLP_OPEN_MANUAL_PAGE") {
    const tool = Array.isArray(message.tool) ? (message.tool[0] || "ytdlp") : message.tool;
    const url = YTDLP_RELEASE_PAGES[tool] || YTDLP_RELEASE_PAGES.ytdlp;
    if (typeof api.tabs?.create === "function") api.tabs.create({ url }).catch(() => {});
    sendResponse({ ok: true });
    return false;
  }
  if (message?.type === "QUICK_DOWNLOAD_MEDIA") {
    const senderTabId = sender.tab?.id;
    quickDownloadMedia(message).then((result) => {
      if (result?.ok && result.jobId) {
        if (typeof senderTabId === "number") jobTabById.set(result.jobId, senderTabId);
        jobUrlById.set(result.jobId, message.url || "");
        jobPathById.set(result.jobId, result.path || "native");
        clearDownloadNotice();
      }
      sendResponse(result);
    }).catch((error) => sendResponse({ ok: false, error: error?.message || String(error) }));
    return true;
  }
  if (message?.type === "BROWSER_DOWNLOAD") {
    let safeFilename = message.filename;
    if (typeof safeFilename === "string" && safeFilename) {
      const cleaned = safeFilename.replace(/[\u0000-\u001f\\/:*?"<>|]+/g, "_");
      const dot = cleaned.lastIndexOf(".");
      safeFilename = dot > 0
        ? (cleaned.slice(0, dot).slice(0, 180) || "download") + cleaned.slice(dot)
        : cleaned.slice(0, 180);
    }
    browserDownload(message.url, safeFilename).then(sendResponse).catch((error) => sendResponse({ ok: false, error: error.message }));
    return true;
  }
  return false;
});

api.tabs.onRemoved.addListener((tabId) => { lastTabBaseUrl.delete(tabId); sourcesByTab.delete(tabId); truncatedByTab.delete(tabId); ytdlpByTab.delete(tabId); for (const [jobId, tid] of jobTabById) { if (tid === tabId) { jobTabById.delete(jobId); jobUrlById.delete(jobId); jobPathById.delete(jobId); } } removePersistedTabSources(tabId); });

// IDM-style network backstop: catch media the DOM scan cannot see
// (fetch/XHR-loaded streams, cross-origin iframes). Observation only —
// nothing is blocked, modified or redirected. The classifier mirrors the
// extension used by content.js so both paths report the same kinds.
const NETWORK_MEDIA_EXT = /\.(?:m3u8|mpd|mp4|m4v|mov|webm|mkv|avi|mp3|m4a|aac|wav|ogg|opus|flac|pdf|zip)(?:$|[?#])/i;
const NETWORK_SEGMENT_EXT = /\.(?:ts|m4s|cmfv|cmfa)(?:$|[?#])/i;
// Fix 3 — YouTube segment labels + DASH-manifest-first ordering.
// A googlevideo segment URL carries its media type in query params
// (mime=audio/mp4 vs mime=video/mp4, itag=140 for audio-only AAC),
// so the popup can tell an audio chunk from a video chunk instead
// of listing every segment as a blind "Direct media" card.
const YOUTUBE_DASH_MANIFEST = /(?:^|[\/.])youtube\.com\/api\/manifest\/dash(?:[\/?#]|$)/i;
function parseGoogleVideoSegment(url) {
  try {
    const parsed = new URL(url);
    if (!/\.googlevideo\.com$/i.test(parsed.hostname)) return null;
    const mime = parsed.searchParams.get("mime") || "";
    const itag = parsed.searchParams.get("itag") || "";
    if (!mime && !itag) return null;
    const mediaType = /^audio\//i.test(mime) ? "audio" : /^video\//i.test(mime) ? "video" : null;
    if (!mediaType && !/^\d+$/.test(itag)) return null;
    return { mediaType, itag: itag || null };
  } catch (_) { return null; }
}
// Shared merge for every detection path (DOM messages, network
// observer, storage rehydrate, scanned-media pull): dedupe by URL,
// drop non-http(s) and YouTube service URLs, re-enrich, sort, cap.
// Returns true when the merged list is truncated (cap overflow or the
// caller's truncated flag), so the caller can set the flag exactly.
function mergeTabSources(tabId, items, truncatedFlag) {
  if (typeof tabId !== "number") return false;
  const map = new Map((sourcesByTab.get(tabId) || []).map((item) => [item.url, item]));
  for (const item of (items || [])) {
    if (!item?.url || !/^https?:\/\//i.test(item.url)) continue;
    // Defense in depth: the content script filters service URLs
    // too, but DOM-sourced junk must never reach the popup even
    // if content.js is bypassed or stale.
    // The DASH-manifest check runs first, mirroring classify() and
    // classifyNetworkResponse(): /api/manifest/dash matches the
    // service-path pattern (/api/...) and would otherwise be
    // excluded as a service URL — the manifest must reach the popup.
    if (!YOUTUBE_DASH_MANIFEST.test(item.url) && isYouTubeServiceUrl(item.url)) continue;
    map.set(item.url, enrichSource(item));
  }
  const all = sortSources(Array.from(map.values()));
  const truncated = all.length > MAX_SOURCES_PER_TAB || !!truncatedFlag;
  if (truncated) truncatedByTab.set(tabId, true);
  sourcesByTab.set(tabId, all.slice(0, MAX_SOURCES_PER_TAB));
  return truncated;
}

// Persisted detections (audit F3): sourcesByTab lives only in worker
// memory and is wiped on every service-worker restart. Mirror it to
// chrome.storage.local per tab, together with the tab's page URL, so a
// restarted worker can rehydrate — but only for the same page (a
// navigation makes stored sources stale).
//
// Storage schema (one key per tab, minimal, namespaced):
//   key:   "thunderload.tabSources.v1.<tabId>"
//   value: { pageUrl: string, sources: Array<{url, kind, label,
//            discoveredAt, isYouTubeDash?, mediaType?, itag?,
//            referer?}>, truncated: boolean, updatedAt: number }
// The intercept toggle ("interceptBrowserDownloads") is a separate
// key and is untouched by this code.
//
// Storage is best-effort: every call below is guarded, so a missing
// storage API or a quota error can only lose the mirror, never
// detection. The "storage" permission is declared in both manifests
// (no install warning), so chrome.storage is available in the real
// browser; the guards only cover a missing API on older installs.
const TAB_SOURCES_KEY_PREFIX = "thunderload.tabSources.v1.";
function tabSourcesKey(tabId) { return TAB_SOURCES_KEY_PREFIX + tabId; }
// JSON of the last value written per tab (pageUrl + sources +
// truncated, without updatedAt), so re-recording an unchanged list
// does not hammer storage.
const lastPersistedJsonByTab = new Map();
function storageLocal() { return api.storage?.local ?? null; }
async function persistTabSources(tabId, pageUrl) {
  const local = storageLocal();
  if (!local || !pageUrl) return;
  try {
    const sources = sourcesByTab.get(tabId) || [];
    const key = tabSourcesKey(tabId);
    if (!sources.length) {
      await local.remove(key);
      lastPersistedJsonByTab.delete(tabId);
      return;
    }
    const value = { pageUrl, sources, truncated: !!truncatedByTab.get(tabId), updatedAt: Date.now() };
    const dedupeJson = JSON.stringify({ pageUrl: value.pageUrl, sources: value.sources, truncated: value.truncated });
    if (lastPersistedJsonByTab.get(tabId) === dedupeJson) return;
    lastPersistedJsonByTab.set(tabId, dedupeJson);
    await local.set({ [key]: value });
  } catch (_) { /* Storage is a best-effort mirror. */ }
}
async function removePersistedTabSources(tabId) {
  lastPersistedJsonByTab.delete(tabId);
  try { await storageLocal()?.remove(tabSourcesKey(tabId)); } catch (_) { /* Best-effort. */ }
}
// Returns mergeTabSources' truncation result (true when the restored
// list is truncated), so GET_ACTIVE_SOURCES can OR the persisted
// signal into the final flag — the flag is cleared and recomputed
// from the live scan, so a persisted truncated:true would otherwise
// be lost when the live scan reports truncated:false.
async function rehydrateTabSources(tabId, pageUrl) {
  const local = storageLocal();
  if (!local || !pageUrl) return false;
  try {
    const entry = (await local.get(tabSourcesKey(tabId)))?.[tabSourcesKey(tabId)];
    if (!entry || entry.pageUrl !== pageUrl || !Array.isArray(entry.sources)) return false;
    return mergeTabSources(tabId, entry.sources, entry.truncated);
  } catch (_) { /* A stale or unreadable entry is simply ignored. */ return false; }
}

// Worker startup: rehydrate persisted detections for tabs that still
// show the same page; drop entries for closed tabs or navigated pages.
(async () => {
  const local = storageLocal();
  if (!local) return;
  try {
    const all = (await local.get(null)) || {};
    for (const [key, entry] of Object.entries(all)) {
      if (!key.startsWith(TAB_SOURCES_KEY_PREFIX)) continue;
      const tabId = Number(key.slice(TAB_SOURCES_KEY_PREFIX.length));
      if (!Number.isInteger(tabId)) continue;
      try {
        const tab = await api.tabs.get(tabId);
        if (tab?.url && entry?.pageUrl === tab.url && Array.isArray(entry.sources)) {
          mergeTabSources(tabId, entry.sources, entry.truncated);
        } else {
          await local.remove(key).catch(() => {});
        }
      } catch (_) {
        // Tab is gone; its stored entry is stale.
        await local.remove(key).catch(() => {});
      }
    }
  } catch (_) { /* Rehydrate is best-effort. */ }
})();

function enrichSource(item) {
  if (!item?.url) return item;
  const url = item.url;
  if (YOUTUBE_DASH_MANIFEST.test(url)) {
    return { ...item, kind: "DASH manifest", label: "YouTube video (DASH)", isYouTubeDash: true };
  }
  if (item.kind === "DASH manifest") {
    return { ...item, label: "DASH manifest" };
  }
  if (item.kind === "Direct media") {
    const segment = parseGoogleVideoSegment(url);
    if (segment) {
      const type = segment.mediaType === "audio" ? "Audio" : segment.mediaType === "video" ? "Video" : "Media";
      return { ...item, label: segment.itag ? type + " (itag " + segment.itag + ")" : type, mediaType: segment.mediaType, itag: segment.itag };
    }
  }
  return item;
}
function sourceRank(item) {
  if (item.kind === "DASH manifest") return item.isYouTubeDash ? 0 : 1;
  if (item.kind === "HLS playlist") return 2;
  if (item.kind === "Direct media") return item.mediaType === "video" ? 3 : item.mediaType === "audio" ? 4 : 5;
  return 6;
}
function sortSources(list) {
  return [...list].sort((a, b) => sourceRank(a) - sourceRank(b) || (a.discoveredAt || 0) - (b.discoveredAt || 0));
}
// YouTube service endpoints serve JSON/search data with an audio/video
// Content-Type (e.g. www.youtube.com/s/search/audio) — not media.
// They are not downloadable files, so they must never appear as
// "Direct media". The DASH-manifest check above runs first, so
// /api/manifest/dash is unaffected by this exclusion.
const YOUTUBE_SERVICE_PATH = /^\/(?:s|api|youtubei)\//i;
function isYouTubeServiceUrl(url) {
  try {
    const parsed = new URL(url);
    const host = parsed.hostname.toLowerCase();
    return (host === "youtube.com" || host.endsWith(".youtube.com") || host === "youtubei.googleapis.com")
      && YOUTUBE_SERVICE_PATH.test(parsed.pathname);
  } catch (_) { return false; }
}
function classifyNetworkResponse(url, headers) {
  if (!url || !/^https?:\/\//i.test(url)) return null;
  const contentType = (headers || []).find((header) => header.name?.toLowerCase() === "content-type")?.value?.toLowerCase() || "";
  // URL-pattern checks first (parity with content.js classify()):
  // an .m3u8/.mpd suffix or the YouTube DASH-manifest URL classifies
  // regardless of Content-Type.
  if (/\.m3u8(?:$|[?#])/i.test(url)) return "HLS playlist";
  // YouTube's DASH manifest has no .mpd suffix, and its Content-Type
  // is not relied on here: match the manifest URL pattern itself, so
  // detection works whichever Content-Type YouTube serves it with.
  if (YOUTUBE_DASH_MANIFEST.test(url)) return "DASH manifest";
  if (/\.mpd(?:$|[?#])/i.test(url)) return "DASH manifest";
  // Slice 2: the service-URL exclusion runs BEFORE any Content-Type
  // check. A YouTube service endpoint serving JSON with a video/* or
  // mpegurl Content-Type is not media — previously the m3u8
  // Content-Type check above it could classify such a response as
  // an HLS playlist (mergeTabSources dropped it as defense in depth,
  // but the classifier itself was wrong).
  if (isYouTubeServiceUrl(url)) return null;
  // Content-Type checks (extension-less manifests/segments): HLS
  // playlist types per the media-sniffing standard, DASH, then
  // generic video/audio. A Content-Type alone never overrides the
  // junk filter above.
  if (contentType.includes("application/x-mpegurl") || contentType.includes("application/vnd.apple.mpegurl")
    || contentType.includes("audio/mpegurl") || contentType.includes("audio/x-mpegurl")) return "HLS playlist";
  if (contentType.includes("application/dash+xml")) return "DASH manifest";
  if (NETWORK_SEGMENT_EXT.test(url)) return null;
  if (contentType.startsWith("video/") || contentType.startsWith("audio/")) return "Direct media";
  if (NETWORK_MEDIA_EXT.test(url)) return "Direct media";
  return null;
}
function recordNetworkSource(tabId, url, kind, extra = {}) {
  if (typeof tabId === "number" && tabId < 0) {
    // Slice 2: the site's service worker fetched this — no tab to
    // attribute it to. Dropping it loses real detections;
    // attributing it to a random tab is worse. Keep it unassigned;
    // GET_ACTIVE_SOURCES merges only the ones matching the active
    // tab's page (exact Referer match, initiator-origin fallback).
    recordUnassignedSource(url, kind, extra.referer, extra.initiator);
    return;
  }
  if (typeof tabId !== "number") return;
  // Re-enrich an existing entry too: a segment first seen by the DOM
  // scan arrives as a bare "Direct media" label, and only the network
  // observer knows its mime/itag.
  const previous = (sourcesByTab.get(tabId) || []).find((item) => item.url === url);
  mergeTabSources(tabId, [{ url, kind, label: previous?.label || kind, discoveredAt: previous?.discoveredAt || Date.now(), ...(extra.referer ? { referer: extra.referer } : {}) }], false);
  // Persist with the tab's current page URL (the manifest is observed
  // here, often before the popup ever opens, so the URL is looked up
  // rather than taken from a map that may not know this tab yet).
  try { api.tabs.get(tabId).then((tab) => persistTabSources(tabId, tab?.url)).catch(() => {}); }
  catch (_) { /* Tabs lookup is best-effort. */ }
}

// Slice 2: Referer capture. onSendHeaders records the Referer per
// requestId so the response handler can attach it to the source —
// many CDNs 403 without it, so later authenticated requests (Slice
// 5/6) need it. The map is bounded (FIFO eviction) and entries are
// dropped when their response is observed or the request errors,
// so it cannot grow without bound. No new permission: requestHeaders
// is an extraInfoSpec, not a permission (webRequest is declared).
const refererByRequestId = new Map();
const REFERER_MAP_MAX = 1000;
if (api.webRequest?.onSendHeaders) {
  api.webRequest.onSendHeaders.addListener((details) => {
    try {
      const referer = (details.requestHeaders || []).find((header) => header.name?.toLowerCase() === "referer")?.value || "";
      if (!referer) return;
      if (refererByRequestId.size >= REFERER_MAP_MAX) {
        const first = refererByRequestId.keys().next().value;
        if (first !== undefined) refererByRequestId.delete(first);
      }
      refererByRequestId.set(details.requestId, referer);
    } catch (_) { /* Referer capture is best-effort. */ }
  }, { urls: ["<all_urls>"], types: ["xmlhttprequest", "media", "other"] }, ["requestHeaders"]);
}
function takeReferer(requestId) {
  const referer = refererByRequestId.get(requestId) || "";
  refererByRequestId.delete(requestId);
  return referer;
}
if (api.webRequest?.onErrorOccurred) {
  api.webRequest.onErrorOccurred.addListener((details) => {
    refererByRequestId.delete(details.requestId);
  }, { urls: ["<all_urls>"] });
}

// Slice 2: unassigned (tabId === -1) sources. A service-worker
// fetch carries no tab, but it does carry an initiator origin and
// usually a Referer naming the page that triggered it. Entries are
// kept here (never in a random tab's list), expire after 5 minutes,
// and are merged into a tab only by GET_ACTIVE_SOURCES when they
// match that tab's page. Unassigned sources are NOT persisted:
// without a tab there is no page URL to rehydrate against.
const unassignedSources = [];
const UNASSIGNED_MAX = 100;
const UNASSIGNED_TTL_MS = 5 * 60 * 1000;
function recordUnassignedSource(url, kind, referer, initiator) {
  try {
    const now = Date.now();
    for (let i = unassignedSources.length - 1; i >= 0; i--) {
      if (now - unassignedSources[i].discoveredAt > UNASSIGNED_TTL_MS) unassignedSources.splice(i, 1);
    }
    if (unassignedSources.some((item) => item.url === url)) return;
    unassignedSources.push({ url, kind, label: kind, discoveredAt: now, referer: referer || "", initiator: initiator || "" });
    if (unassignedSources.length > UNASSIGNED_MAX) {
      unassignedSources.splice(0, unassignedSources.length - UNASSIGNED_MAX);
    }
  } catch (_) { /* Unassigned storage is best-effort. */ }
}
// Returns mergeTabSources' truncation result (true when the merged
// list is truncated), or false when nothing matched.
// Slice 3 MINOR (c): the 5-minute TTL is checked HERE too, not only
// when a new entry is recorded — a stale entry no longer merges on a
// later popup open in a quiet system; it is dropped instead.
// Slice 3 MINOR (b): the origin-only fallback applies only when
// exactly one tab of that origin is open. With two same-origin tabs
// the entry could belong to either, so it stays unassigned (the exact
// Referer path is unaffected — it is always correct).
async function mergeUnassignedForTab(tabId, pageUrl) {
  if (typeof tabId !== "number" || !pageUrl) return false;
  let pageOrigin = "";
  try { pageOrigin = new URL(pageUrl).origin; } catch (_) { return false; }
  const now = Date.now();
  const live = unassignedSources.filter((item) => now - item.discoveredAt <= UNASSIGNED_TTL_MS);
  unassignedSources.length = 0;
  unassignedSources.push(...live);
  let sameOriginTabCount = 0;
  try {
    const tabs = await api.tabs.query({});
    for (const tab of tabs || []) {
      try { if (tab?.url && new URL(tab.url).origin === pageOrigin) sameOriginTabCount++; } catch (_) {}
    }
  } catch (_) {
    // Tabs lookup failed: fail closed — origin-only matching is off,
    // exact-Referer matching still works.
    sameOriginTabCount = 2;
  }
  const originFallbackAllowed = sameOriginTabCount === 1;
  const matched = [];
  const remaining = [];
  for (const item of unassignedSources) {
    let refererUrl = "";
    try { refererUrl = item.referer ? new URL(item.referer).href : ""; } catch (_) {}
    const exact = !!refererUrl && refererUrl === pageUrl;
    let origin = "";
    try { origin = item.initiator ? new URL(item.initiator).origin : ""; } catch (_) {}
    const originMatch = originFallbackAllowed && origin && origin === pageOrigin;
    if (exact || originMatch) {
      matched.push(item);
      // Origin-only matches stay: another same-origin tab may own
      // them. Exact-Referer matches belong to exactly this page.
      if (!exact) remaining.push(item);
    } else {
      remaining.push(item);
    }
  }
  if (!matched.length) return false;
  unassignedSources.length = 0;
  unassignedSources.push(...remaining);
  return mergeTabSources(tabId, matched.map((item) => {
    const merged = { url: item.url, kind: item.kind, label: item.label, discoveredAt: item.discoveredAt };
    if (item.referer) merged.referer = item.referer;
    return merged;
  }), false);
}
if (api.webRequest?.onHeadersReceived) {
  api.webRequest.onHeadersReceived.addListener((details) => {
    const kind = classifyNetworkResponse(details.url, details.responseHeaders || []);
    if (kind) {
      recordNetworkSource(details.tabId, details.url, kind, {
        referer: takeReferer(details.requestId),
        initiator: details.initiator || details.originUrl || details.documentUrl || ""
      });
    } else {
      // No media: still drop the Referer entry so the map does not
      // hold entries for requests we will never attribute.
      takeReferer(details.requestId);
    }
  }, { urls: ["<all_urls>"], types: ["xmlhttprequest", "media", "other"] }, ["responseHeaders"]);
}
const lastTabBaseUrl = new Map();
api.tabs.onUpdated.addListener((tabId, changeInfo) => {
  let spaChanged = false;
  if (typeof changeInfo.url === "string") {
    const base = changeInfo.url.split("#")[0];
    const prev = lastTabBaseUrl.get(tabId);
    lastTabBaseUrl.set(tabId, base);
    if (prev && prev !== base) spaChanged = true;
  }
  if (changeInfo.status === "loading" || spaChanged) {
    sourcesByTab.delete(tabId);
    truncatedByTab.delete(tabId);
    ytdlpByTab.delete(tabId);
    removePersistedTabSources(tabId);
  }
});
api.commands?.onCommand.addListener(async (command) => {
  if (command !== "scan-media") return;
  const [tab] = await api.tabs.query({ active: true, currentWindow: true });
  if (!tab?.id) return;
  try {
    await api.scripting.executeScript({ target: { tabId: tab.id }, files: ["content.js"] });
    // 2b: SCAN_NOW was the one wait left unbounded here. A tab
    // whose content script takes the message but never answers
    // left the shortcut hanging; bound at 10 s like the
    // GET_ACTIVE_SOURCES scan above.
    await Promise.race([
      api.tabs.sendMessage(tab.id, { type: "SCAN_NOW" }),
      new Promise((resolve) => setTimeout(() => resolve(null), 10000))
    ]);
  } catch (_) { /* Browser-internal pages cannot be inspected. */ }
});
api.runtime.onInstalled?.addListener(() => {
  try { api.contextMenus.create({ id: "thunderload-download-link", title: "Download link with ThunderLoad", contexts: ["link"] }); }
  catch (_) { /* Already registered. */ }
});
api.contextMenus?.onClicked.addListener(async (info, tab) => {
  if (info.menuItemId !== "thunderload-download-link" || !info.linkUrl) return;
  const filename = safeFilenameFromUrl(info.linkUrl);
  const native = await requestEngine("download.start", { url: info.linkUrl, filename, referer: info.pageUrl || "" }, 30000, { userInitiated: true });
  if (native?.ok) {
    // F3: same as the three message handlers: a successful engine
    // download supersedes a stored failure and is tracked, so a
    // later failure of this job is attributed to this tab and URL.
    const jobId = native.data?.jobId || null;
    if (jobId) {
      if (typeof tab?.id === "number") jobTabById.set(jobId, tab.id);
      jobUrlById.set(jobId, info.linkUrl);
      jobPathById.set(jobId, native.path || "native");
      clearDownloadNotice();
    }
    return;
  }
  // M-29: the browser fallback here had no single-file gate at all:
  // right-clicking a .m3u8/.mpd link (or a segment URL) with the app
  // down downloaded the raw playlist/fragment in the browser. The
  // fallback goes through the same isSingleFileUrl gate the panel
  // path uses (mayBrowserFallback): a manifest or segment is
  // refused, never browser-downloaded, and no "Downloaded in the
  // browser" notice is recorded for it. The refusal error is the
  // same one the panel path returns for the same case
  // (nativeErrorMessage: the not-connected message when the host is
  // down), so the user is told the desktop app is needed.
  const pairingRefused = typeof native?.cause === "string" && native.cause.startsWith("pairing");
  // An outcome-unknown start may already be downloading in the
  // app; a browser copy would duplicate it. A pairing refusal
  // no longer reaches here as a pairing cause: requestEngine
  // already tried the native host for that tap.
  if (pairingRefused || native?.cause === "outcome-unknown" || !isSingleFileUrl(info.linkUrl)) {
    const error = nativeErrorMessage(native?.error) || NATIVE_NOT_CONNECTED_ERROR;
    recordDownloadNotice({ kind: "context-fallback", url: info.linkUrl, filename, ok: false, error });
    api.runtime.sendMessage({ type: "CONTEXT_DOWNLOAD_RESULT", result: { ok: false, error } }).catch(() => {});
    return;
  }
  try {
    const result = await browserDownload(info.linkUrl, filename);
    // m5: the toast only reaches an open popup, so the outcome is
    // also recorded for a later open, like every other fallback.
    if (result?.ok) recordDownloadNotice({ kind: "context-fallback", url: info.linkUrl, filename, ok: true, message: BROWSER_FALLBACK_MESSAGE });
    else recordDownloadNotice({ kind: "context-fallback", url: info.linkUrl, filename, ok: false, error: result?.error || "Browser download failed." });
    api.runtime.sendMessage({ type: "CONTEXT_DOWNLOAD_RESULT", result }).catch(() => {});
  } catch (error) {
    recordDownloadNotice({ kind: "context-fallback", url: info.linkUrl, filename, ok: false, error: error.message });
    api.runtime.sendMessage({ type: "CONTEXT_DOWNLOAD_RESULT", result: { ok: false, error: error.message } }).catch(() => {});
  }
});