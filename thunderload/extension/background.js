const api = globalThis.browser ?? chrome;
// ThunderLink (link.js): the direct connection to the desktop app
// on 127.0.0.1:47823, and the only transport to the engine.
// Chrome loads it with importScripts in the service worker;
// Firefox lists it as a background script before this file, so
// the namespace is already there.
if (!globalThis.ThunderLink && typeof importScripts === "function") {
  try { importScripts("link.js"); } catch (_) { /* Status reports the app as unreachable. */ }
}
const ThunderLink = globalThis.ThunderLink || null;
// getBrowserInfo is a Firefox-only API. The browser namespace
// alone is not a Firefox signal anymore, since Chrome exposes
// every extension API under browser too.
const IS_FIREFOX = typeof globalThis.browser?.runtime?.getBrowserInfo === "function";
const jobTabById = new Map();
// The URL the panel can match a stored failure against, per job.
// Set wherever jobTabById is set; cleared with it on terminal
// events and tab close.
const jobUrlById = new Map();
const sourcesByTab = new Map();
const truncatedByTab = new Map();
const MAX_SOURCES_PER_TAB = 100;
// When each tab last navigated (full load or SPA URL change).
// Sub-frame findings older than this belong to the page the tab
// left: a frame that survives top-level SPA navigation cannot
// see that navigation itself, so its stale entries are dropped
// here instead of merging back into the new page's list.
const tabNavigatedAt = new Map();
function basePageUrl(url) { return String(url || "").split("#")[0]; }
// The base page URL each tab was last seen on. Recorded from
// every observation of the tab (navigation events, popup reads,
// content messages, network lookups, storage rehydrate), not
// only tabs.onUpdated: after a worker restart the first SPA
// navigation would otherwise look like a first sighting and the
// previous page's list would survive into the new page.
const lastTabBaseUrl = new Map();
// Records the page a tab is on now. A different page than the
// one recorded clears the tab's list, so media found on the
// page the tab left cannot merge into the new page's list.
// With nothing recorded yet, a list whose entries are all
// stamped for other pages is just as stale, so it clears too;
// a list stamped for this page is kept, which is the worker
// restart case where the tab never moved.
function noteTabPage(tabId, url) {
  const base = basePageUrl(url);
  if (typeof tabId !== "number" || !base) return false;
  const prev = lastTabBaseUrl.get(tabId);
  if (prev === base) return false;
  lastTabBaseUrl.set(tabId, base);
  const existing = sourcesByTab.get(tabId) || [];
  const stale = prev !== undefined
    || (existing.length > 0 && !existing.some((item) => basePageUrl(item.tabPage) === base));
  if (!stale) return false;
  tabNavigatedAt.set(tabId, Date.now());
  sourcesByTab.delete(tabId);
  truncatedByTab.delete(tabId);
  ytdlpByTab.delete(tabId);
  removePersistedTabSources(tabId);
  return true;
}
// Drops entries stamped for a page other than the given one
// from the tab's list and returns what is left. Entries carry
// the tab page they were found on (tabPage, stamped at merge
// time); an entry without a stamp has no page evidence against
// it and stays. This is the backstop on every read and write,
// so a list is only ever returned or persisted for its page.
function scopeTabSources(tabId, url) {
  const base = basePageUrl(url);
  const list = sourcesByTab.get(tabId) || [];
  if (!base) return list;
  const kept = list.filter((item) => !item.tabPage || basePageUrl(item.tabPage) === base);
  if (kept.length !== list.length) sourcesByTab.set(tabId, kept);
  return kept;
}

// Slice 3: yt-dlp routing for YouTube/social pages (option b —
// neither tool is bundled; both download on first use from Settings).
// The extension never downloads YouTube itself: it sends the PAGE URL
// to the desktop app, which runs yt-dlp and returns formats. The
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

// Fix 3: the ThunderLoad app is required for Direct media. A
// googlevideo segment downloaded by the browser is one
// audio/video chunk, not the video, so there is no silent
// browser fallback: a missing app or a declined pairing
// surfaces a plain error naming the next step instead. The one
// exception is the PR 2 standalone fallback for a direct single
// file, below.
const APP_NOT_CONNECTED_ERROR = "ThunderLoad app is not connected. Open the ThunderLoad desktop app, then tap Connect in the extension and choose Allow in the app.";
// A connection failure is one the user fixes by opening or
// connecting the app, not by picking another quality: the app
// silent, pairing declined or unanswered, or a call that timed
// out. Media failures (login-gated, gone, server error) do not
// match, so they never offer a connect step that cannot help.
function isAppConnectionError(message) {
  return /app is not running|app stopped answering|not connected|connect this browser|identity changed|pairing was declined|nobody answered in the ThunderLoad app|check the ThunderLoad app and tap Allow|timed out|taking too long to answer/i.test(String(message || ""));
}
function engineErrorMessage(message) {
  const text = String(message || "");
  if (/timed out|taking too long/i.test(text)) {
    return "The ThunderLoad desktop app is taking too long to answer. Wait a few seconds and try again. If it keeps happening, restart the desktop app.";
  }
  return text || APP_NOT_CONNECTED_ERROR;
}

// PR 2 fallback, shared sentence: every browser-fallback outcome
// (panel, intercept queue, context menu) reports this same line,
// so the user always knows the file is coming from the browser,
// not the engine, and what to do about it. It says started, not
// downloaded: browserDownload resolves when Chrome creates the
// download, it can still fail or be cancelled after that, and
// the stored notice is shown again on later opens.
const BROWSER_FALLBACK_MESSAGE = "Download started in the browser. Connect the desktop app for engine downloads.";

// URLs of browser downloads this extension started itself, with
// the filename each one was started under. The interceptor skips
// a marked URL once, so a fallback or subtitle download is never
// cancelled and re-routed to the app. Chrome leaves byExtensionId
// empty on the onCreated snapshot, so this mark is the only guard
// that works there. The filename rides along because the
// filename-determination listener below has to hand it back:
// registering that listener makes Chrome name the download from
// the server response and drop the name passed to
// downloads.download, so the chosen name only survives if the
// listener suggests it again. Marks queue per URL, so two own
// downloads of one URL under different names each keep theirs.
// A mark is added before the download starts because the events
// can fire before the download call resolves; the timeout clears
// a mark whose event never fires, so a later manual download of
// the same URL is skipped for a minute at most, and skipping
// only means it downloads in the browser anyway.
const fallbackUrls = new Map();
function markFallbackUrl(url, filename) {
  const marks = fallbackUrls.get(url) || [];
  const mark = { filename: filename || "" };
  marks.push(mark);
  fallbackUrls.set(url, marks);
  return mark;
}
function takeFallbackMark(url) {
  const marks = fallbackUrls.get(url);
  if (!marks || !marks.length) return null;
  const mark = marks.shift();
  if (!marks.length) fallbackUrls.delete(url);
  return mark;
}
function dropFallbackMark(url, mark) {
  const marks = fallbackUrls.get(url);
  if (!marks) return;
  const at = marks.indexOf(mark);
  if (at >= 0) marks.splice(at, 1);
  if (!marks.length) fallbackUrls.delete(url);
}

async function browserDownload(url, filename) {
  const mark = markFallbackUrl(url, filename);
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
  } finally {
    setTimeout(() => dropFallbackMark(url, mark), 60000);
  }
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
// One job event from the link stream, in the shape the popup
// and panel consume ({ event: "download.progress", jobId,
// progress }). Only jobs this extension started are forwarded,
// so a download started in the desktop app never toasts or
// records a failure here as if the browser had started it.
function handleEngineEvent(message) {
  // m6: a download failure is recorded even when nobody is
  // listening, so the popup/panel can show it on a later open.
  if (message?.event === "download.error") {
    recordDownloadNotice({ kind: "download-error", jobId: message.jobId || null, tabId: jobTabById.get(message.jobId) ?? null, url: jobUrlById.get(message.jobId) || null, error: message.error || "Download failed.", detail: message.detail || null });
  }
  if (message?.event === "download.complete" && message?.jobId) void clearDownloadNoticeForJob(message.jobId);
  api.runtime.sendMessage({ type: "ENGINE_EVENT", event: message }).catch(() => {});
  // F3: intercept and context-menu downloads are tracked by URL
  // only (no tab to forward to), so the terminal cleanup must
  // cover a job that is in jobUrlById but not jobTabById, or the
  // URL entry leaks and a later failure keeps attributing to it.
  if (message?.jobId && (jobTabById.has(message.jobId) || jobUrlById.has(message.jobId))) {
    const tabId = jobTabById.get(message.jobId);
    if (typeof tabId === "number") api.tabs?.sendMessage?.(tabId, { type: "ENGINE_EVENT", event: message })?.catch?.(() => {});
    if (message.event === "download.complete" || message.event === "download.error" || message.event === "download.cancelled") {
      jobTabById.delete(message.jobId);
      jobUrlById.delete(message.jobId);

    }
  }
  if (message?.event === "ytdlp.tool_progress" && typeof api.tabs?.query === "function") {
    api.tabs.query({ active: true }).then((tabs) => {
      for (const tab of tabs || []) {
        if (typeof tab?.id === "number") {
          api.tabs?.sendMessage?.(tab.id, { type: "ENGINE_EVENT", event: message })?.catch?.(() => {});
        }
      }
    }).catch(() => {});
  }
}

// Builds the session handoff for one download URL: the browser's
// cookies for that URL only, `cookies.getAll({ url })` is
// URL-scoped, never a broad cookie read, plus the browser
// user-agent. A cookie whose name or value cannot appear in a
// Cookie header (control chars, `; , " \` or whitespace, per
// RFC 6265) is skipped, matching the engine's validation: a
// malformed cookie is dropped, never sent. Returns null when
// there is nothing to hand off (or the cookies permission is
// unavailable), so the download proceeds without a session.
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
// ThunderLink routing. Every engine action (inspect, download,
// subtitles, yt-dlp tools) goes through requestEngine, which
// talks to the app over the link. The choice rules themselves
// live in link.js (choosePath) so they are unit tested; this
// section owns the state around them: the token, the health
// cache, the status the popup and panel show, the live job list,
// and the event stream.
//
// Pairing starts only from a user action (a Download tap, the
// Connect button). Automatic inspects and intercepted-download
// retries never pop the Allow dialog; without a token they
// report pairing-needed and start nothing.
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
let linkHealthCache = { at: 0, ok: false, version: "", proofFailed: false };
// Only the newest health check may write the cache: checks
// overlap (alarm, status reads, a navigation that found the
// answer stale), and a slow older answer landing last would
// make the cache claim the opposite of the current state.
let linkHealthSeq = 0;
let linkTokenKnown = false;
// Loaded separates "no token" from "not read yet": the Firefox
// navigation decision is synchronous and must not cancel on a
// token state this worker has not loaded, or keep cancelling
// on one that was cleared. Every token read, save and clear
// goes through noteTokenKnown or the storage listener below.
let linkTokenLoaded = false;
function noteTokenKnown(hasToken) {
  linkTokenKnown = !!hasToken;
  linkTokenLoaded = true;
}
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
    noteTokenKnown(false);
    linkJobsById.clear();
    void refreshLinkStatus({ force: true });
  },
  onSocketState: (connected) => {
    if (!connected) {
      // An authenticated stream dropping may mean the app
      // closed, so the health answer stops being trusted until
      // the next refresh proves the app is answering. A drop
      // from clearing the token needs no such mark: the token
      // state already keeps navigations with the browser.
      if (linkTokenKnown) { linkHealthSeq += 1; linkHealthCache.at = 0; }
      return;
    }
    // The stream authenticated: the app is answering and it
    // accepted this browser's token, which is a fresher health
    // and token answer than either cache held.
    noteTokenKnown(true);
    linkHealthSeq += 1;
    linkHealthCache = { at: Date.now(), ok: true, version: linkHealthCache.version, proofFailed: false };
    // The stream is up: fill any gap from while the worker was
    // asleep, and retry intercepted downloads that were waiting
    // for the app.
    void refreshLinkJobs();
    flushInterceptQueue();
  }
}) : null;
// A token saved or cleared in storage updates the flag at
// once, including a clear after a 401 where the token was
// never loaded into this worker and onAuthLost does not fire.
if (ThunderLink) {
  api.storage?.onChanged?.addListener((changes, area) => {
    if (area !== "local" || !changes
      || !Object.prototype.hasOwnProperty.call(changes, ThunderLink.LINK_TOKEN_KEY)) return;
    const stored = changes[ThunderLink.LINK_TOKEN_KEY].newValue;
    // Paired means the pinned server proof key is stored beside
    // the token; a token alone, paired before proof keys
    // existed, must re-pair before anything is sent with it.
    noteTokenKnown(!!(stored && typeof stored.token === "string" && stored.token
      && typeof stored.browserId === "string" && stored.browserId
      && typeof stored.serverProofKey === "string" && stored.serverProofKey));
  });
}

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
  if (typeof api.tabs?.query === "function") {
    api.tabs.query({}).then((tabs) => {
      for (const tab of tabs || []) {
        if (typeof tab?.id === "number") api.tabs?.sendMessage?.(tab.id, message)?.catch?.(() => {});
      }
    }).catch(() => {});
  }
}
async function refreshLinkHealth(force = false) {
  if (!linkClient) return { ok: false, version: "", proofFailed: false };
  if (!force && Date.now() - linkHealthCache.at < 1500) return linkHealthCache;
  const seq = ++linkHealthSeq;
  const health = await linkClient.health();
  const answer = { at: Date.now(), ok: health.ok, version: health.version || "", proofFailed: health.proofFailed === true };
  if (seq === linkHealthSeq) linkHealthCache = answer;
  return answer;
}
// Recomputes the status the popup and panel show, from the
// health answer and this browser's token: connected,
// pairing-needed, proof-failed when something answered but
// did not prove the pinned app identity, or app-not-running.
async function refreshLinkStatus({ force = false } = {}) {
  if (!linkClient) return linkStatusCache;
  const health = await refreshLinkHealth(force);
  const hasToken = await linkClient.hasToken();
  noteTokenKnown(hasToken);
  const next = ThunderLink.linkStatusFrom({
    healthOk: health.ok,
    hasToken,
    pairing: linkClient.isPairing(),
    proofFailed: health.proofFailed === true
  });
  const changed = next.state !== linkStatusCache.state || next.path !== linkStatusCache.path;
  linkStatusCache = { ...next, appVersion: health.version || "", text: ThunderLink.LINK_STATUS_TEXT[next.state] };
  if (linkStatusCache.state === "connected") void linkClient.connectEvents();
  if (changed) broadcastLinkStatus();
  return linkStatusCache;
}
async function refreshLinkJobs() {
  if (!linkClient) return;
  const hasToken = await linkClient.hasToken();
  noteTokenKnown(hasToken);
  if (!hasToken) return;
  const result = await linkClient.listJobs();
  if (!result.ok) {
    if (result.cause === "unauthorized" || result.cause === "proof-failed") void refreshLinkStatus({ force: true });
    return;
  }
  const seen = new Set();
  for (const job of result.jobs) {
    if (!job || typeof job.id !== "string") continue;
    seen.add(job.id);
    const previous = linkJobsById.get(job.id);
    linkJobsById.set(job.id, { ...job, speedBps: previous?.speedBps ?? null });
    // The app emits download-queued before the start reply that
    // lets this worker track the job, so that event can pass
    // before the panel knows the job id. Re-report a tracked
    // queued job from the list itself; the panel phase it sets
    // is idempotent.
    if (job.state === "Queued" && (jobTabById.has(job.id) || jobUrlById.has(job.id))) {
      handleEngineEvent({ event: "download.queued", jobId: job.id });
    }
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
// through handleEngineEvent.
function handleLinkEvent(event) {
  if (event?.event === "ytdlp.tool_progress") { handleEngineEvent(event); return; }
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
  } else if (event.event === "download.progress" || event.event === "download.queued") {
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
    noteTokenKnown(true);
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
// One engine action over the link. The reply keeps the shape
// callers handle ({ ok, data, error, detail, toolsMissing,
// cause }) plus a path field. A pairing refusal runs nothing:
// the reply names the refusal, the status stays
// pairing-needed, and the next user tap offers pairing again.
async function requestEngine(action, payload = {}, timeoutMs = 30000, { userInitiated = false, pairingBudget = null } = {}) {
  const mappedProbe = ThunderLink ? ThunderLink.mapActionToLink(action, payload) : null;
  if (!linkClient || !mappedProbe) {
    return { ok: false, cause: "unsupported", error: "This action is not available in this build.", path: "link" };
  }
  // A work-starting action gets a fresh health check, never the
  // cached one. Once a start is sent, a lost answer can only be
  // reported as outcome-unknown, so the closed-app answer (and
  // the browser fallback it earns) has to be settled here,
  // before anything is sent. A cached "app is up" from before
  // the app closed would send the start into a dead port and
  // lose that fallback for no reason.
  const health = await refreshLinkHealth(ThunderLink.startsWork(action));
  const hasToken = await linkClient.hasToken();
  noteTokenKnown(hasToken);
  const path = ThunderLink.choosePath({ healthOk: health.ok, hasToken, userInitiated, linkSupported: true, proofFailed: health.proofFailed === true });
  if (path === "proof-failed") {
    // Something answered but did not prove the pinned app
    // identity. Nothing authenticated is sent and no pairing
    // starts from this action: replacing the pin is the
    // deliberate Connect again tap in the popup or panel,
    // after the identity-changed line. No browser fallback
    // either, the app may be running under a new identity.
    void refreshLinkStatus({ force: true });
    return { ok: false, cause: "proof-failed", error: ThunderLink.LINK_STATUS_TEXT["proof-failed"], path: "link" };
  }
  if (path === "app-not-running") {
    void refreshLinkStatus({ force: true });
    return { ok: false, cause: "app-not-running", error: ThunderLink.LINK_STATUS_TEXT["app-not-running"], path: "link" };
  }
  if (path === "pairing-needed") {
    void refreshLinkStatus({ force: true });
    return { ok: false, cause: "pairing-needed", error: ThunderLink.LINK_STATUS_TEXT["pairing-needed"], path: "link" };
  }
  if (path === "pair-then-link") {
    // A bulk run carries one pairing budget across its items, so
    // a declined prompt is never shown again for the next item.
    if (pairingBudget?.attempted) {
      void refreshLinkStatus({ force: true });
      return { ok: false, cause: "pairing-needed", error: ThunderLink.LINK_STATUS_TEXT["pairing-needed"], path: "link" };
    }
    if (pairingBudget) pairingBudget.attempted = true;
    const paired = await pairLink();
    if (!paired.ok) {
      return { ok: false, error: paired.error, cause: paired.cause, path: "link" };
    }
  }
  const runLink = async () => {
    // The session bundle is captured for the URL the app will
    // fetch first: the master playlist for HLS/DASH, the page
    // for yt-dlp, the file itself for a direct download. The
    // app validates the bundle against that URL.
    const sessionUrl = payload.masterUrl || payload.url || payload.playlistUrl;
    const withSession = sessionUrl ? { ...payload, session: await sessionForUrl(sessionUrl) } : payload;
    const mapped = ThunderLink.mapActionToLink(action, withSession);
    return linkClient.requestMapped(action, mapped, timeoutMs);
  };
  let reply = await runLink();
  if (!reply.ok && reply.cause === "unauthorized") {
    // The token was revoked or replaced. A user action pairs
    // again and retries once; an automatic action reports
    // pairing-needed so the status line asks for pairing
    // instead of popping an Allow dialog nobody asked for.
    if (userInitiated && !pairingBudget?.attempted) {
      if (pairingBudget) pairingBudget.attempted = true;
      const paired = await pairLink();
      if (!paired.ok) {
        return { ok: false, error: paired.error, cause: paired.cause, path: "link" };
      }
      reply = await runLink();
    } else {
      void refreshLinkStatus({ force: true });
      return { ok: false, cause: "pairing-needed", error: ThunderLink.LINK_STATUS_TEXT["pairing-needed"], path: "link" };
    }
  }
  if (!reply.ok && (reply.cause === "app-not-running" || reply.cause === "proof-failed" || reply.cause === "outcome-unknown")) {
    // The app answered health, then stopped. No retry: a
    // download start may already have been accepted before the
    // connection dropped, and starting it again would download
    // the file twice.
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
    noteTokenKnown(hasToken);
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
// the caller already makes (the app not running); nothing
// new is probed.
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
function safePathname(candidate) {
  try { return new URL(candidate).pathname; } catch (_) { return ""; }
}
function safeSearch(candidate) {
  try { return new URL(candidate).search; } catch (_) { return ""; }
}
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

async function quickDownloadMedia({ url, kind, pageUrl, filename, selectedVariant, forceDirect = false, pairingBudget = null, quietNotice = false }) {
  const name = filename || safeFilenameFromUrl(url, kind === "HLS playlist" ? "video.mp4" : "download.bin");

  async function browserFallbackDownload(candidate, fallbackName) {
    const downloaded = await browserDownload(candidate, fallbackName);
    if (!downloaded?.ok) {
      if (!quietNotice) recordDownloadNotice({ kind: "browser-fallback", url: candidate, filename: fallbackName, ok: false, error: downloaded?.error || APP_NOT_CONNECTED_ERROR });
      return { ok: false, cause: "browser-download-failed", error: downloaded?.error || APP_NOT_CONNECTED_ERROR };
    }
    if (!quietNotice) recordDownloadNotice({ kind: "browser-fallback", url: candidate, filename: fallbackName, ok: true, message: BROWSER_FALLBACK_MESSAGE });
    return { ok: true, browserDownload: true, message: BROWSER_FALLBACK_MESSAGE };
  }
  function mayBrowserFallback(candidate) {
    return kind === "Direct media" && !selectedVariant && isSingleFileUrl(candidate);
  }

  // Fix 3: no silent browser fallback. A "Direct media" entry is
  // often one googlevideo DASH segment, a single audio or video
  // chunk, not the video, so downloading it in the browser
  // produced the audio-only bug with no error at all. Every path
  // below either starts the download in the ThunderLoad app or
  // returns a clear error naming the next step. The only
  // browser-download path left is the PR 2 standalone fallback
  // for a direct single file when the app is not running.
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
    const inspected = await requestEngine("video.inspect", { url, referer: pageUrl || "" }, 30000, { userInitiated: true, pairingBudget });
    if (!inspected?.ok) {
      // PR 2: the inspect failed because the app is not running,
      // not because the media is bad. A direct single file may
      // fall back to the browser; any other failure keeps the
      // error, so a manifest never falls back and a declined
      // pairing is never bypassed silently.
      if (inspected?.cause === "app-not-running" && mayBrowserFallback(url)) return browserFallbackDownload(url, name);
      return { ok: false, cause: inspected?.cause || null, error: engineErrorMessage(inspected?.error || "Could not inspect this media source."), detail: inspected?.detail || null };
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
  // The inspect alone does not prove a single file: a lone
  // segment answers its probe as video/mp4, so a segment shaped
  // URL the inspect picked is refused here, the same guard the
  // popup applies. A chosen variant or an explicit Download
  // anyway is the user overruling it, so those pass.
  if (action === "download.start" && !selectedVariant && !forceDirect
    && (parseGoogleVideoSegment(selected.url) || SEGMENT_PATH.test(safePathname(selected.url)) || SEGMENT_QUERY.test(safeSearch(selected.url)))) {
    return { ok: false, cause: "segment", error: "This looks like a single chunk of a streamed video, not the whole file, so it was not downloaded." };
  }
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
  }, 30000, { userInitiated: true, pairingBudget });
  if (result?.ok) {
    // jobId lets the panel show live progress for this download:
    // the app reports download.progress events with the same
    // jobId, and the panel matches them to this start.
    return { ok: true, jobId: result.data?.jobId || null, path: result.path || "link", message: selected.quality && variants.length > 1
      ? "Downloading " + selected.quality + " in ThunderLoad."
      : "Download started in ThunderLoad." };
  }
  // The app closed between the inspect and the start, and the
  // health check caught it before the start was sent. A direct
  // single-file start (download.start, never an HLS/DASH action,
  // kind Direct media, no selected variant) may fall back to the
  // browser; anything else keeps the error.
  // An outcome-unknown start is never in this branch: the app
  // may already be downloading the file, and a browser copy
  // would duplicate it.
  if (result?.cause === "app-not-running" && action === "download.start" && mayBrowserFallback(selected.url)) {
    return browserFallbackDownload(selected.url, safeFilenameFromUrl(selected.url, name));
  }
  return { ok: false, cause: result?.cause || null, error: engineErrorMessage(result?.error || "ThunderLoad could not start this download."), detail: result?.detail || null, toolsMissing: normalizeMissingTool(result?.toolsMissing) };
}

// Download interception: browser downloads go through
// ThunderLoad instead of the browser, where the app can repeat
// the request on its own. Only a closed app hands the file back
// to the browser (see the queue below); any other failure stops
// with a stored notice. Own downloads (started by this
// extension, e.g. the context-menu fallback) are never
// intercepted, that would loop forever. Incognito, non-http(s)
// and other extensions' downloads stay with the browser: another
// extension may have started its download with a method or
// headers of its own, and none of that is visible here.
//
// The decision runs at filename determination where the browser
// offers it (Chrome). At onCreated the item carries the final
// URL after redirects but no filename yet, so reading the name
// there hands the app a URL-derived guess instead of the
// server-provided Content-Disposition name. The determination
// event carries both, and the download cannot complete until
// the listener answers, so the checks below can run first and
// the cancel lands before any file is finished. Bytes can still
// arrive while the answer is held, they are discarded with the
// cancelled download. Firefox has no determination event, so
// there the decision runs at onCreated and the name is whatever
// the item carries at that point, which can still be the
// URL-derived one. That is a Firefox limit, not a choice.
//
// The app is handed the final URL, the address that actually
// served the file, with the page referer and the session bundle
// captured for that URL. Repeating the original address would
// make the app re-walk a redirect chain that may need the
// browser's cookies on the first hop, which the origin-pinned
// session bundle would not send to the file's origin anyway.
// The original address is kept on the queue entry for the
// closed-app browser fallback, where repeating the user's own
// GET is the faithful retry and can mint a fresh redirect.
const INTERCEPT_SETTING_KEY = "interceptBrowserDownloads";
let interceptEnabled = true;
// The download decision waits for interceptReady, so the
// default above only stands when storage cannot be read. The
// Firefox navigation decision cannot wait, so it also checks
// the loaded flag: a navigation in the first moments after a
// worker start is left with the browser rather than cancelled
// against a stored off setting nobody has read yet.
let interceptSettingLoaded = false;
const interceptReady = (api.storage?.local?.get({ [INTERCEPT_SETTING_KEY]: true }) || Promise.resolve({}))
  .then((stored) => {
    interceptEnabled = stored?.[INTERCEPT_SETTING_KEY] !== false;
    interceptSettingLoaded = true;
  })
  .catch(() => {});
api.storage?.onChanged?.addListener((changes, area) => {
  if (area === "local" && changes && Object.prototype.hasOwnProperty.call(changes, INTERCEPT_SETTING_KEY)) {
    interceptEnabled = changes[INTERCEPT_SETTING_KEY].newValue !== false;
    interceptSettingLoaded = true;
  }
});
function downloadsCancel(id) {
  if (globalThis.browser && typeof globalThis.browser.downloads?.cancel === "function") return globalThis.browser.downloads.cancel(id);
  return new Promise((resolve) => { api.downloads.cancel(id, () => resolve()); });
}
function downloadsErase(id) {
  // Erase takes a query, not an id: passing the bare number
  // quietly erases nothing and leaves the cancelled entry in
  // the browser's download list.
  if (globalThis.browser && typeof globalThis.browser.downloads?.erase === "function") return globalThis.browser.downloads.erase({ id });
  return new Promise((resolve) => { api.downloads.erase({ id }, () => resolve()); });
}
function downloadsSearch(id) {
  if (globalThis.browser && typeof globalThis.browser.downloads?.search === "function") return globalThis.browser.downloads.search({ id });
  return new Promise((resolve) => { api.downloads.search({ id }, (items) => resolve(items || [])); });
}
function cleanDownloadFilename(name, fallback) {
  const cleaned = String(name || "").replace(/[\\/:*?"<>|\u0000-\u001f]/g, "_").slice(0, 180);
  return cleaned || fallback;
}
function downloadFilename(item, url) {
  const fromItem = String(item?.filename || "").split(/[\\/]/).pop() || "";
  return cleanDownloadFilename(fromItem, safeFilenameFromUrl(url, "download.bin"));
}
function urlHasCredentials(url) {
  try {
    const parsed = new URL(url);
    return !!(parsed.username || parsed.password);
  } catch (_) { return false; }
}
function urlWithoutCredentials(url) {
  try {
    const parsed = new URL(url);
    parsed.username = "";
    parsed.password = "";
    return parsed.href;
  } catch (_) { return String(url || ""); }
}

// Requests the app cannot repeat: a non-GET method carries a
// body and an Authorization header carries a credential, and
// the downloads API exposes neither. The only place either is
// visible is the request itself, so navigation requests are
// observed as they are sent and the ones that need their
// original request are remembered by URL for a few minutes,
// long enough for a slow server to answer and turn the request
// into a download. Only the method and the header names are
// read, never a header value, and nothing here is stored or
// sent anywhere. A redirect hop of a remembered request is
// remembered too, so a form submission that redirects to the
// file still matches the download it becomes. Matching is by
// URL, so a plain GET of an address that was submitted to
// minutes earlier is left with the browser as well; that is
// the safe direction, the file still downloads, and the notice
// says why. What this cannot see stays a limit: a download
// another extension started through the downloads API never
// crosses webRequest (those are skipped by byExtensionId), a
// custom header a service worker or another extension added is
// not recognised, and a worker restart between the request and
// the download forgets the observation. Sign-in challenges are
// observed separately below: the browser answers a challenge
// below webRequest, so the credentials the user types never
// appear here, but the challenge itself does, and the
// challenged address is remembered the same way. Credentials
// carried in the download address itself are visible and are
// checked at the decision as well.
const ORIGINAL_REQUEST_TTL_MS = 10 * 60 * 1000;
const ORIGINAL_REQUEST_MAX = 200;
const originalRequestUrls = new Map();
const originalRequestIds = new Map();
function rememberOriginalRequest(url, requestId, authChallenged = false) {
  const now = Date.now();
  for (const [key, entry] of originalRequestUrls) {
    if (now - entry.at >= ORIGINAL_REQUEST_TTL_MS) originalRequestUrls.delete(key);
  }
  const key = url ? urlWithoutCredentials(url) : "";
  const existing = key ? originalRequestUrls.get(key) : null;
  if (key && !existing) {
    while (originalRequestUrls.size >= ORIGINAL_REQUEST_MAX) {
      const oldest = originalRequestUrls.keys().next().value;
      if (oldest === undefined) break;
      originalRequestUrls.delete(oldest);
    }
  }
  // The sign-in flag survives a later plain re-observation of
  // the same address, so the stored notice can still name the
  // reason the browser kept the download.
  if (key) {
    originalRequestUrls.set(key, { at: now, auth: authChallenged || existing?.auth === true });
  }
  if (requestId) {
    while (originalRequestIds.size >= ORIGINAL_REQUEST_MAX) {
      const oldest = originalRequestIds.keys().next().value;
      if (oldest === undefined) break;
      originalRequestIds.delete(oldest);
    }
    originalRequestIds.set(requestId, now);
  }
}
function needsOriginalRequest(url, finalUrl) {
  const now = Date.now();
  for (const candidate of [url, finalUrl]) {
    if (!candidate) continue;
    const entry = originalRequestUrls.get(urlWithoutCredentials(candidate));
    if (entry && now - entry.at < ORIGINAL_REQUEST_TTL_MS) return true;
  }
  return false;
}
function wasAuthChallenged(url, finalUrl) {
  const now = Date.now();
  for (const candidate of [url, finalUrl]) {
    if (!candidate) continue;
    const entry = originalRequestUrls.get(urlWithoutCredentials(candidate));
    if (entry?.auth && now - entry.at < ORIGINAL_REQUEST_TTL_MS) return true;
  }
  return false;
}
if (api.webRequest?.onSendHeaders) {
  try {
    api.webRequest.onSendHeaders.addListener((details) => {
      try {
        const headerNames = (details.requestHeaders || []).map((header) => header.name);
        const needsOriginal = ThunderLink
          ? ThunderLink.requestNeedsOriginalRequest(details.method, headerNames)
          : String(details.method || "GET").toUpperCase() !== "GET";
        if (needsOriginal || originalRequestIds.has(details.requestId)) {
          rememberOriginalRequest(details.url, details.requestId);
        }
      } catch (_) { /* Observation is best-effort. */ }
    }, { urls: ["<all_urls>"], types: ["main_frame", "sub_frame", "other"] }, ["requestHeaders"]);
  } catch (_) { /* A permission error must never kill the worker. */ }
}
// A sign-in challenge (401 or 407) means the request needs
// credentials only the browser holds: typed into its prompt,
// saved in its password store, or supplied for a proxy. The
// app has none of them, so the challenged address is
// remembered like any other request it cannot repeat, and a
// matching download stays with the browser instead of being
// cancelled here and failing with 401 in the app. This
// listener only observes: it is registered without a blocking
// option, so it cannot supply credentials or cancel the
// challenge in either browser, and it reads only the address
// and the request id. Firefox reuses the request id when the
// authenticated request restarts and Chrome assigns a new one,
// so a redirect hop after a challenge is matched by the
// remembered address as well as by id, in onBeforeRedirect
// below. Where the decision runs before the request is sent
// (the Firefox media-navigation path), a first challenge on
// that navigation is still unseen when the decision is made;
// the observation helps there only when an earlier challenge
// for the same address is already remembered. Where the
// decision runs after the response arrives, as it does for a
// browser download, the challenge has already been observed.
if (api.webRequest?.onAuthRequired) {
  try {
    api.webRequest.onAuthRequired.addListener((details) => {
      try {
        rememberOriginalRequest(details.url, details.requestId, true);
      } catch (_) { /* Observation is best-effort. */ }
    }, { urls: ["<all_urls>"], types: ["main_frame", "sub_frame", "other"] });
  } catch (_) { /* A permission error must never kill the worker. */ }
}
if (api.webRequest?.onBeforeRedirect) {
  try {
    api.webRequest.onBeforeRedirect.addListener((details) => {
      try {
        if (originalRequestIds.has(details.requestId) || needsOriginalRequest(details.url, "")) {
          rememberOriginalRequest(details.redirectUrl, details.requestId, wasAuthChallenged(details.url, ""));
        }
      } catch (_) { /* Observation is best-effort. */ }
    }, { urls: ["<all_urls>"], types: ["main_frame", "sub_frame", "other"] });
  } catch (_) { /* A permission error must never kill the worker. */ }
}
for (const eventName of ["onCompleted", "onErrorOccurred"]) {
  if (!api.webRequest?.[eventName]) continue;
  try {
    api.webRequest[eventName].addListener((details) => {
      originalRequestIds.delete(details.requestId);
    }, { urls: ["<all_urls>"], types: ["main_frame", "sub_frame", "other"] });
  } catch (_) { /* A permission error must never kill the worker. */ }
}

const INTERCEPT_SKIPPED_MESSAGE = "Download started in the browser. This download needs the original browser request, so ThunderLoad cannot repeat it in the app.";
const INTERCEPT_AUTH_SKIPPED_MESSAGE = "Download started in the browser. This download needed sign-in credentials, so ThunderLoad cannot repeat it in the app.";
function recordInterceptSkipped(url, filename, message = INTERCEPT_SKIPPED_MESSAGE) {
  recordDownloadNotice({
    kind: "intercept-skipped",
    url: urlWithoutCredentials(url),
    filename,
    ok: true,
    message
  });
}

// One download, one decision. answer is the filename suggestion
// callback where the browser offers one and a no-op otherwise;
// every path answers exactly once, and a download the browser
// keeps is answered as soon as the decision is made.
//
// The decision holds the download while it runs: Chrome waits
// for the filename suggestion, so a storage or downloads call
// that never settles would hold the download with it. The
// watchdog bounds the whole decision and answers with no
// suggestion on expiry, leaving the download with the browser.
// Expiry is checked after every await and before queueing, and
// queueing and answering happen in one synchronous step, so a
// download answered by the watchdog is never also queued. If
// expiry lands after the cancel was issued and the cancel
// still takes effect, the browser copy is interrupted and
// nothing is queued; that download waits for the user to retry
// it, which is the same outcome as the held download it
// replaces, without the hold. A cancel that never takes
// effect leaves the browser to finish the file, and no
// duplicate is queued either way.
const TAKEOVER_DEADLINE_MS = 5000;
const handledDownloadIds = new Set();
async function takeOverDownload(downloadItem, rawAnswer) {
  const decision = { answered: false, expired: false };
  const answer = (suggestion) => {
    if (decision.answered) return;
    decision.answered = true;
    rawAnswer(suggestion);
  };
  const watchdog = setTimeout(() => {
    decision.expired = true;
    answer();
  }, TAKEOVER_DEADLINE_MS);
  try {
    await decideDownload(downloadItem, answer, decision);
  } finally {
    clearTimeout(watchdog);
  }
}
async function decideDownload(downloadItem, answer, decision) {
  if (!downloadItem || typeof downloadItem.id !== "number") { answer(); return; }
  if (handledDownloadIds.has(downloadItem.id)) { answer(); return; }
  handledDownloadIds.add(downloadItem.id);
  while (handledDownloadIds.size > 500) {
    handledDownloadIds.delete(handledDownloadIds.values().next().value);
  }
  // This download was started by the extension itself
  // (browserDownload marks every URL it starts), so it must
  // never be re-intercepted. The mark is consumed here,
  // one-shot, and its filename is suggested back so the name
  // the download was started under survives determination.
  const ownMark = takeFallbackMark(downloadItem.url);
  if (ownMark) {
    answer(ownMark.filename
      ? { filename: ownMark.filename, conflictAction: "uniquify" }
      : undefined);
    return;
  }
  if (downloadItem.byExtensionId) { answer(); return; }
  if (!/^https?:\/\//i.test(downloadItem.url || "")) { answer(); return; }
  if (downloadItem.state === "complete" || downloadItem.incognito) { answer(); return; }
  await interceptReady;
  if (decision.expired) return;
  if (!interceptEnabled) { answer(); return; }
  // Interception only takes a download over when this browser
  // is paired: an automatic action must never pop the Allow
  // dialog, and an unpaired browser keeps its own downloads.
  // The wait is bounded because the browser is holding the
  // download's completion on the answer; a token read that
  // never settles leaves the download with the browser.
  const paired = linkClient
    ? await Promise.race([
      linkClient.hasToken().catch(() => false),
      new Promise((resolve) => setTimeout(() => resolve(false), 2000))
    ])
    : false;
  if (decision.expired) return;
  if (!paired) { answer(); return; }
  const originalUrl = downloadItem.url;
  const finalUrl = /^https?:\/\//i.test(downloadItem.finalUrl || "")
    ? downloadItem.finalUrl
    : originalUrl;
  const filename = downloadFilename(downloadItem, finalUrl);
  const signIn = wasAuthChallenged(originalUrl, finalUrl)
    || urlHasCredentials(originalUrl) || urlHasCredentials(finalUrl);
  if (needsOriginalRequest(originalUrl, finalUrl) || signIn) {
    recordInterceptSkipped(originalUrl, filename,
      signIn ? INTERCEPT_AUTH_SKIPPED_MESSAGE : undefined);
    answer();
    return;
  }
  // The user may have cancelled while the checks ran, or a
  // small file may already be finished on the onCreated path.
  // Either way the browser's outcome stands and nothing is
  // queued on top of it.
  const before = (await downloadsSearch(downloadItem.id).catch(() => []))[0];
  if (decision.expired) return;
  if (!before || before.state !== "in_progress") { answer(); return; }
  try { await downloadsCancel(downloadItem.id); } catch (_) { /* Checked again below. */ }
  if (decision.expired) return;
  const after = (await downloadsSearch(downloadItem.id).catch(() => []))[0];
  if (decision.expired) return;
  if (!after || after.state !== "interrupted") {
    // The cancel did not take, so the browser still owns this
    // download. Queueing it as well would download it twice.
    answer();
    return;
  }
  // The handoff is queued, not fire-and-forget: if the app is
  // down the download waits for it instead of being silently
  // dropped.
  queueIntercept(finalUrl, filename, downloadItem.referrer || "", originalUrl);
  answer();
  // Erase runs after the answer: while filename determination
  // is still held open the browser keeps the entry, and the
  // erase quietly does nothing.
  try { await downloadsErase(downloadItem.id); } catch (_) { /* History entry already gone. */ }
}
if (api.downloads?.onDeterminingFilename) {
  api.downloads.onDeterminingFilename.addListener((downloadItem, suggest) => {
    let answered = false;
    const answer = (suggestion) => {
      if (answered) return;
      answered = true;
      try { suggest(suggestion); } catch (_) {
        try { suggest(); } catch (_) { /* The browser names it. */ }
      }
    };
    takeOverDownload(downloadItem, answer).catch(() => answer());
    return true;
  });
} else if (api.downloads?.onCreated) {
  api.downloads.onCreated.addListener((downloadItem) => {
    takeOverDownload(downloadItem, () => {}).catch(() => {});
  });
}

// Slice 6: interception transport. An intercepted download is
// QUEUED under its own entry id, never deduped by URL: a second
// download of the same address while the first is still waiting
// is a second download the user asked for, under the same name
// or a different one, and dropping it would lose it silently.
// Only an app that is not running earns retries
// (5s, 15s, 30s) and then the browser download exactly once as
// the last resort. Pairing needed, an engine error, or an
// outcome the app may already have accepted stops at once with
// a stored notice, never a browser copy. That "exactly once"
// used to rest only on
// the byExtensionId check, but a failed engine
// download was observed looping back into the queue and downloading
// in the browser again and again, so browserDownload marks its
// URL in fallbackUrls before starting the download, and the
// interceptor skips a marked URL one-shot. The mark is the
// guarantee; byExtensionId is only the second line of defence. The
// queue is flushed when the event stream reconnects and every
// 30 s, so a download intercepted while the desktop app was
// closed starts once the app opens.
const INTERCEPT_RETRY_DELAYS_MS = [5000, 15000, 30000];
const interceptQueue = new Map();
// Slice 6: the queue survives a service-worker restart. A plain
// in-memory Map would silently drop a download intercepted while the
// desktop app was down the moment the worker was killed — the exact
// loss this queue exists to prevent. Only the resumable fields are
// stored (id, url, originalUrl, filename, referer, attempts);
// timers and the in-flight
// flag are rebuilt on rehydrate, and a rehydrated entry retries at
// once instead of waiting for its next delay.
const INTERCEPT_QUEUE_KEY = "thunderload.interceptQueue.v1";
let interceptSeq = 0;
function nextInterceptId() {
  interceptSeq += 1;
  return Date.now() + "-" + interceptSeq;
}
function persistInterceptQueue() {
  const saved = Array.from(interceptQueue.values()).map((entry) => ({ id: entry.id, url: entry.url, originalUrl: entry.originalUrl || entry.url, filename: entry.filename, referer: entry.referer, attempts: entry.attempts }));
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
  try {
    const notice = (await api.storage?.local?.get(LAST_DOWNLOAD_NOTICE_KEY))?.[LAST_DOWNLOAD_NOTICE_KEY] || null;
    // Notices stored by older builds claim the browser download
    // finished or is still running. All that was ever known is
    // that it started, so report the current wording instead.
    if (notice?.ok && typeof notice.message === "string" && (notice.message.startsWith("Downloaded in the browser") || notice.message.startsWith("Downloading in the browser"))) {
      notice.message = BROWSER_FALLBACK_MESSAGE;
    }
    return notice;
  } catch (_) { return null; }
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
  if (interceptQueue.get(entry.id) !== entry) return;
  if (entry.inFlight) return;
  entry.inFlight = true;
  // Automatic action: requestEngine uses the link when paired
  // and never pops the Allow dialog for a download the user did
  // not start from the extension.
  const started = await requestEngine("download.start", { url: entry.url, filename: entry.filename, referer: entry.referer }, 30000, { userInitiated: false });
  entry.inFlight = false;
  if (started?.ok) {
    // F3: an intercepted download is an engine download like any
    // other, so it supersedes a stored failure and is tracked for
    // attribution. There is no tab to record (the queue carries no
    // tabId), so the URL alone is tracked: a later failure of this
    // job is matched by URL in the panel instead of showing on
    // every tab.
    const jobId = started.data?.jobId || null;
    if (jobId) {
      jobUrlById.set(jobId, entry.url);
      clearDownloadNotice();
    }
    clearTimeout(entry.timer);
    interceptQueue.delete(entry.id);
    persistInterceptQueue();
    return;
  }
  if (started?.cause !== "app-not-running") {
    // Anything but a closed app stops here. Waiting will not fix
    // a pairing the user has not granted or an engine error, and
    // a browser copy would bypass the one, hide the other, or
    // duplicate a start the app may have accepted before its
    // answer was lost. The stored notice is what the popup and
    // panel show on open.
    clearTimeout(entry.timer);
    interceptQueue.delete(entry.id);
    persistInterceptQueue();
    if (started?.cause === "outcome-unknown") {
      recordDownloadNotice({ kind: "intercept-unknown", url: entry.url, filename: entry.filename, ok: false, error: started.error });
    } else {
      recordDownloadNotice({ kind: "intercept-failed", url: entry.url, filename: entry.filename, ok: false, error: "This download was not started. " + (started?.error || "ThunderLoad could not start this download.") });
    }
    return;
  }
  entry.attempts += 1;
  if (entry.attempts > INTERCEPT_RETRY_DELAYS_MS.length) {
    // No retry timer may survive the entry: a pending timer firing
    // later would re-run this branch and start a second fallback.
    clearTimeout(entry.timer);
    interceptQueue.delete(entry.id);
    persistInterceptQueue();
    // The browser fallback repeats the address the user
    // originally asked for, not the final URL the app was
    // handed, so a redirect can be walked again from the start.
    const downloaded = await browserDownload(entry.originalUrl || entry.url, entry.filename);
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
function queueIntercept(url, filename, referer, originalUrl) {
  const entry = { id: nextInterceptId(), url, originalUrl: originalUrl || url, filename, referer, attempts: 0, timer: null, inFlight: false };
  interceptQueue.set(entry.id, entry);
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
    resumeDownloadAll();
    // The worker may have slept through the socket's death; the
    // 30 s alarm is the heartbeat that reconnects it while a
    // pairing exists. On Firefox it also keeps the health and
    // token answer the navigation decision trusts current, so
    // an app opened or closed since the last click is known
    // before the next one.
    if (linkClient && linkTokenKnown) void linkClient.connectEvents();
    if (IS_FIREFOX) void refreshLinkStatus({ force: true });
  });
} else {
  setInterval(() => {
    flushInterceptQueue();
    resumeDownloadAll();
    if (IS_FIREFOX) void refreshLinkStatus({ force: true });
  }, 30000);
}
// Rehydrate the queue after a worker restart (see above): entries
// recorded before the restart retry at once — the desktop app may
// already be back by now, so waiting for the next delay would waste
// the restart.
api.storage?.local?.get(INTERCEPT_QUEUE_KEY)
  .then((stored) => {
    const saved = Array.isArray(stored?.[INTERCEPT_QUEUE_KEY]) ? stored[INTERCEPT_QUEUE_KEY] : [];
    for (const item of saved) {
      if (!item?.url) continue;
      // Entries saved before ids existed get one here; a saved
      // id that collides with a live entry is replaced, so two
      // waiting downloads never share an entry.
      const id = item.id && !interceptQueue.has(item.id) ? item.id : nextInterceptId();
      interceptQueue.set(id, { id, url: item.url, originalUrl: item.originalUrl || item.url, filename: item.filename || safeFilenameFromUrl(item.url, "download.bin"), referer: item.referer || "", attempts: typeof item.attempts === "number" ? item.attempts : 0, timer: null, inFlight: false });
    }
    if (interceptQueue.size) flushInterceptQueue();
  })
  .catch(() => {});

// Download All runs here, not in the popup: the popup hands over
// the listed items and can close at once, and the run keeps
// starting items one at a time. The run is persisted as it goes,
// so a worker restart resumes the items that had not started.
// The item that was starting when the worker died is not retried:
// the app may already have accepted it, so it is counted failed
// with that said plainly. Progress and the final summary reach
// the popup over DOWNLOAD_ALL_CHANGED and GET_ACTIVE_SOURCES, and
// the summary is stored as the last download notice, so reopening
// the popup after the run shows how it ended. Started jobs show
// in the popup job list like any other download.
const DOWNLOAD_ALL_KEY = "thunderload.downloadAll.v1";
let downloadAllRun = null;
let downloadAllRunning = false;
function downloadAllProblemLines(run) {
  // Failed items, plus the settled rows that carry their own
  // reason (skipped, or over the run limit). The not-started
  // tail of a pairing stop has no per-item reason; the stop
  // reason and the summary count cover it.
  return run.items
    .filter((item) => item.state === "failed"
      || ((item.state === "skipped" || item.state === "not-started") && item.error))
    .map((item) => (item.label || "Download") + ": " + (item.error || "Could not start this download."));
}
function publicDownloadAllRun() {
  if (!downloadAllRun || !ThunderLink) return null;
  const counts = ThunderLink.summarizeDownloadAll(downloadAllRun);
  return {
    id: downloadAllRun.id,
    pageUrl: downloadAllRun.pageUrl,
    running: downloadAllRunning,
    finishedAt: downloadAllRun.finishedAt || null,
    summary: ThunderLink.downloadAllSummaryText(downloadAllRun),
    stopReason: downloadAllRun.stopReason || null,
    persistError: downloadAllRun.persistError || null,
    failures: downloadAllProblemLines(downloadAllRun),
    ...counts
  };
}
// Saves the run and waits for the write. Callers await this
// before replying that a run was taken, before sending a start,
// and before launching a resumed run, so the stored copy is
// never behind a start the app may already have accepted. The
// write is a plain storage call that never waits on the run, so
// awaiting it cannot deadlock the loop; it only costs the write
// itself. A failed write does not stop the run in this worker,
// but it is kept on the run and named in the summary instead of
// being swallowed, since a worker restart would then lose the
// items that had not started. The stored copy never carries the
// error: it describes this worker's last write, and a copy that
// landed is by definition saved.
async function persistDownloadAllRun() {
  const run = downloadAllRun;
  if (!run) return false;
  const snapshot = {
    ...run,
    items: run.items.map((item) => ({ ...item })),
    persistError: null
  };
  try {
    if (typeof api.storage?.local?.set !== "function") throw new Error("storage unavailable");
    await api.storage.local.set({ [DOWNLOAD_ALL_KEY]: snapshot });
    run.persistError = null;
    return true;
  } catch (_) {
    run.persistError = "Download all progress could not be saved. If the browser restarts, the items that have not started may be lost.";
    return false;
  }
}
function broadcastDownloadAll() {
  api.runtime.sendMessage({ type: "DOWNLOAD_ALL_CHANGED", run: publicDownloadAllRun() }).catch(() => {});
}
async function startYtDlpDownload(message, { pairingBudget = null } = {}) {
  const result = await requestEngine("ytdlp.download", {
    url: message.pageUrl, formatSelector: message.formatSelector,
    filename: message.filename, referer: message.pageUrl
  }, 30000, { userInitiated: true, pairingBudget });
  const jobId = result?.ok ? (result.data?.jobId || null) : null;
  if (jobId) {
    if (typeof message.tabId === "number") jobTabById.set(jobId, message.tabId);
    jobUrlById.set(jobId, message.pageUrl || "");
    clearDownloadNotice();
  }
  return result?.ok
    ? { ok: true, jobId, path: result.path || "link", message: result.message || "Download started in ThunderLoad." }
    : { ok: false, cause: result?.cause || null, error: engineErrorMessage(result?.error || "ThunderLoad could not start this download."), detail: result?.detail || null, toolsMissing: normalizeMissingTool(result?.toolsMissing) };
}
async function runDownloadAllItems(run) {
  const pairingBudget = { attempted: run.pairingAttempted === true };
  for (const item of run.items) {
    if (item.state !== "pending") continue;
    item.state = "starting";
    await persistDownloadAllRun();
    broadcastDownloadAll();
    let result;
    try {
      result = item.type === "ytdlp"
        ? await startYtDlpDownload({
          pageUrl: run.pageUrl, formatSelector: item.formatSelector,
          filename: item.filename, tabId: run.tabId
        }, { pairingBudget })
        : await quickDownloadMedia({
          url: item.url, kind: item.kind, pageUrl: run.pageUrl,
          pairingBudget, quietNotice: true
        });
    } catch (error) {
      result = { ok: false, error: error?.message || String(error) };
    }
    run.pairingAttempted = pairingBudget.attempted;
    if (result?.ok && result.browserDownload) {
      item.state = "browser";
    } else if (result?.ok) {
      item.state = "started";
      if (result.jobId) {
        if (typeof run.tabId === "number") jobTabById.set(result.jobId, run.tabId);
        jobUrlById.set(result.jobId, item.url || run.pageUrl || "");
        clearDownloadNotice();
      }
    } else {
      item.state = "failed";
      item.error = result?.error || "Could not start this download.";
      if (result?.detail) item.error += " (" + result.detail + ")";
      // One pairing attempt per run: a refusal, or pairing still
      // needed after the attempt, ends the run instead of
      // prompting again for every remaining item. A failed
      // identity proof ends it too: every item would earn the
      // same proof-failed answer until the user taps Connect
      // again. The rest are counted not started, never silently
      // dropped. A closed app does not end the run: single files
      // still fall back to the browser per item, the same as
      // the panel.
      if (result?.cause === "proof-failed"
        || (typeof result?.cause === "string" && result.cause.startsWith("pairing"))) {
        run.stopReason = item.error;
        for (const rest of run.items) {
          if (rest.state === "pending") rest.state = "not-started";
        }
      }
    }
    await persistDownloadAllRun();
    broadcastDownloadAll();
  }
  run.finishedAt = Date.now();
  // The running flag drops only after the final save lands, so
  // a new run cannot start and save over this one mid-write.
  await persistDownloadAllRun();
  downloadAllRunning = false;
  const counts = ThunderLink.summarizeDownloadAll(run);
  const summary = ThunderLink.downloadAllSummaryText(run);
  const failures = downloadAllProblemLines(run);
  recordDownloadNotice({
    kind: "download-all", tabId: run.tabId, url: run.pageUrl,
    ok: counts.failed === 0 && counts.notStarted === 0 && !run.persistError,
    message: summary, error: summary,
    detail: failures.length ? failures.join(" · ") : null
  });
  broadcastDownloadAll();
}
// The caller has already saved the run and set the running
// flag, so a second start or resume arriving during that save
// sees the run as taken instead of launching it twice.
function launchDownloadAll(run) {
  downloadAllRunning = true;
  broadcastDownloadAll();
  runDownloadAllItems(run).catch(() => {
    downloadAllRunning = false;
    broadcastDownloadAll();
  });
}
async function startDownloadAll(message) {
  await downloadAllReady;
  // A stored run from before a worker restart gets its resume
  // first, so a fast tap cannot overwrite items that had not
  // started yet. The resume only launches; it does not wait for
  // the run to finish.
  await resumeDownloadAll();
  if (!ThunderLink) return { ok: false, error: "This action is not available in this build." };
  if (downloadAllRunning) {
    return { ok: false, alreadyRunning: true, error: "Download all is already running.", run: publicDownloadAllRun() };
  }
  const pageUrl = typeof message.pageUrl === "string" ? message.pageUrl : "";
  // Sniffed sources are capped per tab and the yt-dlp card sits
  // on top of that list, so the run limit is one past the source
  // cap: a full popup plan runs whole. Anything past the limit,
  // and anything that cannot run as planned, stays in the run
  // as a counted row with its reason instead of vanishing here.
  const prepared = ThunderLink.prepareDownloadAllItems(message.items, MAX_SOURCES_PER_TAB + 1);
  // The popup already deduped its list; doing it again here keeps
  // the counts honest whatever list a caller hands over.
  const plan = ThunderLink.dedupeDownloadAllItems(prepared);
  if (!plan.items.length) return { ok: false, error: "Nothing to download." };
  downloadAllRun = {
    id: Date.now(),
    pageUrl,
    tabId: typeof message.tabId === "number" ? message.tabId : null,
    items: plan.items,
    skippedDuplicates: plan.skippedDuplicates
      + (Number.isFinite(message.skippedDuplicates) ? Math.max(0, Math.floor(message.skippedDuplicates)) : 0),
    skipped: Number.isFinite(message.skipped) ? Math.max(0, Math.floor(message.skipped)) : 0,
    pairingAttempted: false,
    stopReason: null,
    persistError: null,
    finishedAt: null
  };
  downloadAllRunning = true;
  await persistDownloadAllRun();
  launchDownloadAll(downloadAllRun);
  return { ok: true, run: publicDownloadAllRun() };
}
// Resume after a worker restart. Nobody is watching a resumed
// run, so it never pairs: the pairing budget is marked spent
// and saved before the run launches, whatever the app and token
// look like at this moment. That one mark covers every way
// pairing could otherwise appear mid-run. A revoked token earns
// a pairing-needed answer instead of a fresh Allow prompt, and
// an app that was closed at resume and opens later, unpaired,
// stops the remaining items as not started instead of prompting
// then. A closed app still runs the whole list, so single files
// keep their browser fallback and the rest fail with the
// app-closed reason.
async function resumeDownloadAll() {
  await downloadAllReady;
  const run = downloadAllRun;
  if (!run || downloadAllRunning || run.finishedAt) return;
  downloadAllRunning = true;
  for (const item of run.items) {
    if (item.state === "starting") {
      item.state = "failed";
      item.error = "The ThunderLoad app did not confirm this download. It may have already started it, so check the app before trying again.";
    }
  }
  if (!run.items.some((item) => item.state === "pending")) {
    // Every item settled but the finish stamp never landed.
    run.finishedAt = Date.now();
    await persistDownloadAllRun();
    downloadAllRunning = false;
    broadcastDownloadAll();
    return;
  }
  run.pairingAttempted = true;
  await persistDownloadAllRun();
  launchDownloadAll(run);
}
const downloadAllReady = (async () => {
  try {
    const stored = await api.storage?.local?.get(DOWNLOAD_ALL_KEY);
    const saved = stored?.[DOWNLOAD_ALL_KEY];
    if (saved && Array.isArray(saved.items)) downloadAllRun = saved;
  } catch (_) { /* No saved run to resume. */ }
  if (downloadAllRun && !downloadAllRun.finishedAt) void resumeDownloadAll();
})();

// Firefox supports blocking webRequest; Chrome MV3 does not,
// and the Chrome manifest does not request webRequestBlocking,
// so this listener registers on Firefox only and the
// registration is wrapped so a permission error can never kill
// the worker at startup.
//
// Only a main-frame navigation to a direct media file (link
// click, address bar, open in new tab) is cancelled and handed
// to the intercept queue. A sub-frame loading a media file is
// an embedded player, not a download the user asked for, so it
// is never cancelled or queued; found media still offers it in
// the panel and popup. Playlists, segments and media fetches
// are not media files here either, since cancelling those
// would break playback.
//
// The listener answers synchronously from state this worker
// already holds, so the decision in link.js leaves anything
// not yet known with the browser: the intercept setting or the
// token not loaded yet, no pairing, or the app not known to be
// answering. That last one is where this differs from Chrome
// interception, which acts on a download the browser already
// started and queues it for a closed app to retry and then
// fall back. Here nothing has started, so cancelling while
// the app is closed would only trade an immediate browser
// download for that retry wait. Health and token state are
// primed below, refreshed on the 30 s alarm, updated on every
// token save or clear, and refreshed again after a media
// navigation that had to be left on a stale answer, so the
// next click decides on a current one. A token the app has
// revoked without this browser hearing a 401 yet can still be
// cancelled into the queue once; the queue then stops on
// pairing-needed with a stored notice and the cleared token
// keeps later navigations with the browser.
//
// A submission, a remembered Authorization header, a
// remembered sign-in challenge, or credentials in the address
// keep the navigation with the browser, the same marks the
// download decision checks. This decision runs before the
// request is sent, so a sign-in challenge or an Authorization
// header on this very navigation is not visible yet; only an
// earlier request to the same address, remembered from its
// challenge or its headers, keeps it with the browser. A first
// typed sign-in on a media navigation can therefore still be
// taken over here and fail in the app. That is a Firefox limit
// of deciding before the request is sent; the download
// decision does not have it, because there the challenge
// comes first.
if (IS_FIREFOX && api.webRequest?.onBeforeRequest) {
  void refreshLinkStatus({ force: true });
  let lastHealthRefreshAt = Date.now();
  try {
    api.webRequest.onBeforeRequest.addListener((details) => {
      const healthAgeMs = linkHealthCache.at ? Date.now() - linkHealthCache.at : Infinity;
      const decision = ThunderLink ? ThunderLink.mediaNavigationDecision({
        type: details.type,
        url: details.url,
        method: details.method,
        interceptEnabled,
        interceptSettingLoaded,
        tokenKnown: linkTokenKnown,
        tokenLoaded: linkTokenLoaded,
        healthOk: linkHealthCache.ok,
        healthAgeMs,
        needsOriginalRequest: needsOriginalRequest(details.url, ""),
        authChallenged: wasAuthChallenged(details.url, ""),
        urlHasCredentials: urlHasCredentials(details.url)
      }) : "leave";
      if (decision === "take-over") {
        queueIntercept(details.url, safeFilenameFromUrl(details.url, "download.bin"), details.initiator || details.originUrl || details.documentUrl || "");
        return { cancel: true };
      }
      if (decision === "leave-sign-in" || decision === "leave-original-request") {
        recordInterceptSkipped(details.url, safeFilenameFromUrl(details.url, "download.bin"),
          decision === "leave-sign-in" ? INTERCEPT_AUTH_SKIPPED_MESSAGE : undefined);
        return {};
      }
      if (ThunderLink?.isMediaFileUrl(details.url) && healthAgeMs > 1500
        && Date.now() - lastHealthRefreshAt > 1500) {
        lastHealthRefreshAt = Date.now();
        void refreshLinkStatus({ force: true });
      }
      return {};
    }, { urls: ["<all_urls>"], types: ["main_frame"] }, ["blocking"]);
  } catch (_) { /* Blocking webRequest is best-effort; a permission error must never kill the worker. */ }
}

api.runtime.onMessage.addListener((message, sender, sendResponse) => {
  if (message?.type === "VIDEO_SOURCES_FOUND") {
    const tabId = sender.tab?.id;
    if (typeof tabId === "number") {
      // The sender tab's URL is the page the tab is on now,
      // even when this message's findings are stale ones from
      // the page it left, so record it before filtering. A
      // top-frame message names its page when the tab URL is
      // not visible; a sub-frame message cannot.
      const observedUrl = sender.tab?.url || (sender.frameId === 0 ? message.pageUrl : "");
      noteTabPage(tabId, observedUrl);
      // Drop findings that do not belong to the tab's current
      // page: a top-frame finding tagged with the page the tab
      // just left, one tagged with a different page than the
      // frame that sent it, or a sub-frame finding from before
      // the tab navigated. The grace window covers media found
      // for the new page just before the navigation event lands.
      const navigatedAt = tabNavigatedAt.get(tabId) || 0;
      const tabBase = lastTabBaseUrl.get(tabId);
      const messageStale = !!message.pageUrl && (
        (sender.url && basePageUrl(message.pageUrl) !== basePageUrl(sender.url))
        || (sender.frameId === 0 && tabBase && basePageUrl(message.pageUrl) !== tabBase));
      const sources = (message.sources || []).filter((item) => {
        if (!item?.url) return false;
        if (item.pageUrl && sender.url && basePageUrl(item.pageUrl) !== basePageUrl(sender.url)) return false;
        // The tab-base check needs the grace window too: media
        // found on the new page can be reported before the
        // navigation event updates the recorded base, and a
        // dropped finding is never re-reported. The truncated
        // flag above stays strict because the next scan
        // notifies it again.
        if (sender.frameId === 0 && item.pageUrl && tabBase && basePageUrl(item.pageUrl) !== tabBase
          && navigatedAt && item.discoveredAt && item.discoveredAt < navigatedAt - 2000) return false;
        if (sender.frameId > 0 && navigatedAt && item.discoveredAt && item.discoveredAt < navigatedAt - 2000) return false;
        return true;
      });
      // The truncated flag belongs to the page the findings came
      // from; a message whose findings were all dropped as stale
      // must not mark the new page truncated.
      const truncatedFlag = sources.length ? message.truncated
        : (!message.sources?.length && !messageStale ? message.truncated : false);
      mergeTabSources(tabId, sources, truncatedFlag, basePageUrl(observedUrl) || lastTabBaseUrl.get(tabId));
      persistTabSources(tabId, sender.tab?.url);
    }
    sendResponse({ ok: true });
    return false;
  }
  if (message?.type === "GET_ACTIVE_SOURCES") {
    (async () => {
      try {
        await downloadAllReady;
        const [tab] = await api.tabs.query({ active: true, currentWindow: true });
        if (!tab?.id) return sendResponse({ ok: false, error: "No active tab" });
        // Record the page before anything merges: a popup read
        // may be the first sighting of this tab since a worker
        // restart, and without the record the next SPA
        // navigation would not clear this page's list.
        noteTabPage(tab.id, tab.url);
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
        // M4: an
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
        // GET_SCANNED_MEDIA returns the content script's entries
        // for the frame's current page, which survive worker
        // restarts (they live in the page).
        // Fail-open with a timeout: a tab still running a content
        // script from an older extension version has no such handler
        // and would never respond, so never await it unboundedly.
        // Ask the top frame by name and every frame as well: an
        // unnamed message is answered by whichever frame replies
        // first, which on an embedded-player page can be a
        // sub-frame, and the top frame's media would be missed.
        const pullScanned = (options) => Promise.race([
          api.tabs.sendMessage(tab.id, { type: "GET_SCANNED_MEDIA" }, options).catch(() => null),
          new Promise((resolve) => setTimeout(() => resolve(null), 250))
        ]);
        const scannedAnswers = await Promise.all([pullScanned({ frameId: 0 }), pullScanned(undefined)]);
        let mergedTruncated = false;
        for (const scanned of scannedAnswers) {
          if (!scanned || !Array.isArray(scanned.sources)) continue;
          // The content script already scopes entries to its
          // frame's page; check them again here so a stale or
          // older content script cannot merge the previous
          // page's media back in. A top-frame answer must name
          // this tab's page. A sub-frame answer cannot name the
          // tab's page, so its entries must at least postdate
          // the tab's last navigation (with the same grace
          // window as VIDEO_SOURCES_FOUND).
          const navigatedAt = tabNavigatedAt.get(tab.id) || 0;
          const scannedSources = scanned.sources.filter((item) => {
            if (!item?.url) return false;
            if (scanned.topFrame && item.pageUrl && basePageUrl(item.pageUrl) !== basePageUrl(tab.url)) return false;
            if (!scanned.topFrame && navigatedAt && item.discoveredAt && item.discoveredAt < navigatedAt - 2000) return false;
            return true;
          });
          // An answer whose entries were all dropped as stale
          // says nothing about this page's truncation, the
          // same rule as VIDEO_SOURCES_FOUND.
          const scannedTruncated = scannedSources.length ? scanned.truncated
            : (!scanned.sources.length ? scanned.truncated : false);
          if (mergeTabSources(tab.id, scannedSources, scannedTruncated, basePageUrl(tab.url))) mergedTruncated = true;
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
        let sources = sortSources(scopeTabSources(tab.id, tab.url));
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
          downloadAll: publicDownloadAllRun(),
          linkStatus: linkStatusCache, linkJobs: linkJobsList() });
      } catch (error) {
        sendResponse({ ok: false, error: error?.message || "This page does not allow extension scanning" });
      }
    })();
    return true;
  }
  if (message?.type === "DOWNLOAD_ALL") {
    // The run lives here from this point; the reply only says it
    // started, so closing the popup cannot abandon the items.
    startDownloadAll(message).then(sendResponse)
      .catch((error) => sendResponse({ ok: false, error: error?.message || String(error) }));
    return true;
  }
  if (message?.type === "ENGINE_REQUEST") {
    const senderTabId = sender.tab?.id;
    // Per-action wait: subtitles assembly and the yt-dlp update
    // run to completion inside the call and get the long timeout;
    // download starts keep 30 s and their outcome-unknown meaning.
    const timeoutMs = ThunderLink ? ThunderLink.engineTimeoutMs(message.action) : 30000;
    requestEngine(message.action, message.payload || {}, timeoutMs, { userInitiated: message.userInitiated === true }).then((result) => {
      if (result?.ok && result.data?.jobId) {
        // Tracked by URL even without a tab (the popup): link
        // events forward only for tracked jobs, and the popup
        // still gets its complete/error toast.
        if (typeof senderTabId === "number") jobTabById.set(result.data.jobId, senderTabId);
        jobUrlById.set(result.data.jobId, message.payload?.masterUrl || message.payload?.url || "");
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
      else if (result.cause === "unauthorized" || result.cause === "proof-failed") void refreshLinkStatus({ force: true });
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
        : { ok: false, error: engineErrorMessage(result?.error || "The desktop engine could not inspect this stream."), detail: result?.detail || null });
    });
    return true;
  }
  // Slice 3: yt-dlp routing. The page URL (never a sniffed media
  // URL) goes to the desktop app, which runs `yt-dlp -j` with the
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
      // 30 s timeout would cut a 30-60 s inspect off in
      // the extension even though the engine would succeed.
      // Slice 5: the page URL is also the referer — yt-dlp passes it
      // to the site, so a login-walled video inspects with the session
      // instead of 403ing. (Cookies + UA were already attached by
      // the request; only the referer was missing here.)
      const result = await requestEngine("ytdlp.inspect", { url: pageUrl, referer: pageUrl }, 90000, { userInitiated: false });
      if (!result?.ok) {
        sendResponse({ ok: false, error: engineErrorMessage(result?.error || "yt-dlp could not inspect this page."), detail: result?.detail || null, toolsMissing: normalizeMissingTool(result?.toolsMissing) });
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
        sendResponse({ ok: false, error: engineErrorMessage(result?.error || "yt-dlp could not inspect this page."), detail: result?.detail || null, toolsMissing: normalizeMissingTool(result?.toolsMissing) });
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
    startYtDlpDownload({ ...message, tabId: sender.tab?.id }).then(sendResponse)
      .catch((error) => sendResponse({ ok: false, error: error?.message || String(error) }));
    return true;
  }
  // Slice 3: on-demand tool download. Called ONLY from the direct
  // download button in the panel/popup/Settings — the tap is the
  // consent; nothing here ever fetches a tool silently. The 10-minute
  // timeout covers both the 22 MB yt-dlp and the 41 MB Deno zip.
  // Progress arrives as ENGINE_EVENTs (ytdlp.tool_progress) over
  // the link event stream, not through this response.
  if (message?.type === "YTDLP_ENSURE_TOOL") {
    const tool = Array.isArray(message.tool) ? (message.tool[0] || "ytdlp") : message.tool;
    requestEngine("ytdlp.ensure_tool", { tool }, 600000, { userInitiated: true }).then((result) => {
      sendResponse(result?.ok
        ? { ok: true, path: result.data?.path || result.path || "" }
        : { ok: false, error: result?.error || "The tool could not be downloaded." });
    });
    return true;
  }
  if (message?.type === "YTDLP_TOOLS_STATUS") {
    requestEngine("ytdlp.tools_status", {}, 30000, { userInitiated: false }).then((result) => {
      sendResponse(result?.ok ? { ok: true, ...(result.data || {}) } : { ok: false, error: result?.error || "Could not read the tool status." });
    });
    return true;
  }
  if (message?.type === "YTDLP_CHECK_UPDATE") {
    // The engine allows the self-update 120 s; the long per-action
    // timeout keeps the extension waiting past that.
    const timeoutMs = ThunderLink ? ThunderLink.engineTimeoutMs("ytdlp.check_update") : 180000;
    requestEngine("ytdlp.check_update", {}, timeoutMs, { userInitiated: true }).then((result) => {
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

api.tabs.onRemoved.addListener((tabId) => { lastTabBaseUrl.delete(tabId); tabNavigatedAt.delete(tabId); sourcesByTab.delete(tabId); truncatedByTab.delete(tabId); ytdlpByTab.delete(tabId); for (const [jobId, tid] of jobTabById) { if (tid === tabId) { jobTabById.delete(jobId); jobUrlById.delete(jobId); } } removePersistedTabSources(tabId); });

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
function mergeTabSources(tabId, items, truncatedFlag, tabPageBase) {
  if (typeof tabId !== "number") return false;
  // A merge aimed at a page the tab has already left (an async
  // lookup that resolved after navigation) merges nothing.
  const recordedBase = lastTabBaseUrl.get(tabId);
  if (tabPageBase && recordedBase && tabPageBase !== recordedBase) return false;
  const current = tabPageBase ? scopeTabSources(tabId, tabPageBase) : (sourcesByTab.get(tabId) || []);
  const map = new Map(current.map((item) => [item.url, item]));
  for (const item of (items || [])) {
    if (!item?.url || !/^https?:\/\//i.test(item.url)) continue;
    // An entry stamped for another page never merges into this
    // page's list. An unstamped entry whose own page tag names
    // another page is a stored entry from before stamping, or
    // a stale top-frame finding. Fresh sub-frame findings
    // carry their frame's page tag and no storage marker, so
    // the tag is not held against them; they are stamped with
    // the tab page below like everything else.
    if (tabPageBase && item.tabPage && basePageUrl(item.tabPage) !== tabPageBase) continue;
    if (tabPageBase && !item.tabPage && item.pageUrl && basePageUrl(item.pageUrl) !== tabPageBase
      && item.fromStorage) continue;
    // Defense in depth: the content script filters service URLs
    // too, but DOM-sourced junk must never reach the popup even
    // if content.js is bypassed or stale.
    // The DASH-manifest check runs first, mirroring classify() and
    // classifyNetworkResponse(): /api/manifest/dash matches the
    // service-path pattern (/api/...) and would otherwise be
    // excluded as a service URL — the manifest must reach the popup.
    if (!YOUTUBE_DASH_MANIFEST.test(item.url) && isYouTubeServiceUrl(item.url)) continue;
    const stamped = tabPageBase && !item.tabPage ? { ...item, tabPage: tabPageBase } : item;
    delete stamped.fromStorage;
    map.set(item.url, enrichSource(stamped));
  }
  const all = Array.from(map.values());
  const truncated = all.length > MAX_SOURCES_PER_TAB || !!truncatedFlag;
  if (truncated) truncatedByTab.set(tabId, true);
  // Past the cap keep the newest entries per rank, not the
  // oldest overall: a manifest the player just loaded must not
  // be sliced out by a hundred links found before it.
  const kept = all.length > MAX_SOURCES_PER_TAB
    ? [...all].sort((a, b) => sourceRank(a) - sourceRank(b) || (b.discoveredAt || 0) - (a.discoveredAt || 0)).slice(0, MAX_SOURCES_PER_TAB)
    : all;
  sourcesByTab.set(tabId, sortSources(kept));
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
//            discoveredAt, pageUrl?, tabPage?, isYouTubeDash?,
//            mediaType?, itag?, referer?}>, truncated: boolean,
//            updatedAt: number }
// tabPage is the tab page the entry was found on, stamped at
// merge time. Reads and writes drop entries stamped for a
// different page, so a stored list only holds its own page's
// entries even when a navigation was never observed.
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
  // A write aimed at a page the tab has already left (a scan
  // that settled after navigation) must not scope the list
  // back to that page or store it under the old URL.
  const recordedBase = lastTabBaseUrl.get(tabId);
  if (recordedBase && recordedBase !== basePageUrl(pageUrl)) return;
  try {
    const sources = scopeTabSources(tabId, pageUrl);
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
    const recordedBase = lastTabBaseUrl.get(tabId);
    if (recordedBase && recordedBase !== basePageUrl(pageUrl)) return false;
    noteTabPage(tabId, pageUrl);
    return mergeTabSources(tabId, entry.sources.map((item) => ({ ...item, fromStorage: true })), entry.truncated, basePageUrl(pageUrl));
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
          noteTabPage(tabId, tab.url);
          mergeTabSources(tabId, entry.sources.map((item) => ({ ...item, fromStorage: true })), entry.truncated, basePageUrl(tab.url));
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
  // A request that started before the tab navigated belongs to
  // the page the tab left, even when its response lands after
  // the navigation. The grace window matches the content
  // findings rule.
  const navigatedAt = typeof tabId === "number" ? tabNavigatedAt.get(tabId) || 0 : 0;
  if (navigatedAt && extra.timeStamp && extra.timeStamp < navigatedAt - 2000) return;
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
  // Look the tab up before merging, not only before persisting:
  // the entry is stamped with the page the tab is on, and a
  // page change since the last sighting clears the old list
  // first. The manifest is often observed here before the
  // popup ever opens, so this lookup is also what records the
  // tab's page for the next navigation. A tab that is already
  // gone has no list worth keeping.
  try {
    api.tabs.get(tabId).then((tab) => {
      if (!tab?.url) return;
      noteTabPage(tabId, tab.url);
      // Re-enrich an existing entry too: a segment first seen by the DOM
      // scan arrives as a bare "Direct media" label, and only the network
      // observer knows its mime/itag.
      const previous = (sourcesByTab.get(tabId) || []).find((item) => item.url === url);
      mergeTabSources(tabId, [{ url, kind, label: previous?.label || kind, discoveredAt: previous?.discoveredAt || Date.now(), ...(extra.referer ? { referer: extra.referer } : {}) }], false, basePageUrl(tab.url));
      persistTabSources(tabId, tab.url);
    }).catch(() => {});
  } catch (_) { /* Tabs lookup is best-effort. */ }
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
    // An origin-only match names no page, so one found before
    // the tab navigated may belong to the page it left. An
    // exact Referer match names this page and stands.
    const navigatedAt = tabNavigatedAt.get(tabId) || 0;
    const originMatch = originFallbackAllowed && origin && origin === pageOrigin
      && !(navigatedAt && item.discoveredAt < navigatedAt - 2000);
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
  }), false, basePageUrl(pageUrl));
}
if (api.webRequest?.onHeadersReceived) {
  api.webRequest.onHeadersReceived.addListener((details) => {
    const kind = classifyNetworkResponse(details.url, details.responseHeaders || []);
    if (kind) {
      recordNetworkSource(details.tabId, details.url, kind, {
        timeStamp: details.timeStamp,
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
api.tabs.onUpdated.addListener((tabId, changeInfo) => {
  // noteTabPage clears the list on a page change, including
  // the first navigation after a worker restart when the
  // recorded page came from a popup read or a rehydrate
  // instead of an earlier navigation event.
  if (typeof changeInfo.url === "string") noteTabPage(tabId, changeInfo.url);
  if (changeInfo.status === "loading") {
    tabNavigatedAt.set(tabId, Date.now());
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
  const started = await requestEngine("download.start", { url: info.linkUrl, filename, referer: info.pageUrl || "" }, 30000, { userInitiated: true });
  if (started?.ok) {
    // F3: same as the three message handlers: a successful engine
    // download supersedes a stored failure and is tracked, so a
    // later failure of this job is attributed to this tab and URL.
    const jobId = started.data?.jobId || null;
    if (jobId) {
      if (typeof tab?.id === "number") jobTabById.set(jobId, tab.id);
      jobUrlById.set(jobId, info.linkUrl);
      clearDownloadNotice();
    }
    return;
  }
  // M-29: the browser fallback here had no single-file gate at all:
  // right-clicking a .m3u8/.mpd link (or a segment URL) with the app
  // down downloaded the raw playlist/fragment in the browser. The
  // fallback goes through the same isSingleFileUrl gate the panel
  // path uses (mayBrowserFallback): a manifest or segment is
  // refused, never browser-downloaded, and no "Downloading in
  // the browser" notice is recorded for it. The refusal error is the
  // same one the panel path returns for the same case
  // (engineErrorMessage: the not-connected message when the app is
  // down), so the user is told the desktop app is needed.
  const pairingRefused = typeof started?.cause === "string" && started.cause.startsWith("pairing");
  // An outcome-unknown start may already be downloading in the
  // app; a browser copy would duplicate it. A pairing refusal
  // is never bypassed silently, and only an app that is not
  // running earns the browser fallback.
  if (pairingRefused || started?.cause !== "app-not-running" || !isSingleFileUrl(info.linkUrl)) {
    const error = engineErrorMessage(started?.error) || APP_NOT_CONNECTED_ERROR;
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