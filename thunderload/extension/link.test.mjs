// Unit tests for the ThunderLink pure logic in link.js: browser
// label detection, the transport choice rules, the status state
// machine, action mapping, reply/event normalization and
// the speed/ETA formatting. No test framework: node link.test.mjs
// runs everything and exits non-zero on the first failure count.
// This file is not in the packaging allowlist and never ships.
import { createRequire } from "node:module";
import { createHmac } from "node:crypto";

const require = createRequire(import.meta.url);
const ThunderLink = require("./link.js");

let passed = 0;
let failed = 0;
function check(name, actual, expected) {
  const a = JSON.stringify(actual);
  const e = JSON.stringify(expected);
  if (a === e) {
    passed += 1;
  } else {
    failed += 1;
    console.error("FAIL " + name + ": got " + a + ", want " + e);
  }
}

// Browser labels: every browser gets its own pairing identity.
const CHROME_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
check("chrome label", ThunderLink.detectBrowserLabel({ userAgent: CHROME_UA }), "Chrome");
check("edge label", ThunderLink.detectBrowserLabel({ userAgent: CHROME_UA + " Edg/131.0.0.0" }), "Edge");
check("opera label", ThunderLink.detectBrowserLabel({ userAgent: CHROME_UA + " OPR/114.0.0.0" }), "Opera");
check("brave label", ThunderLink.detectBrowserLabel({ userAgent: CHROME_UA, isBrave: true }), "Brave");
check("brave brand", ThunderLink.detectBrowserLabel({ userAgent: CHROME_UA, brands: ["Chromium", "Brave"] }), "Brave");
check("edge brand", ThunderLink.detectBrowserLabel({ userAgent: CHROME_UA, brands: ["Chromium", "Microsoft Edge"] }), "Edge");
check("firefox label", ThunderLink.detectBrowserLabel({
  userAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) Gecko/20100101 Firefox/133.0",
  isFirefox: true
}), "Firefox");
check("vivaldi label", ThunderLink.detectBrowserLabel({ userAgent: CHROME_UA + " Vivaldi/7.0.0.0" }), "Vivaldi");
check("chromium label", ThunderLink.detectBrowserLabel({
  userAgent: "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chromium/131.0.0.0 Safari/537.36"
}), "Chromium");
check("headless chrome label", ThunderLink.detectBrowserLabel({
  userAgent: "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/131.0.0.0 Safari/537.36"
}), "Chrome");
check("fallback label", ThunderLink.detectBrowserLabel({ userAgent: "SomethingElse/1.0" }), "Browser");
check("empty label input", ThunderLink.detectBrowserLabel({}), "Browser");

// Transport choice: the link carries every action when the app
// answers, pairing only from a user action, plain states else.
check("paired link", ThunderLink.choosePath({ healthOk: true, hasToken: true, userInitiated: false, linkSupported: true }), "link");
check("user pairs", ThunderLink.choosePath({ healthOk: true, hasToken: false, userInitiated: true, linkSupported: true }), "pair-then-link");
check("automatic unpaired needs pairing", ThunderLink.choosePath({ healthOk: true, hasToken: false, userInitiated: false, linkSupported: true }), "pairing-needed");
check("app silent reports not running", ThunderLink.choosePath({ healthOk: false, hasToken: true, userInitiated: true, linkSupported: true }), "app-not-running");
check("unsupported action", ThunderLink.choosePath({ healthOk: true, hasToken: true, userInitiated: true, linkSupported: false }), "unsupported");
// A failed identity proof never runs the action and never pairs
// from a download tap: re-pairing is the deliberate Connect
// again tap, automatic or user-initiated alike.
check("proof failed blocks automatic action", ThunderLink.choosePath({ healthOk: false, hasToken: true, userInitiated: false, linkSupported: true, proofFailed: true }), "proof-failed");
check("proof failed blocks user action", ThunderLink.choosePath({ healthOk: false, hasToken: true, userInitiated: true, linkSupported: true, proofFailed: true }), "proof-failed");

// Status state machine.
check("status connected", ThunderLink.linkStatusFrom({ healthOk: true, hasToken: true, pairing: false }).state, "connected");
check("status pairing needed", ThunderLink.linkStatusFrom({ healthOk: true, hasToken: false, pairing: false }).state, "pairing-needed");
check("status pairing", ThunderLink.linkStatusFrom({ healthOk: true, hasToken: false, pairing: true }).state, "pairing");
check("status app not running", ThunderLink.linkStatusFrom({ healthOk: false, hasToken: false, pairing: false }).state, "app-not-running");
check("status proof failed", ThunderLink.linkStatusFrom({ healthOk: false, hasToken: true, pairing: false, proofFailed: true }).state, "proof-failed");
check("proof failed text names the identity change and Connect again",
  /identity changed/.test(ThunderLink.LINK_STATUS_TEXT["proof-failed"])
    && /Connect again/.test(ThunderLink.LINK_STATUS_TEXT["proof-failed"]), true);
for (const state of ["connected", "pairing", "pairing-needed", "proof-failed", "app-not-running"]) {
  check("status text " + state, typeof ThunderLink.LINK_STATUS_TEXT[state] === "string" && ThunderLink.LINK_STATUS_TEXT[state].length > 0, true);
}

// Action mapping.
check("video inspect map", ThunderLink.mapActionToLink("video.inspect", { url: "https://x.test/v.m3u8", referer: "https://x.test/" }),
  { method: "POST", path: "/v1/inspect", body: { kind: "video", url: "https://x.test/v.m3u8", referer: "https://x.test/" } });
check("ytdlp inspect generic map", ThunderLink.mapActionToLink("ytdlp.inspect", { url: "https://x.test/watch", generic: true }).body.generic, true);
check("direct map", ThunderLink.mapActionToLink("download.start", { url: "https://x.test/f.mp4", filename: "f.mp4" }).body.kind, "direct");
const hls = ThunderLink.mapActionToLink("video.download", {
  url: "https://cdn.test/media.m3u8",
  masterUrl: "https://cdn.test/master.m3u8",
  filename: "video.mp4",
  audioRepresentationId: "audio-group"
});
check("hls url is media playlist", hls.body.url, "https://cdn.test/media.m3u8");
check("hls master url carried", hls.body.masterUrl, "https://cdn.test/master.m3u8");
check("hls not live by default", hls.body.live, false);
check("hls audio group", hls.body.audioRepresentationId, "audio-group");
const hlsBare = ThunderLink.mapActionToLink("video.download", { url: "https://cdn.test/media.m3u8", masterUrl: "https://cdn.test/media.m3u8" });
check("hls bare has no master", hlsBare.body.masterUrl, undefined);
const liveHls = ThunderLink.mapActionToLink("video.download", { url: "https://cdn.test/live.m3u8", masterUrl: "https://cdn.test/master.m3u8", live: true });
check("live hls maps to link", [liveHls.path, liveHls.body.live, liveHls.body.masterUrl], ["/v1/download", true, "https://cdn.test/master.m3u8"]);
const dash = ThunderLink.mapActionToLink("dash.download", {
  url: "https://cdn.test/manifest.mpd",
  masterUrl: "https://cdn.test/manifest.mpd",
  representationId: "v1",
  audioRepresentationId: "a1"
});
check("dash map", [dash.body.kind, dash.body.url, dash.body.representationId, dash.body.audioRepresentationId],
  ["dash", "https://cdn.test/manifest.mpd", "v1", "a1"]);
const ytdlp = ThunderLink.mapActionToLink("ytdlp.download", {
  url: "https://youtube.test/watch?v=1",
  formatSelector: "137+140/136+140/best",
  filename: "video.mp4"
});
check("ytdlp selector chain preserved", ytdlp.body.formatSelector, "137+140/136+140/best");
check("ytdlp page url", ytdlp.body.pageUrl, "https://youtube.test/watch?v=1");
check("subtitles map", ThunderLink.mapActionToLink("hls.subtitles.download", { playlistUrl: "https://x.test/s.m3u8", filename: "en.vtt" }),
  { method: "POST", path: "/v1/subtitles", body: { url: "https://x.test/s.m3u8", playlistUrl: "https://x.test/s.m3u8", filename: "en.vtt" } });
check("tools status map", ThunderLink.mapActionToLink("ytdlp.tools_status", {}),
  { method: "GET", path: "/v1/tools/status", body: undefined });
check("ensure tool map", ThunderLink.mapActionToLink("ytdlp.ensure_tool", { tool: "deno" }),
  { method: "POST", path: "/v1/tools/ensure", body: { tool: "deno" } });
check("check update map", ThunderLink.mapActionToLink("ytdlp.check_update", {}),
  { method: "POST", path: "/v1/tools/check-update", body: {} });
check("ping has no link endpoint", ThunderLink.mapActionToLink("ping", {}), null);

// Per-action engine timeout: the two calls that run to completion
// inside the request get the long wait, everything else keeps
// 30 s. Download starts in particular must not move, or a start
// that outlives the wait would lose its outcome-unknown meaning.
check("subtitles timeout is long", ThunderLink.engineTimeoutMs("hls.subtitles.download"), 180000);
check("check update timeout is long", ThunderLink.engineTimeoutMs("ytdlp.check_update"), 180000);
for (const action of ["download.start", "video.download", "dash.download", "ytdlp.download"]) {
  check("start timeout stays 30 s for " + action, ThunderLink.engineTimeoutMs(action), 30000);
}
for (const action of ["video.inspect", "ytdlp.inspect", "ytdlp.tools_status", "ytdlp.ensure_tool", "ping", "", undefined]) {
  check("default timeout for " + String(action), ThunderLink.engineTimeoutMs(action), 30000);
}
const session = { cookies: "a=b", userAgent: "UA", origin: "https://x.test" };
check("session forwarded", ThunderLink.mapActionToLink("download.start", { url: "https://x.test/f.mp4", session }).body.session, session);

// Reply normalization.
check("download reply", ThunderLink.normalizeLinkReply("download.start", 200, { ok: true, jobId: "job-1" }),
  { ok: true, data: { accepted: true, jobId: "job-1" } });
check("inspect reply", ThunderLink.normalizeLinkReply("video.inspect", 200, { ok: true, data: { variants: [] } }),
  { ok: true, data: { variants: [] } });
check("tools missing reply", ThunderLink.normalizeLinkReply("ytdlp.inspect", 200, { ok: true, data: { variants: [], toolsMissing: ["ytdlp"] } }).toolsMissing,
  ["ytdlp"]);
check("tools missing not ok", ThunderLink.normalizeLinkReply("ytdlp.inspect", 200, { ok: true, data: { variants: [], toolsMissing: ["ytdlp"] } }).ok, false);
check("unauthorized reply", ThunderLink.normalizeLinkReply("download.start", 401, { ok: false, code: "unauthorized", error: "nope" }).cause, "unauthorized");
check("error reply message", ThunderLink.normalizeLinkReply("video.inspect", 500, { ok: false, code: "inspect_failed", error: "boom" }).error, "boom");
check("error reply detail", ThunderLink.normalizeLinkReply("video.inspect", 500,
  { ok: false, code: "inspect_failed", error: "Needs a login", detail: "HTTP 403" }).detail, "HTTP 403");
check("error reply tools missing", ThunderLink.normalizeLinkReply("ytdlp.inspect", 500,
  { ok: false, code: "inspect_failed", error: "Tool missing", toolsMissing: ["ytdlp", "deno"] }).toolsMissing, ["ytdlp", "deno"]);
// A download start that fails before spawning carries the same
// detail and toolsMissing an inspect failure does.
const startError = ThunderLink.normalizeLinkReply("ytdlp.download", 500,
  { ok: false, code: "download_failed", error: "Missing download helper: yt-dlp", detail: "yt-dlp is not in the tools folder", toolsMissing: ["ytdlp"] });
check("start error reply detail", startError.detail, "yt-dlp is not in the tools folder");
check("start error reply tools missing", startError.toolsMissing, ["ytdlp"]);
check("start error reply label", startError.error, "Missing download helper: yt-dlp");

// Event normalization.
check("progress event", ThunderLink.normalizeLinkEvent({
  type: "download-progress", jobId: "j1",
  progress: { downloaded: 50, total: 100, percent: 50, phase: "Downloading", segments_done: 2, segments_total: 4 }
}), {
  event: "download.progress", jobId: "j1",
  progress: { downloaded: 50, total: 100, percent: 50, phase: "Downloading", segmentsDone: 2, segmentsTotal: 4 }
});
check("complete event", ThunderLink.normalizeLinkEvent({ type: "download-complete", jobId: "j1", path: "C:\\v.mp4" }).event, "download.complete");
check("paused event", ThunderLink.normalizeLinkEvent({ type: "download-paused", jobId: "j1" }).event, "download.paused");
check("queued event", ThunderLink.normalizeLinkEvent({ type: "download-queued", jobId: "j1" }).event, "download.queued");
check("tool progress event", ThunderLink.normalizeLinkEvent({ type: "ytdlp-tool-progress", tool: "deno", percent: 45 }),
  { event: "ytdlp.tool_progress", tool: "deno", downloaded: null, total: null, percent: 45, speedBps: null, etaSecs: null });
check("auth frame ignored", ThunderLink.normalizeLinkEvent({ type: "auth-ok" }), null);
check("resync frame ignored", ThunderLink.normalizeLinkEvent({ type: "resync" }), null);

// Job folding.
const job = { id: "j1", name: "v.mp4", state: "Downloading", downloaded: 10, total: 100, percent: 10 };
const progressed = ThunderLink.applyEventToJob(job, { event: "download.progress", jobId: "j1", progress: { downloaded: 40, total: 100, percent: 40 } });
check("job progress fold", [progressed.downloaded, progressed.percent, progressed.state], [40, 40, "Downloading"]);
check("job fold does not mutate", job.downloaded, 10);
check("job paused fold", ThunderLink.applyEventToJob(job, { event: "download.paused", jobId: "j1" }).state, "Paused");
check("job queued fold", ThunderLink.applyEventToJob(job, { event: "download.queued", jobId: "j1" }).state, "Queued");
check("queued job text", ThunderLink.jobProgressText({ state: "Queued" }), "Waiting");
check("job complete fold", ThunderLink.applyEventToJob(job, { event: "download.complete", jobId: "j1" }).percent, 100);
check("job other id untouched", ThunderLink.applyEventToJob(job, { event: "download.paused", jobId: "other" }).state, "Downloading");
check("active job", ThunderLink.isActiveJob({ state: "Paused" }), true);
check("completed not active", ThunderLink.isActiveJob({ state: "Completed" }), false);

// Speed, ETA and progress text.
check("speed from samples", ThunderLink.speedFromSamples({ downloaded: 0, at: 0 }, { downloaded: 1024 * 1024, at: 1000 }), 1024 * 1024);
check("speed needs time", ThunderLink.speedFromSamples({ downloaded: 0, at: 0 }, { downloaded: 100, at: 100 }), null);
check("speed backwards counter", ThunderLink.speedFromSamples({ downloaded: 100, at: 0 }, { downloaded: 50, at: 1000 }), null);
check("format speed", ThunderLink.formatSpeed(2.5 * 1024 * 1024), "2.5 MB/s");
check("format eta seconds", ThunderLink.formatEta(30 * 1024 * 1024, 1024 * 1024), "30s left");
check("format eta minutes", ThunderLink.formatEta(90 * 1024 * 1024, 1024 * 1024), "1m 30s left");
check("format eta unknown speed", ThunderLink.formatEta(100, 0), "");
check("job text full", ThunderLink.jobProgressText(
  { state: "Downloading", downloaded: 50 * 1024 * 1024, total: 100 * 1024 * 1024, percent: 50 },
  5 * 1024 * 1024
), "50% · 50.0 MB of 100.0 MB · 5.0 MB/s · 10s left");
check("job text paused", ThunderLink.jobProgressText({ state: "Paused" }, null), "Paused");
check("job text failed", ThunderLink.jobProgressText({ state: "Failed", error: "HTTP 404" }, null), "HTTP 404");

// Pairing error lines name the next step.
check("pair denied line", /declined/.test(ThunderLink.pairErrorMessage("pairing_denied")), true);
check("pair timeout line", /Allow/.test(ThunderLink.pairErrorMessage("pairing_timeout")), true);
check("pair cooldown line is neutral", ThunderLink.pairErrorMessage("pairing_cooldown"),
  "Pairing was just attempted. Wait a few seconds, then tap Connect again.");

// Pairing refusals run nothing and keep the pairing-needed state.
for (const cause of ["pairing_denied", "pairing_timeout", "pairing_cooldown", "pairing_pending"]) {
  check("pairing refusal " + cause, ThunderLink.isPairingRefusal(cause), true);
}
check("app gone is not a pairing refusal", ThunderLink.isPairingRefusal("app-not-running"), false);
check("generic pairing failure is not a refusal", ThunderLink.isPairingRefusal("pairing-failed"), false);

// Popup job list: active always, failed only while recent, capped.
const NOW = 1700000000000;
const HOUR = 60 * 60 * 1000;
const jobRows = [
  { id: "old-failed", state: "Failed", updatedAtMs: NOW - 25 * HOUR },
  { id: "recent-failed", state: "Failed", updatedAtMs: NOW - 2 * HOUR },
  { id: "done", state: "Completed", updatedAtMs: NOW },
  { id: "gone", state: "Cancelled", updatedAtMs: NOW },
  { id: "active-old", state: "Paused", updatedAtMs: NOW - 72 * HOUR },
  { id: "active-new", state: "Downloading", updatedAtMs: NOW - HOUR },
  { id: "failed-no-stamp", state: "Failed" },
  { id: "failed-created-only", state: "Failed", createdAtMs: NOW - HOUR }
];
check("visible jobs filter and order",
  ThunderLink.visibleLinkJobs(jobRows, NOW).map((job) => job.id),
  ["active-new", "active-old", "failed-created-only", "recent-failed"]);
const manyActive = Array.from({ length: 12 }, (_, i) => ({ id: "a" + i, state: "Downloading", updatedAtMs: NOW - i * 1000 }));
manyActive.push({ id: "recent-failed", state: "Failed", updatedAtMs: NOW });
check("visible jobs capped active first",
  ThunderLink.visibleLinkJobs(manyActive, NOW).map((job) => job.id),
  ["a0", "a1", "a2", "a3", "a4", "a5", "a6", "a7"]);
check("visible jobs empty input", ThunderLink.visibleLinkJobs(null, NOW), []);

// Client level: health protocol gate and start timeout outcome.
// The client is paired, token and pinned proof key stored, and
// fetch stubs answer the identity challenge before the action
// under test, the way the real app does.
const STUB_PROOF_KEY = "cd".repeat(32);
function stubStorage(paired = true) {
  const map = new Map();
  if (paired) {
    map.set(ThunderLink.LINK_TOKEN_KEY,
      { token: "stub-token", browserId: "browser-1", serverProofKey: STUB_PROOF_KEY });
  }
  return {
    get: async (key) => ({ [key]: map.get(key) }),
    set: async (object) => { for (const [k, v] of Object.entries(object)) map.set(k, v); },
    remove: async (key) => { map.delete(key); }
  };
}
function stubClient(fetchFn, paired = true) {
  return ThunderLink.createLinkClient({
    fetchFn, WebSocketCtor: null, storage: stubStorage(paired),
    browserLabel: async () => "Chrome", extensionVersion: () => "0.0.0"
  });
}
// Wraps an action fetch stub with a correct challenge answer.
function provenFetch(actionFetch) {
  return async (url, options) => {
    if (url.endsWith("/v1/challenge")) {
      const { nonce } = JSON.parse(options.body);
      const proof = createHmac("sha256", Buffer.from(STUB_PROOF_KEY, "hex"))
        .update("thunderload-link-challenge-v1:" + nonce).digest("hex");
      return { status: 200, json: async () => ({ ok: true, proof }) };
    }
    return actionFetch(url, options);
  };
}
const healthReply = (protocol) => async () => ({
  status: 200,
  json: async () => ({ app: "ThunderLoad", version: "1", protocol, pairedBrowsers: 0, pairingRequired: true })
});
check("health protocol 1 ok", (await stubClient(healthReply(1), false).health()).ok, true);
check("health protocol 2 not the link", (await stubClient(healthReply(2), false).health()).ok, false);
const hangingFetch = provenFetch((url, options) => new Promise((resolve, reject) => {
  options.signal.addEventListener("abort", () => reject(new Error("aborted")));
}));
const startTimeout = await stubClient(hangingFetch).requestMapped("download.start",
  ThunderLink.mapActionToLink("download.start", { url: "https://x.test/f.mp4" }), 30);
check("start timeout outcome unknown", startTimeout.cause, "outcome-unknown");
check("start timeout says check the app", /may have already started/.test(startTimeout.error), true);
const inspectTimeout = await stubClient(hangingFetch).requestMapped("video.inspect",
  ThunderLink.mapActionToLink("video.inspect", { url: "https://x.test/v.m3u8" }), 30);
check("inspect timeout stays app-not-running", inspectTimeout.cause, "app-not-running");
// A start is only sent after the app answered a fresh health
// check, so a connection that then drops may have been dropped
// after the app accepted it. Fetch cannot tell that from a
// refusal, so every start action reports outcome-unknown and no
// caller may fall back to a browser copy. A closed app is
// caught by the health check before any start is sent, which
// is where app-not-running (and the fallback) comes from.
const droppedFetch = provenFetch(async () => { throw new TypeError("Failed to fetch"); });
for (const action of ["download.start", "video.download", "dash.download", "ytdlp.download"]) {
  const dropped = await stubClient(droppedFetch)
    .requestMapped(action, ThunderLink.mapActionToLink(action, { url: "https://x.test/f.mp4" }), 1000);
  check("dropped " + action + " outcome unknown", dropped.cause, "outcome-unknown");
  check("dropped " + action + " says check the app", /may have already started/.test(dropped.error), true);
}
// Subtitle assembly runs to completion inside the call, so a
// timeout or a dropped connection may mean the file is already
// saved, and a retry would assemble a second copy.
const subtitleTimeout = await stubClient(hangingFetch).requestMapped("hls.subtitles.download",
  ThunderLink.mapActionToLink("hls.subtitles.download", { playlistUrl: "https://x.test/s.m3u8", filename: "en.vtt" }), 30);
check("subtitle timeout outcome unknown", subtitleTimeout.cause, "outcome-unknown");
check("subtitle timeout says check downloads", /may have already saved/.test(subtitleTimeout.error), true);
const subtitleDropped = await stubClient(droppedFetch).requestMapped("hls.subtitles.download",
  ThunderLink.mapActionToLink("hls.subtitles.download", { playlistUrl: "https://x.test/s.m3u8", filename: "en.vtt" }), 1000);
check("dropped subtitles outcome unknown", subtitleDropped.cause, "outcome-unknown");
// Read-only actions start nothing, so a dropped connection
// keeps app-not-running and the closed-app fallback it earns.
const inspectDropped = await stubClient(droppedFetch).requestMapped("video.inspect",
  ThunderLink.mapActionToLink("video.inspect", { url: "https://x.test/v.m3u8" }), 1000);
check("dropped inspect stays app-not-running", inspectDropped.cause, "app-not-running");
const toolsDropped = await stubClient(droppedFetch).requestMapped("ytdlp.tools_status",
  ThunderLink.mapActionToLink("ytdlp.tools_status", {}), 1000);
check("dropped tools status stays app-not-running", toolsDropped.cause, "app-not-running");
// The background uses the same list to decide which actions
// need a fresh health check before anything is sent.
for (const action of ["download.start", "video.download", "dash.download", "ytdlp.download", "hls.subtitles.download"]) {
  check("starts work " + action, ThunderLink.startsWork(action), true);
}
for (const action of ["video.inspect", "ytdlp.inspect", "ytdlp.tools_status", "ping", "", undefined]) {
  check("read only " + String(action), ThunderLink.startsWork(action), false);
}

// The Open ThunderLoad button and its bounded poll.
// The button shows only when nothing is answering; every other
// state already has its own next step (Connect or the connected
// line).
check("open app url is the bare open URL", ThunderLink.OPEN_APP_URL, "thunderload://open");
for (const state of ["connected", "pairing", "pairing-needed", "proof-failed", "checking", "", null, undefined]) {
  check("open button hidden for " + String(state), ThunderLink.shouldShowOpenAppButton(state), false);
}
check("open button shown when nothing answers", ThunderLink.shouldShowOpenAppButton("app-not-running"), true);
check("nothing answering shows open button",
  ThunderLink.shouldShowOpenAppButton(
    ThunderLink.linkStatusFrom({ healthOk: false, hasToken: false, pairing: false }).state),
  true);
for (const state of ["connected", "pairing-needed", "pairing", "proof-failed"]) {
  check("answering state " + state, ThunderLink.isAppAnsweringState(state), true);
}
for (const state of ["app-not-running", "checking", "", null]) {
  check("silent state " + String(state), ThunderLink.isAppAnsweringState(state), false);
}

// Polling with a hand-run clock: no real waiting, exact bounds.
function fakeClock() {
  let at = 0;
  return {
    now: () => at,
    sleep: async (ms) => { at += ms; },
    elapsed: () => at
  };
}
// The app answers on the third poll: the poll stops there and
// reports the flipped status, well inside the bound.
{
  const clock = fakeClock();
  const answers = ["app-not-running", "app-not-running", "pairing-needed"];
  let calls = 0;
  const result = await ThunderLink.pollForApp({
    checkStatus: async () => ({ state: answers[Math.min(calls++, answers.length - 1)] }),
    now: clock.now, sleep: clock.sleep
  });
  check("poll flips to pairing-needed", [result.found, result.status.state, result.polls], [true, "pairing-needed", 3]);
  check("poll flip wait is two intervals", clock.elapsed(), 2 * ThunderLink.OPEN_APP_POLL_INTERVAL_MS);
}
// Already connected (token stored) flips on the first poll.
{
  const clock = fakeClock();
  const result = await ThunderLink.pollForApp({
    checkStatus: async () => ({ state: "connected" }),
    now: clock.now, sleep: clock.sleep
  });
  check("poll flips to connected at once", [result.found, result.status.state, result.polls, clock.elapsed()],
    [true, "connected", 1, 0]);
}
// Nothing ever answers: the poll gives up at the timeout bound,
// never loops forever, and the last status is still
// app-not-running so the UI returns to the Open button.
{
  const clock = fakeClock();
  let calls = 0;
  const result = await ThunderLink.pollForApp({
    checkStatus: async () => { calls += 1; return { state: "app-not-running" }; },
    now: clock.now, sleep: clock.sleep
  });
  check("poll timeout not found", [result.found, result.status.state], [false, "app-not-running"]);
  check("poll timeout waits exactly the bound", clock.elapsed(), ThunderLink.OPEN_APP_POLL_TIMEOUT_MS);
  check("poll timeout count is bounded",
    result.polls, ThunderLink.OPEN_APP_POLL_TIMEOUT_MS / ThunderLink.OPEN_APP_POLL_INTERVAL_MS + 1);
  check("poll timeout calls match polls", calls, result.polls);
}
// A slow check cannot stretch the bound: each check eating 10 s
// of the 30 s budget still ends the poll at the deadline.
{
  const clock = fakeClock();
  const result = await ThunderLink.pollForApp({
    checkStatus: async () => { await clock.sleep(10000); return { state: "app-not-running" }; },
    now: clock.now, sleep: clock.sleep
  });
  check("slow checks stay bounded", [result.found, result.polls], [false, 3]);
  check("slow checks end at the deadline", clock.elapsed() <= ThunderLink.OPEN_APP_POLL_TIMEOUT_MS + 10000, true);
}
// No auto-pair: the poll only ever calls the status read it was
// given. Wired the way the background wires it (status refresh
// only), a pairing call is impossible; this pins that contract by
// counting every transport call the poll can reach.
{
  const clock = fakeClock();
  const transportCalls = [];
  const client = ThunderLink.createLinkClient({
    fetchFn: async (url) => {
      transportCalls.push(url);
      return { status: 200, json: async () => ({ app: "ThunderLoad", version: "1", protocol: 1, pairedBrowsers: 0, pairingRequired: true }) };
    },
    WebSocketCtor: null, storage: stubStorage(false),
    browserLabel: async () => "Chrome", extensionVersion: () => "0.0.0"
  });
  const result = await ThunderLink.pollForApp({
    checkStatus: async () => {
      const health = await client.health();
      return ThunderLink.linkStatusFrom({
        healthOk: health.ok, hasToken: await client.hasToken(),
        pairing: client.isPairing()
      });
    },
    now: clock.now, sleep: clock.sleep
  });
  check("poll reaches pairing-needed without pairing", [result.found, result.status.state], [true, "pairing-needed"]);
  check("poll only read health, never paired",
    transportCalls.every((url) => url.endsWith("/v1/health")), true);
  check("poll made at least one health read", transportCalls.length >= 1, true);
}

// Download All identity: the same media under two delivery
// formats or two signed URLs is one download, a different
// episode or part is not.
{
  const key = ThunderLink.mediaIdentityKey;
  check("hls master and dash manifest are one media",
    key("https://cdn.test/videos/abc/master.m3u8"), key("https://cdn.test/videos/abc/manifest.mpd"));
  check("format directory does not split one media",
    key("https://cdn.test/hls/abc/master.m3u8"), key("https://cdn.test/dash/abc/manifest.mpd"));
  check("rendition playlist matches the master",
    key("https://cdn.test/videos/abc/720p.m3u8"), key("https://cdn.test/videos/abc/master.m3u8"));
  check("signed copies of one file match",
    key("https://cdn.test/movie.mp4?sig=aaa&expires=111"),
    key("https://cdn.test/movie.mp4?expires=222&signature=bbb"));
  check("presigned copies of one file match",
    key("https://cdn.test/movie.mp4?X-Amz-Signature=aaa&X-Amz-Expires=60"),
    key("https://cdn.test/movie.mp4?X-Amz-Signature=bbb&X-Amz-Expires=90"));
  check("quality copies of one file match",
    key("https://cdn.test/movie_720p.mp4"), key("https://cdn.test/movie_1080p.mp4"));
  check("different episodes stay apart",
    key("https://cdn.test/show/ep1/master.m3u8") === key("https://cdn.test/show/ep2/master.m3u8"), false);
  check("different parts stay apart",
    key("https://cdn.test/movie-part1.mp4") === key("https://cdn.test/movie-part2.mp4"), false);
  check("kept query value stays in the identity",
    key("https://cdn.test/play.m3u8?id=1") === key("https://cdn.test/play.mpd?id=2"), false);
  check("audio next to video stays apart",
    key("https://cdn.test/movie.mp3") === key("https://cdn.test/movie.mp4"), false);
  check("another host stays apart",
    key("https://a.test/movie.mp4") === key("https://b.test/movie.mp4"), false);
  const plan = ThunderLink.dedupeDownloadAllItems([
    { url: "https://cdn.test/v/master.m3u8", kind: "HLS playlist" },
    { url: "https://cdn.test/v/manifest.mpd", kind: "DASH manifest" },
    { url: "https://cdn.test/other.mp4?sig=1", kind: "Direct media" },
    { url: "https://cdn.test/other.mp4?sig=2", kind: "Direct media" },
    { url: "https://cdn.test/ep2/master.m3u8", kind: "HLS playlist" }
  ]);
  check("dedupe keeps one of each media", plan.items.length, 3);
  check("dedupe counts the skipped rows", plan.skippedDuplicates, 2);
  const upgraded = ThunderLink.dedupeDownloadAllItems([
    { url: "https://cdn.test/v/movie.mp4", kind: "Direct media" },
    { url: "https://cdn.test/v/movie.m3u8", kind: "HLS playlist" }
  ]);
  check("a manifest replaces the direct copy", upgraded.items[0].kind, "HLS playlist");
  const summary = ThunderLink.summarizeDownloadAll({
    skippedDuplicates: 2,
    items: [
      { state: "started" }, { state: "browser" }, { state: "failed" },
      { state: "not-started" }, { state: "pending" }
    ]
  });
  check("summary counts every state",
    [summary.started, summary.browserStarted, summary.failed, summary.notStarted, summary.remaining, summary.done],
    [1, 1, 1, 1, 1, 4]);
  check("summary text names every count",
    ThunderLink.downloadAllSummaryText({
      skippedDuplicates: 2,
      items: [{ state: "started" }, { state: "browser" }, { state: "failed" }, { state: "not-started" }]
    }),
    "Download all: 1 started, 1 started in the browser, 2 duplicates skipped, 1 failed, 1 not started.");

  // A bare number is an identity, not a quality: numbered
  // lessons in one directory are different media, and so are
  // direct files named only by a quality.
  check("bare numeric stems stay apart",
    key("https://cdn.test/course/360.mp4") === key("https://cdn.test/course/480.mp4"), false);
  check("bare height stems stay apart",
    key("https://cdn.test/course/720.mp4") === key("https://cdn.test/course/1080.mp4"), false);
  check("bare numeric playlist stays apart from the master",
    key("https://cdn.test/course/720.m3u8") === key("https://cdn.test/course/master.m3u8"), false);
  check("quality-only direct files stay apart",
    key("https://cdn.test/course/720p.mp4") === key("https://cdn.test/course/1080p.mp4"), false);
  const lessons = ThunderLink.dedupeDownloadAllItems([
    { url: "https://cdn.test/course/360.mp4", kind: "Direct media" },
    { url: "https://cdn.test/course/480.mp4", kind: "Direct media" },
    { url: "https://cdn.test/course/720.mp4", kind: "Direct media" },
    { url: "https://cdn.test/course/1080.mp4", kind: "Direct media" }
  ]);
  check("numbered lessons all queue", [lessons.items.length, lessons.skippedDuplicates], [4, 0]);
  // The same number as a suffix on a named stem is quality
  // evidence, and rendition playlist names still belong to
  // their master.
  check("named stem with height suffix matches",
    key("https://cdn.test/movie_720.mp4"), key("https://cdn.test/movie_1080.mp4"));
  check("rendition playlist with height suffix matches the master",
    key("https://cdn.test/videos/abc/media_720.m3u8"), key("https://cdn.test/videos/abc/master.m3u8"));
  check("chunklist rendition matches the master",
    key("https://cdn.test/videos/abc/chunklist_1080p.m3u8"), key("https://cdn.test/videos/abc/master.m3u8"));

  // A format directory only drops out when the rest of the path
  // names the media. Bare hls and dash directories on one host
  // could be any two videos, so they never merge.
  check("bare hls and dash directories stay apart",
    key("https://cdn.test/hls/master.m3u8") === key("https://cdn.test/dash/manifest.mpd"), false);
  const bareFormats = ThunderLink.dedupeDownloadAllItems([
    { url: "https://cdn.test/hls/master.m3u8", kind: "HLS playlist" },
    { url: "https://cdn.test/dash/manifest.mpd", kind: "DASH manifest" }
  ]);
  check("bare format manifests both queue", [bareFormats.items.length, bareFormats.skippedDuplicates], [2, 0]);
  check("format directory under a named path still merges",
    key("https://cdn.test/videos/abc/hls/master.m3u8"), key("https://cdn.test/videos/abc/dash/manifest.mpd"));
  check("different videos under format directories stay apart",
    key("https://cdn.test/hls/video1/master.m3u8") === key("https://cdn.test/dash/video2/manifest.mpd"), false);
  check("different parents under format directories stay apart",
    key("https://cdn.test/a/hls/master.m3u8") === key("https://cdn.test/b/dash/manifest.mpd"), false);

  // Every planned item is accounted: a full popup plan (the
  // yt-dlp card over a capped source list) runs whole, items
  // past the limit are not started with a reason, and an item
  // that cannot run as planned is skipped with a reason.
  const fullPlan = [{ type: "ytdlp", label: "This video", formatSelector: "best", filename: "video.mp4" }];
  for (let i = 0; i < 100; i += 1) {
    fullPlan.push({ type: "source", label: "clip" + i + ".mp4", url: "https://cdn.test/clips/clip" + i + ".mp4", kind: "Direct media" });
  }
  const preparedFull = ThunderLink.prepareDownloadAllItems(fullPlan, 101);
  check("full plan keeps every item", preparedFull.length, 101);
  check("full plan runs whole", preparedFull.every((item) => item.state === "pending"), true);
  check("full plan total matches the button count",
    ThunderLink.summarizeDownloadAll({ items: preparedFull }).total, 101);
  const overPlan = ThunderLink.prepareDownloadAllItems(
    fullPlan.concat([{ type: "source", label: "extra.mp4", url: "https://cdn.test/extra.mp4", kind: "Direct media" }]), 101);
  check("over-limit item stays in the run", overPlan.length, 102);
  check("over-limit item is not started with a reason",
    [overPlan[101].state, /limit of 101/.test(overPlan[101].error)], ["not-started", true]);
  const overCounts = ThunderLink.summarizeDownloadAll({ items: overPlan });
  check("over-limit accounting adds up",
    [overCounts.total, overCounts.remaining, overCounts.notStarted], [102, 101, 1]);
  const noSelector = ThunderLink.prepareDownloadAllItems([
    { type: "ytdlp", label: "This video", filename: "video.mp4" },
    { type: "source", label: "clip.mp4", url: "https://cdn.test/clip.mp4", kind: "Direct media" }
  ], 101);
  check("missing format selector is skipped, not dropped",
    [noSelector.length, noSelector[0].state, /No downloadable format/.test(noSelector[0].error)],
    [2, "skipped", true]);
  check("skipped row counts in the summary",
    ThunderLink.downloadAllSummaryText({ items: [{ state: "started" }, noSelector[0]] }),
    "Download all: 1 started, 1 skipped.");
  const noAddress = ThunderLink.prepareDownloadAllItems([
    { type: "source", label: "mystery", kind: "Direct media" }
  ], 101);
  check("row without an address is skipped with a reason",
    [noAddress[0].state, /no downloadable address/.test(noAddress[0].error)], ["skipped", true]);
  // A settled row never merges with or replaces a pending row
  // for the same media during dedupe.
  const settledKept = ThunderLink.dedupeDownloadAllItems([
    { type: "source", label: "movie.mp4", url: "https://cdn.test/v/movie.mp4", kind: "Direct media", state: "pending" },
    { type: "source", label: "master.m3u8", url: "https://cdn.test/v/master.m3u8", kind: "HLS playlist", state: "not-started", error: "Over the limit." }
  ]);
  check("settled manifest does not replace the pending file",
    [settledKept.items.length, settledKept.items[0].state, settledKept.skippedDuplicates],
    [2, "pending", 0]);
  check("unsaved progress is named in the summary",
    ThunderLink.downloadAllSummaryText({ items: [{ state: "started" }], persistError: "nope" }),
    "Download all: 1 started, progress could not be saved.");
}

// Requests the app cannot repeat as a plain GET stay with the
// browser: a submission body and an Authorization header never
// reach the downloads API or the session bundle.
check("plain GET repeats", ThunderLink.requestNeedsOriginalRequest("GET", ["Accept", "Referer"]), false);
check("HEAD repeats", ThunderLink.requestNeedsOriginalRequest("HEAD", []), false);
check("missing method reads as GET", ThunderLink.requestNeedsOriginalRequest(undefined, []), false);
check("POST needs the original", ThunderLink.requestNeedsOriginalRequest("POST", ["Content-Type"]), true);
check("PUT needs the original", ThunderLink.requestNeedsOriginalRequest("put", []), true);
check("Authorization needs the original",
  ThunderLink.requestNeedsOriginalRequest("GET", ["Accept", "Authorization"]), true);
check("header name case does not matter",
  ThunderLink.requestNeedsOriginalRequest("GET", ["authorization"]), true);
check("Proxy-Authorization needs the original",
  ThunderLink.requestNeedsOriginalRequest("GET", ["Proxy-Authorization"]), true);
check("cookies alone repeat through the session",
  ThunderLink.requestNeedsOriginalRequest("GET", ["Cookie", "User-Agent"]), false);
check("missing header list is empty", ThunderLink.requestNeedsOriginalRequest("GET", undefined), false);

// Firefox media navigation takeover: only a main-frame GET to
// a media file, with the setting and token loaded, pairing
// known, and the app known to be answering on a fresh health
// check. Everything else stays with the browser, and the
// sign-in and original-request answers only report when the
// takeover would otherwise have happened.
const readyNav = {
  type: "main_frame",
  url: "https://cdn.test/movie.mp4?token=1",
  method: "GET",
  interceptEnabled: true,
  interceptSettingLoaded: true,
  tokenKnown: true,
  tokenLoaded: true,
  healthOk: true,
  healthAgeMs: 1000,
  needsOriginalRequest: false,
  authChallenged: false,
  urlHasCredentials: false
};
const nav = (overrides) => ThunderLink.mediaNavigationDecision({ ...readyNav, ...overrides });
check("main-frame media navigation is taken over", nav({}), "take-over");
check("embedded player frame is left alone", nav({ type: "sub_frame" }), "leave");
check("embedded frame submission is not reported", nav({ type: "sub_frame", method: "POST", authChallenged: true }), "leave");
check("media fetch is left alone", nav({ type: "media" }), "leave");
check("playlist navigation is left alone", nav({ url: "https://cdn.test/stream.m3u8" }), "leave");
check("manifest navigation is left alone", nav({ url: "https://cdn.test/stream.mpd" }), "leave");
check("page navigation is left alone", nav({ url: "https://cdn.test/watch" }), "leave");
check("non-http media address is left alone", nav({ url: "ftp://cdn.test/movie.mp4" }), "leave");
check("media extension must end the path", nav({ url: "https://cdn.test/movie.mp4.exe" }), "leave");
check("uppercase media extension is taken over", nav({ url: "https://cdn.test/MOVIE.MP4" }), "take-over");
check("media fragment address is taken over", nav({ url: "https://cdn.test/movie.mp4#t=3" }), "take-over");
check("setting not loaded yet leaves the navigation", nav({ interceptSettingLoaded: false }), "leave");
check("intercept off leaves the navigation", nav({ interceptEnabled: false }), "leave");
check("token not loaded yet leaves the navigation", nav({ tokenLoaded: false }), "leave");
check("unpaired browser keeps the navigation", nav({ tokenKnown: false }), "leave");
check("closed app leaves the navigation with the browser", nav({ healthOk: false }), "leave");
check("unknown health leaves the navigation", nav({ healthAgeMs: Infinity }), "leave");
check("missing health age leaves the navigation", nav({ healthAgeMs: undefined }), "leave");
check("health at the freshness limit is trusted",
  nav({ healthAgeMs: ThunderLink.MEDIA_NAVIGATION_HEALTH_MAX_AGE_MS }), "take-over");
check("stale health leaves the navigation",
  nav({ healthAgeMs: ThunderLink.MEDIA_NAVIGATION_HEALTH_MAX_AGE_MS + 1 }), "leave");
check("negative health age leaves the navigation", nav({ healthAgeMs: -1 }), "leave");
check("submission stays with the browser", nav({ method: "POST" }), "leave-original-request");
check("remembered original request stays with the browser",
  nav({ needsOriginalRequest: true }), "leave-original-request");
check("remembered sign-in challenge stays with the browser",
  nav({ authChallenged: true }), "leave-sign-in");
check("credentials in the address stay with the browser",
  nav({ urlHasCredentials: true }), "leave-sign-in");
check("sign-in reason wins over a submission",
  nav({ method: "POST", authChallenged: true }), "leave-sign-in");
check("HEAD navigation asks for no file", nav({ method: "HEAD" }), "leave");
check("lowercase get is taken over", nav({ method: "get" }), "take-over");
check("missing method reads as GET", nav({ method: undefined }), "take-over");
check("submission is not reported while the app is closed",
  nav({ method: "POST", healthOk: false }), "leave");
check("sign-in is not reported while unpaired",
  nav({ authChallenged: true, tokenKnown: false }), "leave");
check("empty decision input leaves the navigation",
  ThunderLink.mediaNavigationDecision(), "leave");
check("media file address check", ThunderLink.isMediaFileUrl("https://cdn.test/song.flac"), true);
check("playlist is not a media file address", ThunderLink.isMediaFileUrl("https://cdn.test/stream.m3u8"), false);

// Server identity: the extension pins the proof key from pairing
// and verifies the app with a fresh nonce before any token or
// session bundle is sent. A program squatting on the port cannot
// answer the challenge, so nothing authenticated reaches it.
{
  const PROOF_KEY = "ab".repeat(32);
  const proofFor = (nonce, key = PROOF_KEY) => createHmac("sha256", Buffer.from(key, "hex"))
    .update("thunderload-link-challenge-v1:" + nonce).digest("hex");
  function seededStorage(value) {
    const map = new Map();
    if (value) map.set(ThunderLink.LINK_TOKEN_KEY, value);
    return {
      map,
      get: async (key) => ({ [key]: map.get(key) }),
      set: async (object) => { for (const [k, v] of Object.entries(object)) map.set(k, v); },
      remove: async (key) => { map.delete(key); }
    };
  }
  function proofClient(fetchFn, storage, WebSocketCtor = null) {
    return ThunderLink.createLinkClient({
      fetchFn, WebSocketCtor, storage,
      browserLabel: async () => "Chrome", extensionVersion: () => "0.0.0"
    });
  }
  const session = { cookies: [{ name: "sid", value: "secret" }] };
  const inspectMapped = () => ThunderLink.mapActionToLink("video.inspect",
    { url: "https://x.test/v.m3u8", session });

  // A token paired before proof keys existed never sends again:
  // it must re-pair, and no request leaves at all meanwhile.
  {
    const calls = [];
    const storage = seededStorage({ token: "old-token", browserId: "browser-1" });
    const client = proofClient(async (url) => {
      calls.push(url);
      return { status: 200, json: async () => ({ ok: true, data: {} }) };
    }, storage);
    check("legacy token without proof key is not paired", await client.hasToken(), false);
    const reply = await client.requestMapped("video.inspect", inspectMapped(), 1000);
    check("legacy token asks for pairing again", reply.cause, "pairing-needed");
    check("legacy token sent nothing", calls, []);
  }

  // A squatter that cannot prove the pinned key gets no token,
  // no session, and the pairing is kept for the real app.
  {
    const calls = [];
    const storage = seededStorage(
      { token: "tok", browserId: "browser-1", serverProofKey: PROOF_KEY });
    const client = proofClient(async (url, options) => {
      calls.push({ url, headers: options.headers, body: options.body });
      if (url.endsWith("/v1/health")) {
        return { status: 200, json: async () => ({ app: "ThunderLoad", version: "1", protocol: 1, pairedBrowsers: 1, pairingRequired: false }) };
      }
      if (url.endsWith("/v1/challenge")) {
        return { status: 200, json: async () => ({ ok: true, proof: "00".repeat(32) }) };
      }
      return { status: 200, json: async () => ({ ok: true, jobId: "job-1", jobs: [] }) };
    }, storage);
    const reply = await client.requestMapped("video.inspect", inspectMapped(), 1000);
    check("unproven server reads as proof failed", reply.cause, "proof-failed");
    check("proof failed error names the identity change",
      /identity changed/.test(reply.error) && /Connect again/.test(reply.error), true);
    check("unproven server only saw the challenge",
      calls.map((call) => call.url.split("/").pop()), ["challenge"]);
    check("challenge carried no token",
      calls[0].headers.Authorization, undefined);
    check("pairing kept after a failed proof",
      storage.map.get(ThunderLink.LINK_TOKEN_KEY).token, "tok");
    const jobs = await client.listJobs();
    check("job list also refuses an unproven server", jobs.cause, "proof-failed");
    const control = await client.controlJob("job-1", "pause");
    check("job control also refuses an unproven server", control.cause, "proof-failed");
    check("still nothing but challenges was sent",
      calls.every((call) => call.url.endsWith("/v1/challenge")), true);
    check("no challenge carried the token or the session",
      calls.every((call) => !call.headers.Authorization
        && !String(call.body || "").includes("secret")
        && !String(call.body || "").includes("\"tok\"")), true);
    const health = await client.health();
    check("health fails when the proof fails", health.ok, false);
    check("health reports the proof failure distinctly", health.proofFailed, true);
    check("pairing still kept after health proof failure",
      storage.map.get(ThunderLink.LINK_TOKEN_KEY).serverProofKey, PROOF_KEY);
  }

  // The real app answers the challenge, then the action runs
  // with the token and session, in that order.
  {
    const calls = [];
    const storage = seededStorage(
      { token: "tok", browserId: "browser-1", serverProofKey: PROOF_KEY });
    const client = proofClient(async (url, options) => {
      calls.push({ url, headers: options.headers, body: JSON.parse(options.body || "{}") });
      if (url.endsWith("/v1/challenge")) {
        return { status: 200, json: async () => ({ ok: true, proof: proofFor(calls[calls.length - 1].body.nonce) }) };
      }
      if (url.endsWith("/v1/health")) {
        return { status: 200, json: async () => ({ app: "ThunderLoad", version: "1", protocol: 1, pairedBrowsers: 1, pairingRequired: false }) };
      }
      return { status: 200, json: async () => ({ ok: true, data: { variants: [] } }) };
    }, storage);
    check("health passes with a good proof", (await client.health()).ok, true);
    const reply = await client.requestMapped("video.inspect", inspectMapped(), 1000);
    check("proven server runs the action", reply.ok, true);
    check("challenge ran before the action",
      calls.map((call) => call.url.split("/").pop()),
      ["health", "challenge", "challenge", "inspect"]);
    check("action carried the token",
      calls[3].headers.Authorization, "Bearer tok");
    check("action carried the session", calls[3].body.session, session);
    const nonces = calls.filter((call) => call.url.endsWith("/v1/challenge"))
      .map((call) => call.body.nonce);
    check("each challenge used a fresh nonce",
      nonces.length === 2 && nonces[0] !== nonces[1]
        && nonces.every((nonce) => /^[0-9a-f]{64}$/.test(nonce)), true);
  }

  // Pairing without a proof key (an old app, or a squatter that
  // does not know the protocol) stores nothing.
  {
    const storage = seededStorage(null);
    const client = proofClient(async () => ({
      status: 200,
      json: async () => ({ ok: true, token: "tok", browserId: "browser-1" })
    }), storage);
    const paired = await client.pair();
    check("pairing without a proof key fails", paired.ok, false);
    check("pairing without a proof key stores nothing", storage.map.size, 0);
    check("pairing without a proof key is not paired", await client.hasToken(), false);
  }

  // Pairing with a proof key pins it beside the token.
  {
    const storage = seededStorage(null);
    const client = proofClient(async () => ({
      status: 200,
      json: async () => ({
        ok: true, token: "tok", browserId: "browser-1", serverProofKey: PROOF_KEY
      })
    }), storage);
    check("pairing with a proof key succeeds", (await client.pair()).ok, true);
    check("proof key pinned beside the token",
      storage.map.get(ThunderLink.LINK_TOKEN_KEY).serverProofKey, PROOF_KEY);
    check("paired after pinning", await client.hasToken(), true);
  }

  // A closed app is not a proof failure: nothing answered the
  // challenge, so the state stays app-not-running (and keeps
  // the browser fallback that state earns), with the pairing
  // still stored.
  {
    const calls = [];
    const storage = seededStorage(
      { token: "tok", browserId: "browser-1", serverProofKey: PROOF_KEY });
    const client = proofClient(async (url) => {
      calls.push(url);
      throw new Error("connection refused");
    }, storage);
    const reply = await client.requestMapped("video.inspect", inspectMapped(), 1000);
    check("closed app reads as app not running", reply.cause, "app-not-running");
    check("closed app only saw the challenge attempt",
      calls.map((url) => url.split("/").pop()), ["challenge"]);
    const health = await client.health();
    check("closed app health is not a proof failure",
      [health.ok, health.proofFailed === true], [false, false]);
    check("pairing kept while the app is closed",
      storage.map.get(ThunderLink.LINK_TOKEN_KEY).token, "tok");
  }

  // Connect again after an identity change: the old pairing is
  // replaced only by a successful re-pairing. A deny and an
  // answer without a proof key both leave it stored.
  {
    const storage = seededStorage(
      { token: "old-tok", browserId: "browser-1", serverProofKey: PROOF_KEY });
    const denied = proofClient(async () => ({
      status: 403, json: async () => ({ ok: false, code: "pairing_denied", error: "Pairing was declined in ThunderLoad" })
    }), storage);
    check("denied re-pairing fails", (await denied.pair()).ok, false);
    check("denied re-pairing keeps the old pairing",
      storage.map.get(ThunderLink.LINK_TOKEN_KEY),
      { token: "old-tok", browserId: "browser-1", serverProofKey: PROOF_KEY });

    const noKey = proofClient(async () => ({
      status: 200, json: async () => ({ ok: true, token: "new-tok", browserId: "browser-2" })
    }), storage);
    check("re-pairing without a proof key fails", (await noKey.pair()).ok, false);
    check("re-pairing without a proof key keeps the old pairing",
      storage.map.get(ThunderLink.LINK_TOKEN_KEY).token, "old-tok");

    const NEW_KEY = "cd".repeat(32);
    const repaired = proofClient(async () => ({
      status: 200,
      json: async () => ({ ok: true, token: "new-tok", browserId: "browser-2", serverProofKey: NEW_KEY })
    }), storage);
    check("successful re-pairing succeeds", (await repaired.pair()).ok, true);
    check("successful re-pairing replaces token and pin",
      [storage.map.get(ThunderLink.LINK_TOKEN_KEY).token,
        storage.map.get(ThunderLink.LINK_TOKEN_KEY).serverProofKey],
      ["new-tok", NEW_KEY]);
  }

  // The event stream proves the server before the token rides
  // the first frame.
  {
    const sockets = [];
    class FakeSocket {
      constructor(url) { this.url = url; this.readyState = 0; this.sent = []; sockets.push(this); }
      send(data) { this.sent.push(data); }
      close() { this.readyState = 3; }
    }
    const storage = seededStorage(
      { token: "tok", browserId: "browser-1", serverProofKey: PROOF_KEY });
    const squatter = proofClient(async () => ({
      status: 200, json: async () => ({ ok: true, proof: "00".repeat(32) })
    }), storage, FakeSocket);
    await squatter.connectEvents();
    check("no socket to an unproven server", sockets.length, 0);
    squatter.disconnectEvents();

    const real = proofClient(async (url, options) => ({
      status: 200,
      json: async () => ({ ok: true, proof: proofFor(JSON.parse(options.body).nonce) })
    }), storage, FakeSocket);
    await real.connectEvents();
    check("socket opens to a proven server", sockets.length, 1);
    sockets[0].onopen();
    check("auth frame carries the token after proof",
      JSON.parse(sockets[0].sent[0]), { type: "auth", token: "tok" });
    real.disconnectEvents();
  }
}

console.log(passed + " passed, " + failed + " failed");
if (failed) process.exit(1);
