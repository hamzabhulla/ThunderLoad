import { readFile, access } from "node:fs/promises";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const ext = resolve(root, "extension");
for (const file of ["background.js","content.js","hook.js","link.js","popup.html","popup.css","popup.js","icons/16.png","icons/32.png","icons/48.png","icons/128.png"]) await access(resolve(ext,file));
const chromium = JSON.parse(await readFile(resolve(ext,"manifest.json"),"utf8"));
const firefox = JSON.parse(await readFile(resolve(ext,"manifest.firefox.json"),"utf8"));
// Why the extension requests broad host access: IDM-style automatic video
// detection cannot work with activeTab-only access. The content script must
// run on every page (content_scripts, <all_urls>) so the hover button appears
// over any video without a click, and the background must observe media
// traffic (webRequest + host_permissions) to catch streams the DOM scan
// cannot see (fetch/XHR-loaded media, cross-origin iframes). The earlier
// minimal-permission stance is intentionally given up for this feature;
// nothing is blocked, modified or exfiltrated — observation feeds the local
// download list only.
for (const [name,manifest] of [["Chromium",chromium],["Firefox",firefox]]) {
  if (manifest.manifest_version !== 3 || !manifest.version || !manifest.name || !manifest.action?.default_popup) throw new Error(name+" manifest metadata is invalid");
  if (!manifest.permissions?.includes("activeTab") || !manifest.permissions?.includes("downloads")) throw new Error(name+" manifest lacks activeTab or downloads");
  if (!manifest.permissions?.includes("webRequest")) throw new Error(name+" manifest lacks webRequest for media-traffic observation");
  if (!manifest.permissions?.includes("storage")) throw new Error(name+" manifest lacks storage for the intercept toggle and persisted detections");
  if (manifest.permissions?.includes("nativeMessaging")) throw new Error(name+" must not declare nativeMessaging: the extension talks to the app over ThunderLink only");
  if (!manifest.host_permissions?.includes("<all_urls>")) throw new Error(name+" must request <all_urls> host access for automatic detection");
  const script = manifest.content_scripts?.[0];
  if (!script || !script.matches?.includes("<all_urls>") || !script.js?.includes("content.js") || script.run_at !== "document_idle" || script.all_frames !== true) throw new Error(name+" must auto-inject content.js on every page (all frames, document_idle)");
  // The MAIN-world hook (hook.js) runs in the page's own
  // JavaScript world at document_start so it can wrap MediaSource /
  // fetch / XHR before page scripts run. Chrome supports world MAIN
  // since 111 (manifest requires 116); Firefox since 128 (manifest
  // requires 128.0) — older Firefox ignores the key and runs the
  // script isolated, where it observes nothing (harmless no-op).
  const hook = manifest.content_scripts?.find((entry) => entry.world === "MAIN");
  if (!hook || !hook.js?.includes("hook.js") || hook.run_at !== "document_start" || hook.all_frames !== true) throw new Error(name+" must inject hook.js in the MAIN world at document_start (all frames)");
}
if (!firefox.browser_specific_settings?.gecko?.id) throw new Error("Firefox manifest needs a stable Gecko add-on ID");
// Firefox blocking build + GenericIE + interception transport
// + live/subtitles. Firefox — and only Firefox — requests
// webRequestBlocking so the background can cancel a navigation to a
// direct media file and hand it to the desktop engine; Chrome MV3
// cannot block, so its manifest must NOT carry the permission.
if (!firefox.permissions?.includes("webRequestBlocking")) throw new Error("Firefox manifest must request webRequestBlocking for the blocking download handoff");
if (chromium.permissions?.includes("webRequestBlocking")) throw new Error("Chromium manifest must NOT request webRequestBlocking (MV3 cannot block)");
// Check data_collection_permissions too: without it AMO rejects
// the submission outright, and a missing field would otherwise
// pass this validator unnoticed.
// Categories per MDN browser_specific_settings (gecko):
// required holds "none" alone, or one or more of the personal-data
// categories; optional holds one or more of those plus
// technicalAndInteraction, which can never be required.
const DATA_COLLECTION_REQUIRED = new Set(["authenticationInfo", "bookmarksInfo", "browsingActivity", "financialAndPaymentInfo", "healthInfo", "locationInfo", "personalCommunications", "personallyIdentifyingInfo", "searchTerms", "websiteActivity", "websiteContent"]);
const DATA_COLLECTION_OPTIONAL = new Set([...DATA_COLLECTION_REQUIRED, "technicalAndInteraction"]);
const dcp = firefox.browser_specific_settings?.gecko?.data_collection_permissions;
if (!dcp || !Array.isArray(dcp.required) || !dcp.required.length) throw new Error("Firefox manifest.firefox.json must declare browser_specific_settings.gecko.data_collection_permissions.required (AMO rejects new submissions without it)");
if (dcp.required.includes("none") && dcp.required.length !== 1) throw new Error("Firefox manifest.firefox.json data_collection_permissions.required must be exactly [\"none\"] when it declares no collection");
for (const category of dcp.required) {
  if (category !== "none" && !DATA_COLLECTION_REQUIRED.has(category)) throw new Error("Firefox manifest.firefox.json data_collection_permissions.required lists unknown category " + JSON.stringify(category));
}
if (dcp.optional !== undefined) {
  if (!Array.isArray(dcp.optional) || !dcp.optional.length) throw new Error("Firefox manifest.firefox.json data_collection_permissions.optional must be a non-empty array when present");
  for (const category of dcp.optional) {
    if (!DATA_COLLECTION_OPTIONAL.has(category)) throw new Error("Firefox manifest.firefox.json data_collection_permissions.optional lists unknown category " + JSON.stringify(category));
  }
}
// Chromium and Firefox ship the same extension, so version, name,
// and the permission sets must agree. The one intentional
// difference is webRequestBlocking, Firefox-only (MV3 cannot block
// on Chromium).
if (chromium.version !== firefox.version) throw new Error("Extension manifests disagree on version: manifest.json has " + chromium.version + ", manifest.firefox.json has " + firefox.version);
if (chromium.name !== firefox.name) throw new Error("Extension manifests disagree on name: manifest.json has " + JSON.stringify(chromium.name) + ", manifest.firefox.json has " + JSON.stringify(firefox.name));
const FIREFOX_ONLY_PERMISSIONS = new Set(["webRequestBlocking"]);
for (const key of ["permissions", "optional_permissions", "host_permissions"]) {
  const chromiumSet = new Set(chromium[key] ?? []);
  const firefoxSet = new Set(firefox[key] ?? []);
  for (const permission of chromiumSet) if (!firefoxSet.has(permission)) throw new Error("Permission " + JSON.stringify(permission) + " is in manifest.json " + key + " but missing from manifest.firefox.json");
  for (const permission of firefoxSet) if (!chromiumSet.has(permission) && !(key === "permissions" && FIREFOX_ONLY_PERMISSIONS.has(permission))) throw new Error("Permission " + JSON.stringify(permission) + " is in manifest.firefox.json " + key + " but missing from manifest.json");
}
// yt-dlp routing contract. The background must handle the
// new YTDLP message types; the panel and popup must show the tool by
// name on the consent + progress steps ("yt-dlp download ho raha
// hai" / "Deno download ho raha hai") and must never show a generic
// "downloading tool" label. No manifest permission is needed for
// this (the tools run in the desktop app, not the extension).
const background = await readFile(resolve(ext, "background.js"), "utf8");
// The background uses the alarms API for its 30 s intercept-flush
// ticker (alarms.create + onAlarm). The same background.js ships in
// both builds, so both manifests must declare the permission: the
// code falls back to setInterval without it, which is unreliable
// in an MV3 service worker, so a missing declaration would silently
// degrade the flush instead of failing loudly. The alarms
// disclosure lives in PRIVACY.md; this check covers
// manifest-vs-code consistency only.
if (background.includes("alarms.create") || background.includes("alarms.onAlarm")) {
  for (const [name, manifest] of [["Chromium", chromium], ["Firefox", firefox]]) {
    if (!manifest.permissions?.includes("alarms")) throw new Error(name + " manifest must declare the alarms permission used by background.js");
  }
}
for (const type of ["YTDLP_INSPECT", "YTDLP_DOWNLOAD", "YTDLP_ENSURE_TOOL", "YTDLP_TOOLS_STATUS", "YTDLP_CHECK_UPDATE", "YTDLP_OPEN_MANUAL_PAGE"]) {
  if (!background.includes('"' + type + '"')) throw new Error("background.js must handle " + type);
}
if (!background.includes("ytdlp.inspect") || !background.includes("ytdlp.download")) throw new Error("background.js must forward yt-dlp actions to the desktop app");
const content = await readFile(resolve(ext, "content.js"), "utf8");
const popup = await readFile(resolve(ext, "popup.js"), "utf8");
for (const [name, text] of [["content.js", content], ["popup.js", popup]]) {
  if (!text.includes("download ho raha hai")) throw new Error(name + " must name the tool in the download progress text");
  if (/downloading tool/i.test(text)) throw new Error(name + " must not use a generic downloading-tool label");
  if (!text.includes("or download it yourself")) throw new Error(name + " must offer the manual download alternative");
}
if (!content.includes("YTDLP_INSPECT") || !content.includes("YTDLP_DOWNLOAD")) throw new Error("content.js must run the yt-dlp panel flow");
if (!popup.includes("YTDLP_INSPECT") || !popup.includes("YTDLP_DOWNLOAD")) throw new Error("popup.js must run the yt-dlp inspect flow");
// Auth forwarding + IDM-style panel contract. yt-dlp
// inspect and download must carry the page URL as the referer, so a
// login-walled video inspects and downloads with the session instead
// of 403ing (cookies + UA ride the session bundle).
// The panel must show live progress for a download started from it:
// the background passes the jobId through, and content.js
// renders the progress section and tracks download.* events.
if (!background.includes("referer: pageUrl") || !background.includes("referer: message.pageUrl")) throw new Error("background.js must forward the page URL as the referer for yt-dlp inspect and download");
if (!background.includes("jobId")) throw new Error("background.js must pass the jobId through to the panel");
if (!content.includes("p-progress") || !content.includes("download.progress")) throw new Error("content.js must show live download progress in the panel");
if (!content.includes("p-title-text")) throw new Error("content.js must show the video/page title at the top of the panel");
// Firefox blocking build + GenericIE + interception transport
// + live/subtitles. The generic result lives on a separate cache key
// and never overwrites a real inspect; an intercepted download is
// queued and retried instead of dropped; the panel/popup show live
// rows, subtitle tracks, and the waiting-intercept note.
if (!background.includes('"YTDLP_INSPECT_GENERIC"')) throw new Error("background.js must handle the GenericIE fallback inspect");
if (!background.includes("generic: true") || !background.includes("generic:")) throw new Error("background.js must keep generic results on a separate cache key and never let them overwrite a real inspect");
if (!background.includes("queueIntercept") || !background.includes("INTERCEPT_RETRY_DELAYS_MS")) throw new Error("background.js must queue an intercepted download and retry the handoff instead of dropping it");
// A sign-in challenge is observed, never answered: the
// background registers the challenge listener without a
// blocking option and must not grow a credential path, and
// neither manifest may request the permission that answering
// a challenge would need.
if (!background.includes("onAuthRequired")) throw new Error("background.js must observe sign-in challenges so a download behind one stays with the browser");
if (/authCredentials|asyncBlocking|webRequestAuthProvider/.test(background)) throw new Error("background.js must observe sign-in challenges only, never supply credentials or cancel the challenge");
for (const [name, manifest] of [["Chromium", chromium], ["Firefox", firefox]]) {
  if (manifest.permissions?.includes("webRequestAuthProvider")) throw new Error(name + " manifest must not request webRequestAuthProvider: challenges are observed, not answered");
}
if (!background.includes("thunderload.interceptQueue.v1")) throw new Error("background.js must persist the intercept queue so a worker restart cannot drop a waiting download");
if (!background.includes('"GET_INTERCEPT_STATUS"')) throw new Error("background.js must report the waiting intercept queue to the panel/popup");
if (!background.includes("onBeforeRequest") || !background.includes('"blocking"')) throw new Error("background.js must cancel direct-media navigations on Firefox only");
// The blocking listener takes over top-level navigations
// only: a sub-frame loading a media file is an embedded
// player, never a download to cancel and queue.
if (!background.includes('types: ["main_frame"] }, ["blocking"]')) throw new Error("background.js must register the blocking navigation listener for main_frame only");
if (!background.includes("mediaNavigationDecision")) throw new Error("background.js must decide media navigations through the tested decision in link.js");
if (!content.includes("hls.subtitles.download")) throw new Error("content.js must forward subtitle downloads to the desktop app");
for (const [name, text] of [["content.js", content], ["popup.js", popup]]) {
  if (!text.includes("Live · ")) throw new Error(name + " must prefix live rows with Live");
  if (!text.includes("subtitles")) throw new Error(name + " must surface subtitle tracks");
}
// The panel asks the background directly (GET_INTERCEPT_STATUS); the
// popup reads the same queue from GET_ACTIVE_SOURCES' response
// (pendingIntercepts) — both must show the waiting-intercept note.
if (!content.includes("GET_INTERCEPT_STATUS")) throw new Error("content.js must show the waiting-intercept note");
if (!popup.includes("pendingIntercepts")) throw new Error("popup.js must show the waiting-intercept note");
if (!content.includes("YTDLP_INSPECT_GENERIC") || !popup.includes("YTDLP_INSPECT_GENERIC")) throw new Error("content.js and popup.js must trigger the GenericIE fallback when nothing was found");
// ThunderLink: the direct connection to the desktop app. Both
// manifests must carry the loopback host permission (explicit,
// even though <all_urls> covers it, so the intent survives a
// future narrowing of host access), Firefox must load link.js
// before background.js, and the routing contract (action mapping,
// pairing, status) must live in link.js with the background
// driving it. The Gecko ID is deliberately not pinned here: it
// stays whatever the manifest carries until the owner names the
// real one.
for (const [name, manifest] of [["Chromium", chromium], ["Firefox", firefox]]) {
  if (!manifest.host_permissions?.includes("http://127.0.0.1:47823/*")) throw new Error(name + " manifest must carry the ThunderLink loopback host permission");
}
if (JSON.stringify(firefox.background?.scripts) !== JSON.stringify(["link.js", "background.js"])) throw new Error("Firefox background scripts must load link.js before background.js");
const link = await readFile(resolve(ext, "link.js"), "utf8");
for (const needle of ["127.0.0.1:47823", "/v1/health", "/v1/pair", "/v1/inspect", "/v1/download", "/v1/subtitles", "/v1/tools/status", "/v1/tools/ensure", "/v1/tools/check-update", "/v1/jobs", "/v1/events", "choosePath", "detectBrowserLabel"]) {
  if (!link.includes(needle)) throw new Error("link.js must carry the ThunderLink contract piece " + needle);
}
for (const type of ["LINK_STATUS", "LINK_PAIR", "LINK_JOB_CONTROL"]) {
  if (!background.includes('"' + type + '"')) throw new Error("background.js must handle " + type);
}
if (!background.includes("requestEngine")) throw new Error("background.js must route engine actions through requestEngine");
console.log("Extension manifests and required assets are valid.");

// The old transport is gone: no extension file may reference it.
for (const [name, text] of [["background.js", background], ["content.js", content], ["popup.js", popup], ["link.js", link]]) {
  if (/connectNative|nativeMessaging|com\.thunderload\.host/.test(text)) throw new Error(name + " must not reference the removed native messaging transport");
}
