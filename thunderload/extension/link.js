// ThunderLink client: the extension side of the direct connection
// to the desktop app (engine link.rs). The app listens on
// 127.0.0.1:47823; this module talks to it over HTTP and a
// WebSocket, pairs once with an Allow prompt in the app, and then
// carries inspect, download, subtitles, yt-dlp tool actions and
// job control with the pairing token. Pairing also pins a server
// proof key the app derives from its persistent identity, and
// before any token or session cookies are sent the app must
// answer a fresh-nonce challenge under that key, so a program
// squatting on the port gets neither. The first pairing itself
// is trust on first use: whatever answers the pair call that day
// is what gets pinned. The choice logic lives here so it can be
// tested on its own (link.test.mjs).
//
// This file is loaded three ways: importScripts in the Chrome
// service worker, a background script before background.js in
// Firefox, and a plain script tag in the popup. It attaches one
// namespace, globalThis.ThunderLink, and touches no extension API
// itself: fetch, WebSocket and storage are injected by the caller,
// which is also how the Node tests drive it.
(() => {
  "use strict";

  const LINK_BASE_URL = "http://127.0.0.1:47823";
  const LINK_WS_URL = "ws://127.0.0.1:47823/v1/events";
  const LINK_TOKEN_KEY = "thunderload.linkToken.v1";
  // The health check gates every action, so it must answer fast or
  // not at all: a refused connection on loopback is instant, and
  // anything slower than this is not the app answering.
  const HEALTH_TIMEOUT_MS = 1200;
  // The app waits 60 s for the Allow tap; the pair call waits a
  // little longer so the app's own timeout answer wins.
  const PAIR_TIMEOUT_MS = 70000;
  // The identity challenge gates every authenticated call, so it
  // gets a short leash like health: the real app answers at once,
  // and a squatter that hangs only delays the fallback briefly.
  const PROOF_TIMEOUT_MS = 3000;

  // Plain status lines. Each state names what is true and what to
  // do next; there is no generic "not connected" line. The popup
  // and the panel render these verbatim.
  const LINK_STATUS_TEXT = {
    connected: "Connected to the ThunderLoad app.",
    pairing: "Check the ThunderLoad app and tap Allow.",
    "pairing-needed": "ThunderLoad app is running. Connect this browser to download with it.",
    "proof-failed": "The ThunderLoad app identity changed, so this browser no longer trusts it. Tap Connect again and choose Allow in the app to reconnect.",
    "app-not-running": "ThunderLoad app is not running. Open the app, then check again.",
    checking: "Checking the ThunderLoad app…"
  };

  // The browser label is only the name shown in the app's Allow
  // prompt, and it is self-asserted: the app binds the pairing to
  // the extension id in the Origin header the browser sends, so
  // re-pairing from this extension replaces this entry while the
  // same label from another origin gets its own. Every browser
  // should still send its own name so the prompt and Settings
  // read clearly. Detection order matters:
  // Edge, Opera and Brave user agents all contain "Chrome", so the
  // specific names are checked before the generic one. Brave hides
  // from the user agent on purpose; the caller passes the
  // navigator.brave probe result in.
  function detectBrowserLabel({ userAgent = "", brands = [], isFirefox = false, isBrave = false } = {}) {
    if (isFirefox) return "Firefox";
    const brandText = (Array.isArray(brands) ? brands : []).join(" ");
    const ua = String(userAgent || "");
    if (/\bEdg(?:e|A|iOS)?\//.test(ua) || /Microsoft Edge/.test(brandText)) return "Edge";
    if (/\bOPR\/|\bOpera\b/.test(ua) || /\bOpera\b/.test(brandText)) return "Opera";
    if (isBrave || /\bBrave\b/.test(brandText)) return "Brave";
    if (/\bVivaldi\//.test(ua)) return "Vivaldi";
    if (/\bArc\//.test(ua)) return "Arc";
    if (/\bYaBrowser\//.test(ua)) return "Yandex Browser";
    if (/\bSamsungBrowser\//.test(ua)) return "Samsung Internet";
    if (/\bFirefox\//.test(ua)) return "Firefox";
    if (/\bChromium\//.test(ua)) return "Chromium";
    if (/\bChrome\//.test(ua) || /\bHeadlessChrome\//.test(ua) || /Google Chrome/.test(brandText)) return "Chrome";
    if (/\bSafari\//.test(ua)) return "Safari";
    return "Browser";
  }

  // Whether one action can run, and how. The link carries every
  // engine action whenever the app answers its health check.
  // Pairing only starts from a user action (a Download tap, the
  // Connect button), never from an automatic inspect or an
  // intercepted download retry: an Allow dialog nobody asked for
  // would train the user to tap Allow blindly. An automatic
  // action without a token reports pairing-needed instead of
  // starting anything, and a silent app reports app-not-running;
  // both are plain states the caller renders, never a silent
  // fallback to another transport. A failed identity proof is
  // its own state, proof-failed: something answered but did not
  // prove it is the app this browser paired with. No action
  // runs and nothing authenticated is sent. Even a user tap on
  // a download does not re-pair from here, because replacing
  // the pinned identity should be a deliberate Connect again
  // tap after reading why, never a side effect of a download
  // tap. The old pairing stays stored until that re-pairing
  // succeeds, so a denied or failed attempt loses nothing.
  function choosePath({ healthOk, hasToken, userInitiated, linkSupported, proofFailed }) {
    if (!linkSupported) return "unsupported";
    if (proofFailed) return "proof-failed";
    if (!healthOk) return "app-not-running";
    if (hasToken) return "link";
    return userInitiated ? "pair-then-link" : "pairing-needed";
  }

  // The status the UI shows, from the last health answer and the
  // token state. Health pairingRequired only says no browser has
  // paired yet; this browser's own token is what counts here, so
  // the flag is not an input.
  function linkStatusFrom({ healthOk, hasToken, pairing, proofFailed }) {
    if (pairing) return { state: "pairing", path: "link" };
    if (proofFailed) return { state: "proof-failed", path: "link" };
    if (healthOk && hasToken) return { state: "connected", path: "link" };
    if (healthOk) return { state: "pairing-needed", path: "link" };
    return { state: "app-not-running", path: "none" };
  }

  // Opening the closed app from the extension. The
  // installer registers thunderload:// for the app, and the bare
  // open URL is the only one this extension ever fires: it carries
  // no download, no arguments, nothing for the app to act on
  // beyond coming forward. The button shows only when nothing is
  // answering (app-not-running). When the app answers, Connect
  // or the connected line is the next step, not Open.
  const OPEN_APP_URL = "thunderload://open";
  const OPEN_APP_POLL_INTERVAL_MS = 1000;
  const OPEN_APP_POLL_TIMEOUT_MS = 30000;
  const OPEN_APP_FAILED_TEXT = "ThunderLoad did not start. Open the app yourself, then check again.";
  const OPEN_APP_OPENING_TEXT = "Opening ThunderLoad…";
  function shouldShowOpenAppButton(state) {
    return state === "app-not-running";
  }
  // A status that proves something is answering, so the open-app
  // poll can stop: connected, pairing-needed, a pairing already
  // in flight, or proof-failed, where the app came up with a
  // changed identity and Connect again is the next step, not
  // more polling or another Open tap.
  function isAppAnsweringState(state) {
    return state === "connected" || state === "pairing-needed"
      || state === "pairing" || state === "proof-failed";
  }
  // Bounded health polling after the Open tap. checkStatus is the
  // caller's status read (the background's refresh, which reads
  // health and the stored token; it
  // never pairs, so opening the app cannot trigger an Allow
  // prompt nobody asked for).
  // Polls once at once, then every intervalMs, and gives up at
  // timeoutMs: the deadline is checked before every sleep, so the
  // total wait stays bounded even if a check itself is slow.
  // now and sleep are injected so tests run the clock by hand.
  async function pollForApp({
    checkStatus,
    intervalMs = OPEN_APP_POLL_INTERVAL_MS,
    timeoutMs = OPEN_APP_POLL_TIMEOUT_MS,
    now = () => Date.now(),
    sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
  } = {}) {
    const startedAt = now();
    let polls = 0;
    let status = null;
    for (;;) {
      status = await checkStatus();
      polls += 1;
      if (status && isAppAnsweringState(status.state)) {
        return { found: true, status, polls };
      }
      const elapsed = now() - startedAt;
      if (elapsed >= timeoutMs) break;
      await sleep(Math.min(intervalMs, timeoutMs - elapsed));
    }
    return { found: false, status, polls };
  }

  // How long the background waits for one engine action to answer.
  // Most actions answer at once or start a job and return, so 30 s
  // is generous and a start that outlives it keeps its
  // outcome-unknown meaning. Two actions do the whole job inside
  // the call: assembling a subtitle playlist segment by segment,
  // and the yt-dlp self-update, which the engine itself allows
  // 120 s. Those get 180 s, so the extension never reports the app
  // stopped answering while the app is still working and a retry
  // never starts a second copy of the same work.
  const ENGINE_TIMEOUT_MS = 30000;
  const LONG_ENGINE_TIMEOUT_MS = 180000;
  function engineTimeoutMs(action) {
    if (action === "hls.subtitles.download" || action === "ytdlp.check_update") {
      return LONG_ENGINE_TIMEOUT_MS;
    }
    return ENGINE_TIMEOUT_MS;
  }

  // Actions that start work in the app: the four download starts
  // and subtitle assembly, which runs to completion inside the
  // call. Everything else only reads (inspect, tools status), so
  // losing its answer starts nothing. The background checks this
  // before sending, and the client checks it when an answer is
  // lost, so the list lives in one place.
  function startsWork(action) {
    return action === "download.start" || action === "video.download"
      || action === "dash.download" || action === "ytdlp.download"
      || action === "hls.subtitles.download";
  }

  function cleanOptional(value) {
    return typeof value === "string" && value.trim() ? value : undefined;
  }

  // Whether a browser request can be repeated by the app as a
  // plain GET. A form submission or any other non-GET method
  // carries a body the downloads API never exposes, and an
  // Authorization header carries a credential the app does not
  // have: the session bundle forwards cookies, the user agent
  // and the referer, never an auth header. A download started
  // by such a request must stay with the browser, which already
  // holds the working request, instead of being cancelled and
  // re-fetched without the part that made it work. Only the
  // method and the header names are inputs, never header values.
  function requestNeedsOriginalRequest(method, headerNames) {
    const verb = String(method || "GET").toUpperCase();
    if (verb !== "GET" && verb !== "HEAD") return true;
    return (Array.isArray(headerNames) ? headerNames : [])
      .some((name) => /^(?:proxy-)?authorization$/i.test(String(name || "")));
  }

  // Direct media files a top-level navigation can hand to the
  // app. Playlists and segments are not here: cancelling those
  // would break playback, and the panel and popup already offer
  // them as found media.
  const MEDIA_FILE_URL = /\.(?:mp4|m4v|mov|webm|mkv|avi|mp3|m4a|aac|wav|ogg|opus|flac|pdf|zip)(?:$|[?#])/i;
  function isMediaFileUrl(url) {
    return /^https?:\/\//i.test(String(url || "")) && MEDIA_FILE_URL.test(String(url || ""));
  }

  // How old the last health answer may be before a navigation
  // takeover stops trusting it. The background refreshes health
  // on its 30 s alarm, so a minute leaves room for one slow or
  // missed refresh without acting on an answer from long ago.
  const MEDIA_NAVIGATION_HEALTH_MAX_AGE_MS = 60000;

  // Whether a Firefox media navigation may be cancelled and
  // handed to the app. The blocking listener that asks this is
  // synchronous, so every input is state the background already
  // holds, and anything not yet known answers leave: the
  // browser handling the navigation itself is always a working
  // outcome, while cancelling one the app cannot take is not.
  //
  // Only a main-frame navigation counts. A sub-frame loading a
  // media file is an embedded player doing its job, not a
  // download the user asked for, and found media still reaches
  // the panel and popup for it. A top-level navigation to a
  // media file is the download link click, the address bar, or
  // the new tab, which is the takeover the intercept setting
  // promises.
  //
  // The app must be known to be answering, not just paired.
  // Chrome interception acts on a download the browser already
  // started, so a paired browser queues it and a closed app
  // earns retries and then the browser fallback. Here nothing
  // has started yet: cancelling the navigation while the app
  // is closed would trade an immediate browser download or
  // playback for that same retry wait, so a closed or unknown
  // app leaves the navigation alone. A health answer that
  // turns stale between the check and the queue still lands in
  // the queue, where only a closed app earns the fallback.
  //
  // Requests the app cannot repeat stay with the browser: a
  // remembered sign-in challenge or credentials in the address
  // report as leave-sign-in, a submission or a remembered
  // Authorization header as leave-original-request, so the
  // caller can record why. Those two only report when the
  // takeover would otherwise have happened; a navigation the
  // extension was never going to touch needs no explanation.
  // A HEAD navigation repeats fine but asks for no file, so it
  // simply leaves.
  function mediaNavigationDecision({
    type,
    url,
    method,
    interceptEnabled,
    interceptSettingLoaded,
    tokenKnown,
    tokenLoaded,
    healthOk,
    healthAgeMs,
    needsOriginalRequest,
    authChallenged,
    urlHasCredentials
  } = {}) {
    if (type !== "main_frame") return "leave";
    if (!isMediaFileUrl(url)) return "leave";
    if (!interceptSettingLoaded || !interceptEnabled) return "leave";
    if (!tokenLoaded || !tokenKnown) return "leave";
    if (!healthOk || !Number.isFinite(healthAgeMs)
      || healthAgeMs < 0 || healthAgeMs > MEDIA_NAVIGATION_HEALTH_MAX_AGE_MS) return "leave";
    if (authChallenged || urlHasCredentials) return "leave-sign-in";
    const verb = String(method || "GET").toUpperCase();
    if (needsOriginalRequest || (verb !== "GET" && verb !== "HEAD")) {
      return "leave-original-request";
    }
    if (verb !== "GET") return "leave";
    return "take-over";
  }

  // Maps one engine action onto the link API, or returns null
  // when the link server has no endpoint for it. The payload is
  // the object the background builds for the action, session
  // bundle included; the returned body matches the request
  // shapes in link.rs.
  //
  // HLS selection: the payload carries the variant's media
  // playlist as url and the master playlist as masterUrl. The
  // desktop start command takes the master as url and the media
  // playlist URL as representationId (HLS variants have no
  // representation id of their own), so the mapping swaps them
  // into the fields the link host forwards. DASH is the same
  // shape: the manifest is masterUrl, the representation ids ride
  // as sent. A live HLS row carries live: true plus the master
  // playlist URL, so the app records the live window instead of
  // starting a VOD download of a live playlist.
  function mapActionToLink(action, payload = {}) {
    const session = payload.session || undefined;
    const referer = cleanOptional(payload.referer);
    switch (action) {
      case "video.inspect":
        return { method: "POST", path: "/v1/inspect", body: { kind: "video", url: payload.url || "", referer, session } };
      case "ytdlp.inspect":
        return { method: "POST", path: "/v1/inspect", body: { kind: "ytdlp", url: payload.url || "", referer, generic: !!payload.generic, session } };
      case "download.start":
        return { method: "POST", path: "/v1/download", body: { kind: "direct", url: payload.url || "", filename: cleanOptional(payload.filename), referer, session } };
      case "video.download": {
        const master = cleanOptional(payload.masterUrl);
        const media = cleanOptional(payload.url);
        return {
          method: "POST",
          path: "/v1/download",
          body: {
            kind: "hls",
            url: payload.url || "",
            masterUrl: master && media && master !== media ? master : undefined,
            live: !!payload.live,
            filename: cleanOptional(payload.filename),
            referer,
            representationId: cleanOptional(payload.representationId),
            audioRepresentationId: cleanOptional(payload.audioRepresentationId),
            session
          }
        };
      }
      case "hls.subtitles.download":
        return {
          method: "POST",
          path: "/v1/subtitles",
          body: {
            url: payload.playlistUrl || payload.url || "",
            playlistUrl: cleanOptional(payload.playlistUrl),
            filename: cleanOptional(payload.filename),
            referer,
            session
          }
        };
      case "ytdlp.tools_status":
        return { method: "GET", path: "/v1/tools/status", body: undefined };
      case "ytdlp.ensure_tool":
        return { method: "POST", path: "/v1/tools/ensure", body: { tool: payload.tool || "" } };
      case "ytdlp.check_update":
        return { method: "POST", path: "/v1/tools/check-update", body: {} };
      case "dash.download": {
        const master = cleanOptional(payload.masterUrl);
        return {
          method: "POST",
          path: "/v1/download",
          body: {
            kind: "dash",
            url: master || payload.url || "",
            filename: cleanOptional(payload.filename),
            referer,
            representationId: cleanOptional(payload.representationId),
            audioRepresentationId: cleanOptional(payload.audioRepresentationId),
            session
          }
        };
      }
      case "ytdlp.download":
        return {
          method: "POST",
          path: "/v1/download",
          body: {
            kind: "ytdlp",
            url: payload.url || "",
            pageUrl: cleanOptional(payload.url),
            formatSelector: cleanOptional(payload.formatSelector),
            filename: cleanOptional(payload.filename),
            referer,
            representationId: cleanOptional(payload.representationId),
            audioRepresentationId: cleanOptional(payload.audioRepresentationId),
            session
          }
        };
      default:
        // ping and anything unknown have no link endpoint.
        return null;
    }
  }

  // Turns a link HTTP answer into the reply shape the background
  // handles: { ok, data, error, detail, toolsMissing, cause }.
  // A missing yt-dlp tool arrives as an error carrying
  // toolsMissing beside the label; an older app answered ok:true
  // with toolsMissing inside data, and that shape is normalized
  // to the same error reply here.
  function normalizeLinkReply(action, status, body) {
    if (body && body.ok) {
      if (action === "ytdlp.inspect" && body.data && Array.isArray(body.data.toolsMissing) && body.data.toolsMissing.length) {
        return { ok: false, error: "A required tool is not installed yet.", toolsMissing: body.data.toolsMissing };
      }
      if (body.jobId) return { ok: true, data: { accepted: true, jobId: body.jobId } };
      return { ok: true, data: body.data || {} };
    }
    const code = body && typeof body.code === "string" ? body.code : "";
    const message = body && typeof body.error === "string" && body.error
      ? body.error
      : "The ThunderLoad app could not complete this request.";
    const cause = status === 401 || code === "unauthorized" ? "unauthorized" : code || "link-error";
    const reply = { ok: false, error: message, cause, status };
    if (body && typeof body.detail === "string" && body.detail) reply.detail = body.detail;
    if (body && Array.isArray(body.toolsMissing) && body.toolsMissing.length) reply.toolsMissing = body.toolsMissing;
    return reply;
  }

  // Translates one /v1/events frame into the event shape the
  // popup and panel handlers consume ({ event:
  // "download.progress", jobId, progress }). Returns null for
  // frames that are not job
  // events (auth-ok, auth-failed and resync are handled by the
  // client itself). The desktop progress payload carries
  // segments_done / segments_total in snake_case; both spellings
  // are normalized to the camelCase the UI reads.
  function normalizeLinkEvent(frame) {
    if (!frame || typeof frame.type !== "string") return null;
    const jobId = typeof frame.jobId === "string" ? frame.jobId : null;
    switch (frame.type) {
      case "download-progress": {
        const progress = frame.progress || {};
        return {
          event: "download.progress",
          jobId,
          progress: {
            downloaded: typeof progress.downloaded === "number" ? progress.downloaded : null,
            total: typeof progress.total === "number" ? progress.total : null,
            percent: typeof progress.percent === "number" ? progress.percent : null,
            phase: typeof progress.phase === "string" ? progress.phase : "",
            segmentsDone: progress.segmentsDone ?? progress.segments_done ?? null,
            segmentsTotal: progress.segmentsTotal ?? progress.segments_total ?? null
          }
        };
      }
      case "download-complete":
        return { event: "download.complete", jobId, path: frame.path || "" };
      case "download-error":
        return { event: "download.error", jobId, error: frame.error || "Download failed.", detail: frame.detail || null };
      case "download-cancelled":
        return { event: "download.cancelled", jobId };
      case "download-paused":
        return { event: "download.paused", jobId };
      case "download-queued":
        return { event: "download.queued", jobId };
      case "ytdlp-tool-progress":
        return {
          event: "ytdlp.tool_progress",
          tool: typeof frame.tool === "string" ? frame.tool : "ytdlp",
          downloaded: typeof frame.downloaded === "number" ? frame.downloaded : null,
          total: typeof frame.total === "number" ? frame.total : null,
          percent: typeof frame.percent === "number" ? frame.percent : null,
          speedBps: typeof frame.speedBps === "number" ? frame.speedBps : null,
          etaSecs: typeof frame.etaSecs === "number" ? frame.etaSecs : null
        };
      default:
        return null;
    }
  }

  // One job row from GET /v1/jobs (the desktop JobRecord, session
  // stripped) folded with a live event. Pure: returns a new row.
  // State names are the JobState variants as serialized
  // ("Downloading", "Paused", ...).
  function applyEventToJob(job, event) {
    if (!job || !event || job.id !== event.jobId) return job;
    const next = { ...job };
    if (event.event === "download.progress" && event.progress) {
      next.state = "Downloading";
      if (typeof event.progress.downloaded === "number") next.downloaded = event.progress.downloaded;
      if (typeof event.progress.total === "number") next.total = event.progress.total;
      if (typeof event.progress.percent === "number") next.percent = event.progress.percent;
      if (event.progress.phase) next.detail = event.progress.phase;
    } else if (event.event === "download.paused") {
      next.state = "Paused";
    } else if (event.event === "download.queued") {
      next.state = "Queued";
    } else if (event.event === "download.complete") {
      next.state = "Completed";
      next.percent = 100;
      if (typeof next.total === "number") next.downloaded = next.total;
    } else if (event.event === "download.error") {
      next.state = "Failed";
      next.error = event.error || "Download failed.";
    } else if (event.event === "download.cancelled") {
      next.state = "Cancelled";
    }
    return next;
  }

  function isActiveJob(job) {
    return !!job && (job.state === "Downloading" || job.state === "Paused" || job.state === "Queued");
  }

  // The popup job list, bounded. Active jobs always show, failed
  // jobs only while the failure is recent (the JobRecord carries
  // updatedAtMs, stamped again by the background when a failure
  // event lands in this session), and the total is capped with
  // active jobs first, newest first inside each group. Without
  // this, every failed job in the app history rendered in the
  // popup forever and rode every progress broadcast.
  const VISIBLE_JOBS_CAP = 8;
  const FAILED_JOB_RECENT_MS = 24 * 60 * 60 * 1000;
  function jobTimestampMs(job) {
    if (typeof job?.updatedAtMs === "number" && job.updatedAtMs > 0) return job.updatedAtMs;
    if (typeof job?.createdAtMs === "number" && job.createdAtMs > 0) return job.createdAtMs;
    return 0;
  }
  function visibleLinkJobs(jobs, nowMs = Date.now(), cap = VISIBLE_JOBS_CAP) {
    const shown = (Array.isArray(jobs) ? jobs : []).filter((job) => {
      if (!job) return false;
      if (isActiveJob(job)) return true;
      if (job.state !== "Failed") return false;
      const at = jobTimestampMs(job);
      return at > 0 && nowMs - at <= FAILED_JOB_RECENT_MS;
    });
    shown.sort((a, b) => (isActiveJob(b) ? 1 : 0) - (isActiveJob(a) ? 1 : 0)
      || jobTimestampMs(b) - jobTimestampMs(a));
    return shown.slice(0, Math.max(0, cap));
  }

  // Pairing refusals: the user said no, nobody answered, a
  // prompt is already up, or the server is cooling down after
  // the last attempt. The action does not run, the status stays
  // pairing-needed, and the next user tap offers pairing again.
  const PAIRING_REFUSAL_CAUSES = new Set([
    "pairing_denied", "pairing_timeout", "pairing_cooldown", "pairing_pending"
  ]);
  function isPairingRefusal(cause) {
    return PAIRING_REFUSAL_CAUSES.has(cause);
  }

  // Speed from two downloaded-byte samples. Returns null when the
  // samples cannot prove a rate (first sample, clock step, or the
  // counter went backwards on a resume), so the UI shows nothing
  // instead of a guessed number.
  function speedFromSamples(previous, current) {
    if (!previous || !current) return null;
    const elapsedMs = current.at - previous.at;
    const bytes = current.downloaded - previous.downloaded;
    if (!(elapsedMs > 0) || !(bytes >= 0)) return null;
    if (elapsedMs < 250) return null;
    return (bytes * 1000) / elapsedMs;
  }

  function formatBytes(value) {
    if (!Number.isFinite(value) || value < 0) return "";
    if (value < 1024) return Math.round(value) + " B";
    const units = ["KB", "MB", "GB", "TB"];
    let size = value / 1024;
    let unit = 0;
    while (size >= 1024 && unit < units.length - 1) { size /= 1024; unit += 1; }
    return size.toFixed(1) + " " + units[unit];
  }

  function formatSpeed(bytesPerSecond) {
    if (!Number.isFinite(bytesPerSecond) || bytesPerSecond <= 0) return "";
    return formatBytes(bytesPerSecond) + "/s";
  }

  function formatEta(remainingBytes, bytesPerSecond) {
    if (!Number.isFinite(remainingBytes) || remainingBytes < 0) return "";
    if (!Number.isFinite(bytesPerSecond) || bytesPerSecond <= 0) return "";
    const seconds = Math.round(remainingBytes / bytesPerSecond);
    if (seconds < 60) return seconds + "s left";
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return minutes + "m " + (seconds % 60) + "s left";
    const hours = Math.floor(minutes / 60);
    return hours + "h " + (minutes % 60) + "m left";
  }

  // The progress line under a job in the popup: percent, bytes,
  // speed and time left, each part only when the data proves it.
  function jobProgressText(job, speedBps) {
    if (!job) return "";
    if (job.state === "Paused") return "Paused";
    if (job.state === "Queued") return "Waiting";
    if (job.state === "Completed") return "Complete";
    if (job.state === "Failed") return job.error || "Failed";
    if (job.state === "Cancelled") return "Cancelled";
    const parts = [];
    const percent = typeof job.percent === "number"
      ? job.percent
      : (typeof job.total === "number" && job.total > 0 && typeof job.downloaded === "number"
        ? (job.downloaded * 100) / job.total
        : null);
    if (percent !== null && Number.isFinite(percent)) parts.push(Math.max(0, Math.min(100, Math.round(percent))) + "%");
    const downloaded = formatBytes(job.downloaded);
    const total = formatBytes(job.total);
    if (downloaded && total) parts.push(downloaded + " of " + total);
    else if (downloaded) parts.push(downloaded);
    const speed = formatSpeed(speedBps);
    if (speed) parts.push(speed);
    if (typeof job.total === "number" && typeof job.downloaded === "number") {
      const eta = formatEta(job.total - job.downloaded, speedBps);
      if (eta) parts.push(eta);
    }
    return parts.join(" · ") || "Downloading…";
  }

  function pairErrorMessage(code, fallback) {
    if (code === "pairing_denied") return "Pairing was declined in the ThunderLoad app. Tap Connect and choose Allow to connect this browser.";
    if (code === "pairing_timeout") return "Nobody answered in the ThunderLoad app. Tap Connect, then choose Allow in the app.";
    if (code === "pairing_pending") return "A pairing request is already waiting in the ThunderLoad app. Choose Allow there.";
    if (code === "pairing_cooldown") return "Pairing was just attempted. Wait a few seconds, then tap Connect again.";
    return fallback || "Could not connect to the ThunderLoad app. Open the app and try again.";
  }

  // Download All identity. Two listed rows are the same media when
  // they share a host, a directory and a file stem once the parts
  // that only name a delivery format are removed: a manifest name
  // (master, manifest, playlist, index, stream, main, video, dash,
  // hls), a trailing quality or format token (movie_720p,
  // movie-hls), a path segment that is only a format name
  // (/hls/<id>/ against /dash/<id>/), and signature or tracking
  // query params. Everything else stays in the key, so a different
  // episode or part (a different directory, stem or kept query
  // value such as ?id=2) and an audio file next to a video file
  // never merge. A different host never merges either: a mirror
  // copy is left alone rather than guessed at.
  //
  // A bare number is an identity, not a quality: /course/360.mp4
  // and /course/480.mp4 are two lessons until proven otherwise,
  // and the same goes for a bare quality stem on a direct file
  // (720p.mp4 against 1080p.mp4). A number only reads as quality
  // with stronger evidence around it: a named stem carrying it as
  // a suffix (movie_720 against movie_1080), or a rendition
  // playlist name (720p.m3u8, media_720.m3u8) sitting in the same
  // directory as the master it belongs to. A format directory
  // segment is likewise only dropped when the rest of the path
  // still names the media, so /hls/master.m3u8 and
  // /dash/manifest.mpd on one host stay two rows: with nothing
  // else in the path, they could be any two videos.
  const SIGNATURE_PARAMS = new Set([
    "sig", "signature", "token", "access_token", "auth", "authorization",
    "expires", "expire", "expiry", "exp", "policy", "key-pair-id",
    "keypairid", "awsaccesskeyid", "hdnea", "hdnts", "__hdnea__",
    "__hdnts__", "__token__", "st", "se", "sp", "sr", "sv", "spr",
    "srt", "ss", "skt", "ske", "sks", "skv", "hash", "secure"
  ]);
  const GENERIC_STEMS = new Set([
    "master", "manifest", "playlist", "index", "stream", "main",
    "video", "dash", "hls", "chunklist", "media"
  ]);
  const VIDEO_EXTS = new Set(["m3u8", "mpd", "mp4", "m4v", "mov", "webm", "mkv", "avi", "wmv", "flv", "3gp", "ts", "m2ts"]);
  const AUDIO_EXTS = new Set(["mp3", "m4a", "aac", "opus", "flac", "wav", "ogg", "oga"]);
  function isSignatureParam(name) {
    const lower = name.toLowerCase();
    return SIGNATURE_PARAMS.has(lower) || lower.startsWith("x-amz-")
      || lower.startsWith("x-goog-") || lower.startsWith("utm_");
  }
  function mediaIdentityKey(url) {
    let parsed;
    try { parsed = new URL(url); } catch (_) { return "raw:" + String(url || ""); }
    if (!/^https?:$/i.test(parsed.protocol)) return "raw:" + String(url || "");
    const segments = parsed.pathname.split("/").filter(Boolean);
    const filename = segments.length ? segments[segments.length - 1] : "";
    const dot = filename.lastIndexOf(".");
    const ext = dot > 0 ? filename.slice(dot + 1).toLowerCase() : "";
    const kept = [];
    for (const [name, value] of parsed.searchParams) {
      if (!isSignatureParam(name)) kept.push(name + "=" + value);
    }
    kept.sort();
    const query = kept.length ? "?" + kept.join("&") : "";
    const host = parsed.host.toLowerCase();
    if (!VIDEO_EXTS.has(ext) && !AUDIO_EXTS.has(ext)) {
      return host + parsed.pathname + query;
    }
    const mediaClass = AUDIO_EXTS.has(ext) ? "audio" : "video";
    const parentSegments = segments.slice(0, -1);
    const namedSegments = parentSegments
      .filter((segment) => !/^(?:hls|dash)$/i.test(segment));
    // Dropping the format segment must leave a path that still
    // names the media. /hls/abc against /dash/abc is one video
    // in two formats; a bare /hls against /dash names nothing,
    // so those segments stay and the rows stay apart.
    const directory = (namedSegments.length ? namedSegments : parentSegments).join("/");
    let stem = (dot > 0 ? filename.slice(0, dot) : filename).toLowerCase();
    const isManifest = ext === "m3u8" || ext === "mpd";
    if (GENERIC_STEMS.has(stem)
      || (isManifest && /^(?:\d{3,4}p|\d{3,4}x\d{3,4}|hd|sd|fhd|uhd|high|medium|low)$/.test(stem))) {
      // A generic manifest name, or a rendition playlist named
      // only by its quality: the directory is the identity.
      stem = "";
    } else {
      // A named stem carrying a quality suffix is one media at
      // two qualities. A bare standard height counts here, since
      // the name in front of it is the evidence a bare numeric
      // stem does not have.
      stem = stem.replace(/[-_](?:\d{3,4}p|\d{3,4}x\d{3,4}|144|240|360|480|540|720|1080|1440|2160|hd|sd|fhd|uhd|hls|dash)$/, "");
      if (GENERIC_STEMS.has(stem)) stem = "";
    }
    return host + "/" + directory + "/" + stem + "|" + mediaClass + query;
  }
  function isManifestItem(item) {
    return item?.kind === "HLS playlist" || item?.kind === "DASH manifest";
  }
  // Shapes a planned Download All list into run rows. Every
  // planned item comes back as a row, so the run total always
  // matches the count the user tapped: a runnable item is
  // pending, an item that cannot run as planned (a yt-dlp card
  // with no format to ask for, a row with no usable URL) is
  // skipped with the reason on the row, and a runnable item past
  // the run limit is not started with the reason on the row.
  // Nothing is sliced away or dropped for its shape.
  function prepareDownloadAllItems(items, limit) {
    const rows = [];
    let runnable = 0;
    for (const item of Array.isArray(items) ? items : []) {
      const label = String(item?.label || "Download").slice(0, 180);
      let row = null;
      if (item?.type === "ytdlp") {
        if (typeof item.formatSelector === "string" && item.formatSelector) {
          row = {
            type: "ytdlp", label, formatSelector: item.formatSelector,
            filename: String(item.filename || "video.mp4").slice(0, 180), state: "pending"
          };
        } else {
          row = {
            type: "ytdlp", label, state: "skipped",
            error: "No downloadable format was listed for this video."
          };
        }
      } else if (typeof item?.url === "string" && /^https?:\/\//i.test(item.url)) {
        row = {
          type: "source", label, url: item.url,
          kind: typeof item.kind === "string" ? item.kind : "Direct media", state: "pending"
        };
      } else {
        row = {
          type: "source", label, state: "skipped",
          error: "This row has no downloadable address."
        };
      }
      if (row.state === "pending") {
        runnable += 1;
        if (typeof limit === "number" && runnable > limit) {
          row.state = "not-started";
          row.error = "Over the Download all limit of " + limit + " items, so it was not started.";
        }
      }
      rows.push(row);
    }
    return rows;
  }
  // Drops rows that are the same media as an earlier row. A
  // manifest replaces a direct file for the same media, since the
  // inspect can pick its best quality; the first row otherwise
  // wins, so the primary the popup chose stays first. Rows with
  // no media URL (the yt-dlp card item) are never merged here;
  // the popup already keeps sniffed copies of that video out.
  // Settled rows (skipped or over the limit) pass through as
  // they are: they are already counted, and one must never
  // replace a pending row for the same media.
  function dedupeDownloadAllItems(items) {
    const kept = [];
    const indexByKey = new Map();
    let skippedDuplicates = 0;
    for (const item of Array.isArray(items) ? items : []) {
      if (!item?.url || (item.state && item.state !== "pending")) { kept.push(item); continue; }
      const key = mediaIdentityKey(item.url);
      const existing = indexByKey.get(key);
      if (existing === undefined) {
        indexByKey.set(key, kept.length);
        kept.push(item);
        continue;
      }
      skippedDuplicates += 1;
      if (isManifestItem(item) && !isManifestItem(kept[existing])) {
        kept[existing] = item;
      }
    }
    return { items: kept, skippedDuplicates };
  }
  // Counts for one Download All run, from the item states the
  // background records. Remaining is what has not settled yet,
  // whether it is still queued or was never started.
  function summarizeDownloadAll(run) {
    const items = Array.isArray(run?.items) ? run.items : [];
    const counts = {
      total: items.length, started: 0, browserStarted: 0, failed: 0,
      notStarted: 0, remaining: 0,
      skippedDuplicates: run?.skippedDuplicates || 0,
      skipped: run?.skipped || 0
    };
    for (const item of items) {
      if (item?.state === "started") counts.started += 1;
      else if (item?.state === "browser") counts.browserStarted += 1;
      else if (item?.state === "failed") counts.failed += 1;
      else if (item?.state === "not-started") counts.notStarted += 1;
      else if (item?.state === "skipped") counts.skipped += 1;
      else counts.remaining += 1;
    }
    counts.done = counts.total - counts.remaining;
    return counts;
  }
  function downloadAllSummaryText(run) {
    const counts = summarizeDownloadAll(run);
    const parts = [counts.started + " started"];
    if (counts.browserStarted) parts.push(counts.browserStarted + " started in the browser");
    if (counts.skippedDuplicates) parts.push(counts.skippedDuplicates + " duplicates skipped");
    if (counts.skipped) parts.push(counts.skipped + " skipped");
    if (counts.failed) parts.push(counts.failed + " failed");
    if (counts.notStarted) parts.push(counts.notStarted + " not started");
    if (counts.remaining) parts.push(counts.remaining + " remaining");
    if (run?.persistError) parts.push("progress could not be saved");
    return "Download all: " + parts.join(", ") + ".";
  }

  // Server proof keys and proofs are 32 bytes of hex. Anything
  // else is not a key this client pinned, whatever sent it.
  function isProofHex(value) {
    return typeof value === "string" && /^[0-9a-f]{64}$/i.test(value);
  }
  function hexToBytes(hex) {
    const bytes = new Uint8Array(hex.length / 2);
    for (let index = 0; index < bytes.length; index += 1) {
      bytes[index] = parseInt(hex.slice(index * 2, index * 2 + 2), 16);
    }
    return bytes;
  }
  function bytesToHex(bytes) {
    return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  }
  function proofMatches(expected, actual) {
    if (!isProofHex(expected) || !isProofHex(actual)) return false;
    let diff = 0;
    const a = expected.toLowerCase();
    const b = actual.toLowerCase();
    for (let index = 0; index < a.length; index += 1) {
      diff |= a.charCodeAt(index) ^ b.charCodeAt(index);
    }
    return diff === 0;
  }

  // The client. All platform pieces are injected:
  //   fetchFn(url, options)      fetch-compatible
  //   WebSocketCtor              WebSocket constructor
  //   storage                    { get(key), set(object), remove(key) }, promise based
  //   browserLabel()             distinct label for pairing
  //   extensionVersion()         version string for pairing
  //   onEvent(event)             normalized job events
  //   onAuthLost()               token refused (401 or auth-failed)
  //   onSocketState(connected)   event stream up or down
  function createLinkClient(options) {
    const fetchFn = options.fetchFn;
    const WebSocketCtor = options.WebSocketCtor;
    const storage = options.storage;
    const baseUrl = options.baseUrl || LINK_BASE_URL;
    const wsUrl = options.wsUrl || LINK_WS_URL;
    let token = null;
    let browserId = null;
    let serverProofKey = null;
    let tokenLoaded = false;
    let socket = null;
    let socketConnecting = false;
    let socketAuthed = false;
    let socketWanted = false;
    let reconnectTimer = null;
    let reconnectDelayMs = 1000;
    let pairInFlight = null;

    async function loadToken() {
      if (tokenLoaded) return token;
      tokenLoaded = true;
      try {
        const stored = await storage.get(LINK_TOKEN_KEY);
        const value = stored && typeof stored === "object" ? stored[LINK_TOKEN_KEY] : stored;
        token = value && typeof value.token === "string" && value.token ? value.token : null;
        browserId = value && typeof value.browserId === "string" && value.browserId
          ? value.browserId : null;
        serverProofKey = value && isProofHex(value.serverProofKey)
          ? value.serverProofKey.toLowerCase() : null;
      } catch (_) {
        token = null;
        browserId = null;
        serverProofKey = null;
      }
      return token;
    }

    // Paired means a token and the pinned proof key beside it. A
    // token stored before proof keys existed has no key, so it
    // never sends again: the status reads pairing-needed and the
    // next Connect re-pairs and pins one. There is no silent
    // migration, because nothing the old token could be shown to
    // would prove the answering program is the app.
    function isPaired() {
      return !!(token && browserId && serverProofKey);
    }

    async function saveToken(nextToken, nextBrowserId, nextProofKey) {
      token = nextToken;
      browserId = nextBrowserId || null;
      serverProofKey = isProofHex(nextProofKey) ? nextProofKey.toLowerCase() : null;
      tokenLoaded = true;
      try {
        await storage.set({ [LINK_TOKEN_KEY]: { token: nextToken, browserId, serverProofKey, pairedAt: Date.now() } });
      } catch (_) { /* The pairing still works for this worker's life. */ }
    }

    async function clearToken() {
      const had = !!token;
      token = null;
      browserId = null;
      serverProofKey = null;
      tokenLoaded = true;
      try { await storage.remove(LINK_TOKEN_KEY); } catch (_) { /* Best effort. */ }
      closeSocket();
      if (had && typeof options.onAuthLost === "function") options.onAuthLost();
      return had;
    }

    async function hasToken() {
      await loadToken();
      return isPaired();
    }

    // One HTTP call with a hard timeout. Network failure (nothing
    // listening, app closed mid-call) resolves as
    // { networkError: true } instead of throwing, so callers make
    // the fallback choice in one place.
    async function http(method, path, body, timeoutMs, withAuth) {
      const controller = typeof AbortController === "function" ? new AbortController() : null;
      let timedOut = false;
      const timer = controller ? setTimeout(() => { timedOut = true; controller.abort(); }, timeoutMs) : null;
      try {
        const headers = {};
        if (body !== undefined) headers["Content-Type"] = "application/json";
        if (withAuth && token) headers.Authorization = "Bearer " + token;
        const response = await fetchFn(baseUrl + path, {
          method,
          headers,
          body: body === undefined ? undefined : JSON.stringify(body),
          signal: controller ? controller.signal : undefined
        });
        let parsed = null;
        try { parsed = await response.json(); } catch (_) { parsed = null; }
        return { status: response.status, body: parsed };
      } catch (error) {
        return { networkError: true, timedOut, error };
      } finally {
        if (timer) clearTimeout(timer);
      }
    }

    // Prove the program on the port is the app this browser
    // paired with, before any token or session bundle is sent.
    // The challenge carries a fresh nonce and the pairing id,
    // never the token; the app answers HMAC-SHA256 of the nonce
    // under the proof key pinned at pairing. A squatter does not
    // hold the app identity the key was derived from and cannot
    // answer. The answer is three-way, because the recovery
    // differs: "verified" lets the caller send, "proof-failed"
    // means something answered but did not prove the pinned
    // identity (the app identity changed, or another program
    // holds the port) and only a deliberate Connect again
    // re-pairing replaces the pin, and "unreachable" means
    // nothing answered at all, which is the closed-app state.
    // Every failure is fail closed: nothing authenticated is
    // sent either way, and the pairing is never auto-cleared.
    async function verifyServer() {
      await loadToken();
      if (!isPaired()) return "unreachable";
      const cryptoApi = options.crypto || globalThis.crypto;
      if (!cryptoApi || !cryptoApi.subtle || typeof cryptoApi.getRandomValues !== "function") {
        // No way to check is a local limit, not evidence the
        // app identity changed, and re-pairing cannot fix it.
        return "unreachable";
      }
      let nonce;
      try {
        nonce = bytesToHex(cryptoApi.getRandomValues(new Uint8Array(32)));
      } catch (_) {
        return "unreachable";
      }
      const result = await http("POST", "/v1/challenge",
        { browserId, nonce }, PROOF_TIMEOUT_MS, false);
      if (result.networkError) {
        // A refused connection on loopback is a closed app. A
        // timeout means something accepted the connection and
        // then did not answer the challenge: unproven, not
        // closed.
        return result.timedOut ? "proof-failed" : "unreachable";
      }
      if (result.status !== 200 || !result.body || result.body.ok !== true) {
        return "proof-failed";
      }
      try {
        const key = await cryptoApi.subtle.importKey(
          "raw", hexToBytes(serverProofKey),
          { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
        const message = new TextEncoder().encode(
          "thunderload-link-challenge-v1:" + nonce);
        const expected = bytesToHex(
          new Uint8Array(await cryptoApi.subtle.sign("HMAC", key, message)));
        return proofMatches(expected, result.body.proof) ? "verified" : "proof-failed";
      } catch (_) {
        return "unreachable";
      }
    }

    // The reply for a call the identity check stopped. Nothing
    // was sent, so this is never outcome-unknown: proof-failed
    // asks for Connect again, unreachable is the closed app.
    function unprovenReply(verdict) {
      const cause = verdict === "proof-failed" ? "proof-failed" : "app-not-running";
      return { ok: false, cause, error: LINK_STATUS_TEXT[cause] };
    }

    // GET /v1/health, no auth. ok means the app answered and
    // identified itself; anything else on the port (another
    // program, a stale proxy answer) is not the app.
    async function health() {
      const result = await http("GET", "/v1/health", undefined, HEALTH_TIMEOUT_MS, false);
      if (result.networkError || result.status !== 200 || !result.body || result.body.app !== "ThunderLoad") {
        return { ok: false };
      }
      // A protocol this build does not speak is not the link:
      // speaking a dialect neither side agreed on would fail
      // worse than reporting the app as not answering. A missing
      // protocol field is tolerated; the server has always
      // sent it.
      if (typeof result.body.protocol === "number" && result.body.protocol !== 1) {
        return { ok: false };
      }
      // A paired browser also needs the identity proof: a
      // squatter can copy the health answer, so health alone
      // would report connected to the wrong program. Something
      // answered health but failed the proof, so this is the
      // proof-failed state, not app-not-running: the pairing
      // and its pin stay stored, and the UI offers Connect
      // again, which re-pairs only after an Allow tap in the
      // app. A legacy token without a pinned key skips the
      // proof so the status can ask for pairing instead.
      await loadToken();
      if (isPaired()) {
        const verdict = await verifyServer();
        if (verdict !== "verified") {
          return {
            ok: false,
            proofFailed: verdict === "proof-failed",
            version: typeof result.body.version === "string" ? result.body.version : ""
          };
        }
      }
      return {
        ok: true,
        version: typeof result.body.version === "string" ? result.body.version : "",
        protocol: typeof result.body.protocol === "number" ? result.body.protocol : null,
        pairedBrowsers: typeof result.body.pairedBrowsers === "number" ? result.body.pairedBrowsers : null,
        pairingRequired: result.body.pairingRequired === true
      };
    }

    // POST /v1/pair. Concurrent callers share one in-flight
    // request: the app allows one pending prompt, and a second
    // POST would only earn a pairing_pending refusal. Resolves
    // { ok: true } once the token is stored, or { ok: false,
    // error, cause } with a plain message. An existing pairing
    // is replaced only by a successful answer carrying a new
    // token and proof key: a deny, a timeout, or an answer
    // without a proof key leaves the old token and pin stored,
    // so a failed Connect again loses nothing. The Allow tap
    // in the app is still what approves the new pairing; this
    // call never clears the pin on its own.
    function pair() {
      if (pairInFlight) return pairInFlight;
      pairInFlight = (async () => {
        const label = typeof options.browserLabel === "function" ? await options.browserLabel() : "Browser";
        const version = typeof options.extensionVersion === "function" ? options.extensionVersion() : "";
        const result = await http("POST", "/v1/pair", { browser: label, extensionVersion: version || "" }, PAIR_TIMEOUT_MS, false);
        if (result.networkError) {
          return { ok: false, cause: "app-not-running", error: LINK_STATUS_TEXT["app-not-running"] };
        }
        if (result.status === 200 && result.body && result.body.ok && typeof result.body.token === "string" && result.body.token) {
          // No proof key, no pairing: an app too old to prove
          // itself later, or a squatter that does not know the
          // protocol, must not leave a token this client would
          // send session cookies with.
          if (!isProofHex(result.body.serverProofKey)
            || typeof result.body.browserId !== "string" || !result.body.browserId) {
            return {
              ok: false,
              cause: "pairing-failed",
              error: "The ThunderLoad app did not prove its identity. Update the app, then tap Connect again."
            };
          }
          await saveToken(result.body.token, result.body.browserId, result.body.serverProofKey);
          return { ok: true };
        }
        const code = result.body && typeof result.body.code === "string" ? result.body.code : "";
        return { ok: false, cause: code || "pairing-failed", error: pairErrorMessage(code, result.body && result.body.error) };
      })().finally(() => { pairInFlight = null; });
      return pairInFlight;
    }

    function isPairing() {
      return !!pairInFlight;
    }

    // One authenticated action, already mapped. A 401 clears the
    // stored token: it was revoked or replaced by a re-pairing,
    // and keeping it would fail every later call the same way.
    async function requestMapped(action, mapped, timeoutMs) {
      await loadToken();
      if (!isPaired()) {
        return { ok: false, cause: "pairing-needed", error: LINK_STATUS_TEXT["pairing-needed"] };
      }
      // Identity first: the mapped body can carry the session
      // cookie bundle, and the header carries the token. Neither
      // leaves until the app proves it holds the pinned key. A
      // failed proof sent nothing, so even a work-starting
      // action is a plain proof-failed (or app-not-running when
      // nothing answered), never outcome-unknown, and the
      // pairing stays stored until a Connect again re-pairing
      // succeeds.
      const verdict = await verifyServer();
      if (verdict !== "verified") return unprovenReply(verdict);
      const result = await http(mapped.method, mapped.path, mapped.body, timeoutMs, true);
      if (result.networkError) {
        // A work-starting call that loses its answer, by timeout
        // or by a dropped connection, may already have been
        // accepted by the app. Fetch cannot tell a refused
        // connection from one the app dropped after accepting,
        // and a health check afterwards proves nothing either
        // way: a silent app may have accepted the start before
        // dying, and an answering app may have dropped this one
        // connection after accepting. So the outcome is unknown,
        // not "app closed", and callers must not retry it or
        // fall back to a browser download, or the file downloads
        // twice. A closed app never reaches this code: the
        // background's health check reports app-not-running
        // before anything is sent, and that is what earns the
        // browser fallback. Read-only actions start nothing, so
        // they keep the app-not-running cause.
        if (startsWork(action)) {
          const error = action === "hls.subtitles.download"
            ? "The ThunderLoad app did not confirm these subtitles. It may have already saved them, so check your downloads before trying again."
            : "The ThunderLoad app did not confirm this download. It may have already started it, so check the app before trying again.";
          return { ok: false, cause: "outcome-unknown", error };
        }
        return { ok: false, cause: "app-not-running", error: "The ThunderLoad app stopped answering. Open the app, then try again." };
      }
      const reply = normalizeLinkReply(action, result.status, result.body);
      if (reply.cause === "unauthorized") await clearToken();
      return reply;
    }

    async function listJobs() {
      await loadToken();
      if (!isPaired()) {
        return { ok: false, cause: "pairing-needed", error: LINK_STATUS_TEXT["pairing-needed"] };
      }
      const verdict = await verifyServer();
      if (verdict !== "verified") return unprovenReply(verdict);
      const result = await http("GET", "/v1/jobs", undefined, 10000, true);
      if (result.networkError) return { ok: false, cause: "app-not-running", error: LINK_STATUS_TEXT["app-not-running"] };
      if (result.status === 401) {
        await clearToken();
        return { ok: false, cause: "unauthorized", error: "This browser is not paired with ThunderLoad yet" };
      }
      if (result.status !== 200 || !result.body || result.body.ok !== true) {
        return { ok: false, cause: "link-error", error: (result.body && result.body.error) || "Could not read downloads from the ThunderLoad app." };
      }
      return { ok: true, jobs: Array.isArray(result.body.jobs) ? result.body.jobs : [] };
    }

    async function controlJob(jobId, controlAction) {
      await loadToken();
      if (!isPaired()) {
        return { ok: false, cause: "pairing-needed", error: LINK_STATUS_TEXT["pairing-needed"] };
      }
      const verdict = await verifyServer();
      if (verdict !== "verified") return unprovenReply(verdict);
      const path = "/v1/jobs/" + encodeURIComponent(jobId) + "/" + controlAction;
      const result = await http("POST", path, {}, 15000, true);
      if (result.networkError) return { ok: false, cause: "app-not-running", error: LINK_STATUS_TEXT["app-not-running"] };
      if (result.status === 401) {
        await clearToken();
        return { ok: false, cause: "unauthorized", error: "This browser is not paired with ThunderLoad yet" };
      }
      if (result.status !== 200 || !result.body || result.body.ok !== true) {
        return { ok: false, cause: "control-failed", error: (result.body && result.body.error) || "The ThunderLoad app could not do that." };
      }
      return { ok: true };
    }

    function closeSocket() {
      socketAuthed = false;
      if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
      if (socket) {
        const current = socket;
        socket = null;
        try { current.close(); } catch (_) { /* Already closed. */ }
      }
    }

    function scheduleReconnect() {
      if (!socketWanted || reconnectTimer) return;
      reconnectTimer = setTimeout(() => {
        reconnectTimer = null;
        void connectEvents();
      }, reconnectDelayMs);
      reconnectDelayMs = Math.min(reconnectDelayMs * 2, 30000);
    }

    // Opens the event stream if a token exists. Safe to call on
    // every popup open and download start: an open or opening
    // socket is reused, and a dead one is replaced. In MV3 the
    // worker (and this socket) dies when idle; the next call
    // reconnects, and the caller re-reads GET /v1/jobs to fill
    // the gap, so no event has to be replayed.
    async function connectEvents() {
      socketWanted = true;
      if (socket && (socket.readyState === 0 || socket.readyState === 1)) return socketAuthed;
      if (socketConnecting) return false;
      socketConnecting = true;
      try {
        await loadToken();
        if (!isPaired() || typeof WebSocketCtor !== "function") return false;
        // The first frame carries the token, so the server is
        // proven before the socket opens, same as any other
        // authenticated call. Unproven retries on the reconnect
        // backoff: the real app may simply be closed right now,
        // or its identity changed and a Connect again re-pairing
        // is still the user's call to make.
        if ((await verifyServer()) !== "verified") {
          scheduleReconnect();
          return false;
        }
        if (!socketWanted) return false;
        if (socket && (socket.readyState === 0 || socket.readyState === 1)) return socketAuthed;
        let ws;
        try {
          ws = new WebSocketCtor(wsUrl);
        } catch (_) {
          scheduleReconnect();
          return false;
        }
        socket = ws;
        socketAuthed = false;
        ws.onopen = () => {
          // First frame carries the token; the server refuses a
          // token in the URL query string.
          try { ws.send(JSON.stringify({ type: "auth", token })); } catch (_) { /* Close handler retries. */ }
        };
        ws.onmessage = (message) => {
          let frame = null;
          try { frame = JSON.parse(typeof message.data === "string" ? message.data : ""); } catch (_) { return; }
          if (!frame || typeof frame.type !== "string") return;
          if (frame.type === "auth-ok") {
            socketAuthed = true;
            reconnectDelayMs = 1000;
            if (typeof options.onSocketState === "function") options.onSocketState(true);
            return;
          }
          if (frame.type === "auth-failed") {
            socketWanted = false;
            void clearToken();
            return;
          }
          if (frame.type === "resync") {
            if (typeof options.onResync === "function") options.onResync();
            return;
          }
          const event = normalizeLinkEvent(frame);
          if (event && typeof options.onEvent === "function") options.onEvent(event);
        };
        ws.onclose = () => {
          if (socket === ws) socket = null;
          const wasAuthed = socketAuthed;
          socketAuthed = false;
          if (wasAuthed && typeof options.onSocketState === "function") options.onSocketState(false);
          scheduleReconnect();
        };
        ws.onerror = () => {
          try { ws.close(); } catch (_) { /* Close handler retries. */ }
        };

        return false;
      } finally {
        socketConnecting = false;
      }
    }

    function disconnectEvents() {
      socketWanted = false;
      closeSocket();
    }

    function socketConnected() {
      return socketAuthed;
    }

    return {
      loadToken,
      hasToken,
      clearToken,
      health,
      pair,
      isPairing,
      requestMapped,
      listJobs,
      controlJob,
      connectEvents,
      disconnectEvents,
      socketConnected
    };
  }

  const ThunderLink = {
    LINK_BASE_URL,
    LINK_WS_URL,
    LINK_TOKEN_KEY,
    LINK_STATUS_TEXT,
    detectBrowserLabel,
    choosePath,
    linkStatusFrom,
    OPEN_APP_URL,
    OPEN_APP_POLL_INTERVAL_MS,
    OPEN_APP_POLL_TIMEOUT_MS,
    OPEN_APP_FAILED_TEXT,
    OPEN_APP_OPENING_TEXT,
    shouldShowOpenAppButton,
    isAppAnsweringState,
    pollForApp,
    ENGINE_TIMEOUT_MS,
    LONG_ENGINE_TIMEOUT_MS,
    engineTimeoutMs,
    startsWork,
    requestNeedsOriginalRequest,
    isMediaFileUrl,
    MEDIA_NAVIGATION_HEALTH_MAX_AGE_MS,
    mediaNavigationDecision,
    mapActionToLink,
    normalizeLinkReply,
    normalizeLinkEvent,
    applyEventToJob,
    isActiveJob,
    visibleLinkJobs,
    isPairingRefusal,
    speedFromSamples,
    formatBytes,
    formatSpeed,
    formatEta,
    jobProgressText,
    pairErrorMessage,
    mediaIdentityKey,
    prepareDownloadAllItems,
    dedupeDownloadAllItems,
    summarizeDownloadAll,
    downloadAllSummaryText,
    createLinkClient
  };

  globalThis.ThunderLink = ThunderLink;
  if (typeof module !== "undefined" && module.exports) module.exports = ThunderLink;
})();
