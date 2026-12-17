(() => {
  if (globalThis.__thunderLoadScannerInstalled) return;
  globalThis.__thunderLoadScannerInstalled = true;

  // Same alias as popup.js/background.js: `browser` in Firefox,
  // `chrome` in Chrome. (Slice 7c, Gemini claim 9 — consistency only.)
  const api = globalThis.browser ?? chrome;

  const found = new Map();
  // Same media set as the engine grabber (engine/src/grabber.rs) so
  // both surfaces agree on what counts. Playlists first, then files.
  const MEDIA_EXT = /\.(?:m3u8|mpd|mp4|m4v|mov|webm|mkv|avi|mp3|m4a|aac|wav|ogg|opus|flac|pdf|zip)(?:$|[?#])/i;
  // A stray document/archive link (.pdf/.zip) is "Direct media" by
  // extension, but it is not the video — it must never count as a
  // real candidate (see the hasRealCandidate gate below).
  const DOCUMENT_EXT = /\.(?:pdf|zip)(?:$|[?#])/i;
  const SEGMENT_EXT = /\.(?:ts|m4s|cmfv|cmfa)(?:$|[?#])/i;
  // Mirror of background.js: YouTube's DASH manifest URL (no .mpd
  // suffix) and the service-endpoint exclusion. Kept in sync with
  // YOUTUBE_DASH_MANIFEST / isYouTubeServiceUrl() in background.js.
  const YOUTUBE_DASH_MANIFEST = /(?:^|[\/.])youtube\.com\/api\/manifest\/dash(?:[\/?#]|$)/i;
  const YOUTUBE_SERVICE_PATH = /^\/(?:s|api|youtubei)\//i;
  function isYouTubeServiceUrl(url) {
    try {
      const parsed = new URL(url);
      const host = parsed.hostname.toLowerCase();
      return (host === "youtube.com" || host.endsWith(".youtube.com") || host === "youtubei.googleapis.com")
        && YOUTUBE_SERVICE_PATH.test(parsed.pathname);
    } catch (_) { return false; }
  }
  // Slice 3: pages yt-dlp knows how to extract — same host list as
  // background.js YTDLP_HOSTS. On these pages the pill prefers the
  // yt-dlp panel over a bare sniffed manifest.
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
  function ytdlpDisplayName(tool) {
    const normalized = Array.isArray(tool) ? (tool[0] || "ytdlp") : tool;
    return normalized === "deno" ? "Deno" : "yt-dlp";
  }
  // X7: every awaited runtime.sendMessage races against a timeout
  // (same shape as popup.js pingNative's 5 s race). A background
  // that never answers, a stuck worker or a dead listener, used to
  // hang the UI on "Getting formats…", "Checking qualities…" or a
  // disabled Download button forever. Each call passes the
  // background's own timeout for that call plus margin, so the
  // background's own answer (including its timeout error) normally
  // wins; this race only fires when no answer comes at all. The
  // error text carries "timed out", so the cause mapping below
  // turns it into the timeout message. Fire-and-forget sends
  // (VIDEO_SOURCES_FOUND, GET_INTERCEPT_STATUS, manual page) are
  // not awaited anywhere, so they need no race.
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
  // The grabber caps at 100 items per page (same cap as the engine);
  // `truncated` tells the popup the page held more.
  const MAX_FOUND = 100;
  let truncated = false;
  // Distinct media URLs seen by the scan currently running, if any.
  // scan() recomputes `truncated` from this set at its end, so the
  // flag is exact for the current DOM even when `found` is already
  // full from an earlier scan (duplicates would otherwise never hit
  // the cap check in add() again — R1 follow-up).
  let currentScanUrls = null;
  // The cap flag must actually reach the background: add() returns
  // early once the cap is hit, so no later item message can carry it.
  // Notify once per scan with an item-less message instead.
  let truncatedNotified = false;
  function notifyTruncated() {
    if (truncatedNotified) return;
    truncatedNotified = true;
    api.runtime.sendMessage({ type: "VIDEO_SOURCES_FOUND", sources: [], truncated: true }).catch(() => {});
  }
  let scanScheduled = false;
  let activeVideo = null;
  let hideTimer = null;
  // Slice 1b: the pill auto-hides a few seconds after appearing.
  // PILL_AUTO_HIDE_MS is the default (Hamza's number if he corrects).
  const PILL_AUTO_HIDE_MS = 3000;
  let autoHideTimer = null;
  // Slice 1b: no manual permission steps. nativeMessaging is a
  // required permission, so there is no toggle to enable and no
  // grant step to offer on either browser; a missing permission
  // is fixed by reloading the extension, which the permission
  // message already says.
  let buttonHost = null;
  let button = null;
  let status = null;
  let overlayRoot = null;
  let overlayUnavailable = false;

  function classify(url) {
    if (!url || !/^https?:\/\//i.test(url)) return null;
    if (/\.m3u8(?:$|[?#])/i.test(url)) return "HLS playlist";
    if (/\.mpd(?:$|[?#])/i.test(url)) return "DASH manifest";
    // YouTube's DASH manifest has no .mpd suffix; match the manifest
    // URL itself, as background.js does. This check must run before
    // the service-URL exclusion below, so /api/manifest/dash is
    // never mistaken for a service endpoint.
    if (YOUTUBE_DASH_MANIFEST.test(url)) return "DASH manifest";
    if (SEGMENT_EXT.test(url)) return null;
    // Mirror of isYouTubeServiceUrl() in background.js (the two files
    // run in different contexts, so the predicate is duplicated here):
    // YouTube service endpoints serve JSON/search data with an
    // audio/video Content-Type, not media — they must never appear
    // as "Direct media".
    if (isYouTubeServiceUrl(url)) return null;
    if (MEDIA_EXT.test(url)) return "Direct media";
    return null;
  }

  function candidateSources(video) {
    const ownUrls = [
      video.currentSrc,
      video.src,
      ...Array.from(video.querySelectorAll("source")).map((node) => node.src)
    ];
    const ownSources = Array.from(new Map(ownUrls.map((url) => {
      const kind = classify(url);
      return kind ? [url, { url, kind }] : null;
    }).filter(Boolean)).values());
    if (ownSources.length) return ownSources;

    // Media Source Extensions often expose a blob: URL on the video element.
    // In that case offer discovered page media as explicit choices instead of
    // guessing which manifest belongs to the player.
    return Array.from(found.values())
      .filter((item) => item.kind === "HLS playlist" || item.kind === "DASH manifest" || item.kind === "Direct media")
      .sort((a, b) => b.discoveredAt - a.discoveredAt)
      .slice(0, 8);
  }

  function sourceFor(video) {
    const candidates = candidateSources(video);
    return candidates.length === 1 ? candidates[0] : null;
  }

  function add(url, label) {
    const kind = classify(url);
    if (!kind) return;
    // Count every classifiable URL this scan sees, duplicates included,
    // so scan() can tell a still-overflowing page from a shrunk one.
    if (currentScanUrls) currentScanUrls.add(url);
    if (found.has(url)) return;
    if (found.size >= MAX_FOUND) { truncated = true; notifyTruncated(); return; }
    const item = { url, kind, label: label || kind, discoveredAt: Date.now() };
    found.set(url, item);
    api.runtime.sendMessage({ type: "VIDEO_SOURCES_FOUND", sources: [item], truncated }).catch(() => {});
  }

  function ensureOverlay() {
    if (buttonHost || overlayUnavailable) return;
    buttonHost = document.createElement("div");
    buttonHost.style.cssText = "all:initial;position:fixed;inset:0;z-index:2147483646;pointer-events:none;";
    try {
      overlayRoot = buttonHost.attachShadow({ mode: "closed" });
    } catch (_) {
      // Auto-injection also runs on non-HTML documents (feeds, SVG, XML),
      // where a shadow root cannot be created. Skip the overlay quietly;
      // discovered sources still reach the popup and the background.
      overlayUnavailable = true;
      buttonHost = null;
      overlayRoot = null;
      return;
    }
    const style = document.createElement("style");
    style.textContent = [
      '.wrap{position:fixed;display:none;pointer-events:none;z-index:2147483647}',
      'button.tl-btn{pointer-events:auto;display:inline-flex;align-items:center;justify-content:center;gap:6px;height:32px;padding:0 12px;border:1px solid #1e293b;border-radius:999px;background:#0b1220;color:#e8f1fc;font:600 12px/1 system-ui,-apple-system,"Segoe UI",sans-serif;letter-spacing:.1px;box-shadow:0 4px 14px rgba(0,0,0,.35);cursor:pointer;transition:background .14s ease,border-color .14s ease}',
      'button.tl-btn:hover,button.tl-btn:focus-visible{background:#111c2e;border-color:#30d158;outline:none}',
      'button.tl-btn svg{width:14px;height:14px;flex:none}',
      'button.tl-btn:disabled{opacity:.55;cursor:wait}',
      '.message{display:none;position:absolute;top:38px;right:0;max-width:210px;padding:6px 8px;border:1px solid rgba(205,220,238,.2);border-radius:5px;background:rgba(17,25,35,.94);color:#e4edf8;font:10px/1.35 system-ui,-apple-system,"Segoe UI",sans-serif;white-space:normal;box-shadow:0 2px 10px rgba(0,0,0,.2)}',
      '.message.show{display:block}',
      '.panel{display:none;position:absolute;top:38px;right:0;width:300px;max-width:calc(100vw - 16px);max-height:min(420px,calc(100vh - 24px));overflow:hidden;padding:12px;border:1px solid #1e293b;border-radius:10px;background:#0b1220;box-shadow:0 8px 24px rgba(0,0,0,.45);pointer-events:auto}',
      '.panel.show{display:flex;flex-direction:column}',
      '.p-head,.p-progress,.p-connect{flex:none}',
      '.p-scroll{overflow-y:auto;min-height:0}',
      '.p-q{pointer-events:none;flex:none;padding:2px 6px;border:1px solid #1e293b;border-radius:4px;background:#0b1220;color:#aebdce;font:600 10px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-size{pointer-events:none;flex:none;color:#8b9eb2;font:500 11px/1.3 system-ui,-apple-system,"Segoe UI",sans-serif;white-space:nowrap}',
      '.p-connect{pointer-events:auto;display:block;width:100%;min-height:30px;margin-top:10px;padding:0 12px;border:1px solid #30d158;border-radius:8px;background:transparent;color:#7ee2a0;font:600 12px/1.2 system-ui,-apple-system,"Segoe UI",sans-serif;cursor:pointer}',
      '.p-connect:hover{background:rgba(48,209,88,.15)}',
      '.p-connect:disabled{opacity:.5;cursor:wait}',
      '.p-note{display:none;margin-top:8px;color:#aebdce;font:10px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-note.show{display:block}',
      '.p-head{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px}',
      '.p-title{display:flex;align-items:center;gap:6px;min-width:0;color:#e8f1fc;font:600 12px/1.2 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-title svg{width:13px;height:13px;flex:none}',
      '.p-title-text{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}',
      '.p-close{pointer-events:auto;flex:none;width:22px;height:22px;padding:0;border:0;border-radius:5px;background:transparent;color:#8b9eb2;font:16px/1 system-ui,-apple-system,"Segoe UI",sans-serif;cursor:pointer}',
      '.p-close:hover{background:#1e293b;color:#e8f1fc}',
      '.p-qualities{display:grid;gap:6px}',
      '.p-subtitles{display:grid;gap:6px;margin-top:10px}',
      '.p-sub-head{color:#aebdce;font:600 11px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-row{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:8px 10px;border:1px solid #1e293b;border-radius:6px;background:#111c2e}',
      '.p-row.best{border-color:#30d158}',
      '.p-best{flex:none;padding:1px 5px;border:1px solid #30d158;border-radius:4px;color:#7ee2a0;font:600 9px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-label{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:#e4edf8;font:500 11px/1.3 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-dl{pointer-events:auto;flex:none;min-height:24px;padding:0 9px;border:1px solid #30d158;border-radius:5px;background:transparent;color:#7ee2a0;font:600 10px/1 system-ui,-apple-system,"Segoe UI",sans-serif;cursor:pointer}',
      '.p-dl:hover{background:rgba(48,209,88,.15)}',
      '.p-dl:disabled{opacity:.5;cursor:wait}',
      '.p-progress{margin-bottom:10px;padding:10px;border:1px solid #1e293b;border-radius:6px;background:#111c2e}',
      '.p-progress-title{color:#e4edf8;font:600 11px/1.3 system-ui,-apple-system,"Segoe UI",sans-serif;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}',
      '.p-progress-bar{height:6px;margin-top:8px;border-radius:3px;background:#1e293b;overflow:hidden}',
      '.p-progress-fill{height:100%;background:#30d158}',
      '.p-progress-text{margin-top:6px;color:#aebdce;font:10px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-progress-actions{display:flex;gap:6px;margin-top:8px}',
      '.p-link-status{flex:none;margin-bottom:10px;color:#aebdce;font:10px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-open-app{pointer-events:auto;display:block;width:100%;min-height:30px;margin-top:8px;padding:0 12px;border:1px solid #30d158;border-radius:8px;background:transparent;color:#7ee2a0;font:600 12px/1.2 system-ui,-apple-system,"Segoe UI",sans-serif;cursor:pointer}',
      '.p-open-app:disabled{opacity:.5;cursor:wait}',
      '.p-empty{padding:8px;color:#8b9eb2;font:10px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif}',
      '.p-other{margin-top:10px;border-top:1px solid #1e293b;padding-top:8px}',
      '.p-other summary{list-style:none;color:#aebdce;font:600 11px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif;cursor:pointer}',
      '.p-other summary::-webkit-details-marker{display:none}',
      '.p-other summary::before{content:"▸ ";color:#7ee2a0}',
      '.p-other[open] summary::before{content:"▾ "}',
      '.p-other-list{display:grid;gap:6px;margin-top:8px}',
      '.p-link{pointer-events:auto;display:block;width:100%;margin-top:8px;padding:0;border:0;background:transparent;color:#7ee2a0;font:500 11px/1.4 system-ui,-apple-system,"Segoe UI",sans-serif;cursor:pointer;text-align:left;text-decoration:underline}',
      '@media(prefers-reduced-motion:reduce){button.tl-btn{transition:none}}'
    ].join("\n");
    const wrap = document.createElement("div");
    wrap.className = "wrap";
    button = document.createElement("button");
    button.type = "button";
    button.className = "tl-btn";
    button.setAttribute("aria-label", "Download this video with ThunderLoad");
    button.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M13 2 3 14h7l-1 7 10-12h-7l1-7z" fill="#3ce165"/></svg><span>Download this video</span>';
    status = document.createElement("div");
    status.className = "message";
    const panel = document.createElement("div");
    panel.className = "panel";
    button.addEventListener("click", (event) => {
      event.preventDefault();
      event.stopPropagation();
      const target = activeVideo;
      if (!target) { showStatus("Move your pointer over a video first."); return; }
      const candidates = candidateSources(target);
      // Slice 3: on a YouTube/social page the sniffed DASH manifest
      // alone is not a usable result — yt-dlp formats are the primary
      // path, the manifest is only the fallback. Only REAL media
      // counts: a playlist, a non-YouTube manifest, or a direct
      // media file. A stray .pdf/.zip link is "Direct media" by
      // extension but is not the video, so it must not send the
      // user to the normal panel instead of the yt-dlp one.
      const hasRealCandidate = candidates.some((item) => !YOUTUBE_DASH_MANIFEST.test(item.url) && !DOCUMENT_EXT.test(item.url));
      if (isYtDlpPageUrl(location.href) && !hasRealCandidate) {
        openYtDlpPanel(target);
        return;
      }
      if (!candidates.length) {
        // Slice 1b: the panel still opens — with the reason plus the
        // connect button when disconnected, so the permission
        // prompt is reachable even when nothing is detected.
        openEmptyPanel(target);
      } else {
        // Best-ranked source first (DASH, then HLS, then Direct media);
        // the rest go in the panel's collapsed other-media section.
        const ranked = [...candidates].sort((a, b) => rankKind(a.kind) - rankKind(b.kind));
        openPanelFor(ranked[0], target, ranked.slice(1));
      }
    });
    wrap.append(button, status, panel);
    overlayRoot.append(style, wrap);
    document.documentElement.append(buttonHost);
    overlayRoot.wrap = wrap;
    wrap.addEventListener("pointerenter", () => { clearTimeout(hideTimer); clearTimeout(autoHideTimer); });
    // Leaving the pill restarts the auto-hide clock too: scheduleHide
    // bails out for a playing video, so without this the pill would
    // stay up forever after hovering it while the video plays.
    wrap.addEventListener("pointerleave", () => { scheduleHide(); scheduleAutoHide(); });
  }

  // Panel state: the source the panel is showing, the other
  // candidates on the page, and its inspected variants (null while
  // the inspect is in flight, [] when nothing downloadable exists).
  // panelInspectError carries the inspect failure text (e.g. the
  // login label for a gated manifest) so the panel can show it
  // instead of the generic empty text — Slice 5 fix: the panel used
  // to swallow the error and go dead-end.
  let panelPrimary = null;
  let panelOthers = [];
  let panelTarget = null;
  let panelVariants = null;
  let panelInspectError = null;
  // X4: the raw detail for the inspect failure above (one engine
  // stderr / transport line), rendered under the label in the panel.
  let panelInspectDetail = null;

  // Slice 1b follow-up: the last connect result, re-applied whenever
  // the connect fragment is rebuilt — so an in-flight inspect
  // resolving after a click does not wipe the feedback.
  let lastConnectNote = "";

  // M3: the host told this tab it died (NATIVE_DISCONNECTED,
  // broadcast by the background to every tab). A formats list that
  // loaded while the app was alive must not keep hiding the
  // connect button after the app is gone, so the flag survives
  // until something proves the app is back: a successful retry, a
  // successful inspect, or a download the host accepted.
  let nativeDisconnected = false;

  // F1: the host died after working before, so a retry can succeed.
  // Stays false until a live native reply proves the host was up in
  // this page session. A first connect that fails to a host that was
  // never installed must not offer "Try again".
  let nativeEverConnected = false;

  // M3: which panel the last render built ("empty", "ytdlp", or
  // "direct"), so the disconnect handler can re-render the same
  // one instead of guessing from the panel state.
  let panelKind = null;

  // ThunderLink status as the background last reported it
  // ({ state, path, text }), or null before the first answer.
  // The status line under the panel header renders it; the
  // Connect button pairs when the state is pairing-needed.
  let panelLinkStatus = null;
  let panelLinkStatusAt = 0;
  async function fetchPanelLinkStatus(force = false) {
    if (!force && panelLinkStatus && Date.now() - panelLinkStatusAt < 5000) return panelLinkStatus;
    try {
      const result = await sendMessageTimeout({ type: "LINK_STATUS" }, 10000);
      if (result?.status) {
        panelLinkStatus = result.status;
        panelLinkStatusAt = Date.now();
      }
    } catch (_) { /* The inspect error path still reports. */ }
    updatePanelLinkStatus();
    // The Connect button's presence is decided at render time,
    // and this answer may land after that render: re-render the
    // open panel once so pairing-needed gains its button (and
    // connected loses it) without reopening.
    if (isPanelOpen() && panelLinkStatus) {
      if (panelKind === "direct") renderPanel();
      else if (panelKind === "ytdlp") renderYtDlpPanel();
      else if (panelKind === "empty") renderEmptyPanel();
    }
    return panelLinkStatus;
  }
  // Slice 3: the Open ThunderLoad tap in the panel. The opening
  // flag covers the background's bounded poll after the protocol
  // attempt; the error is the plain failure line when the app
  // never answered. link.js owns the same strings for the popup;
  // the panel cannot load link.js, so they are mirrored here.
  let panelLinkOpening = false;
  let panelLinkOpenError = "";
  // The state the line shows: when the app does not answer but
  // the old host does, the state is native-fallback and the
  // Open button stays hidden because downloads already work
  // the old way. The background's cached native ping normally
  // reports that itself; a native inspect in this tab proving
  // the host works is the second proof.
  function panelLinkEffectiveState() {
    if (!panelLinkStatus) return "";
    let state = panelLinkStatus.state;
    if (state === "app-not-running" && nativeEverConnected && !nativeDisconnected) state = "native-fallback";
    return state;
  }
  // The line itself: one plain sentence naming the connection
  // state. When the app does not answer but a native inspect
  // already proved the old host works, the line says so instead
  // of claiming nothing is connected.
  function panelLinkStatusText() {
    if (!panelLinkStatus) return "";
    const state = panelLinkEffectiveState();
    if (state === "app-not-running" && panelLinkOpening) return "Opening ThunderLoad…";
    if (state === "app-not-running" && panelLinkOpenError) return panelLinkOpenError;
    const lines = {
      connected: "Connected to the ThunderLoad app.",
      pairing: "Check the ThunderLoad app and tap Allow.",
      "pairing-needed": "ThunderLoad app is running. Connect this browser to download with it.",
      "app-not-running": "ThunderLoad app is not running. Open the app, then try again.",
      "native-fallback": "Using the old native connection. Open the ThunderLoad app for the direct connection.",
      checking: "Checking the ThunderLoad app…"
    };
    return lines[state] || panelLinkStatus.text || "";
  }
  // Fires the registered thunderload:// protocol from the page
  // context. An anchor click is the attempt every browser treats
  // as a user-gesture external-protocol navigation: Chrome shows
  // its open-app confirmation, and with no handler registered
  // the page simply stays. The URL is the bare open URL; it
  // carries no download and no arguments.
  function attemptOpenAppProtocol(container) {
    const anchor = document.createElement("a");
    anchor.href = "thunderload://open";
    anchor.style.display = "none";
    (container || document.body).append(anchor);
    anchor.click();
    anchor.remove();
  }
  async function openPanelApp(button) {
    if (panelLinkOpening) return;
    panelLinkOpening = true;
    panelLinkOpenError = "";
    if (button) button.disabled = true;
    updatePanelLinkStatus();
    attemptOpenAppProtocol(panelEl());
    try {
      // The background poll is bounded at about 30 s; 40 s here
      // so its settled answer wins. The status flip itself
      // arrives earlier over LINK_STATUS_CHANGED, so this panel
      // updates without reopening; pairing still needs the
      // Connect tap.
      const result = await sendMessageTimeout({ type: "LINK_OPEN_APP" }, 40000);
      if (result?.status) {
        panelLinkStatus = result.status;
        panelLinkStatusAt = Date.now();
      }
      if (!result?.ok) {
        panelLinkOpenError = result?.error
          || "ThunderLoad did not start. Open the app yourself, then check again.";
      }
    } catch (_) {
      panelLinkOpenError = "ThunderLoad did not start. Open the app yourself, then check again.";
    }
    panelLinkOpening = false;
    updatePanelLinkStatus();
    // The Connect button's presence follows the status: re-render
    // the open panel so a flipped pairing-needed state gains it
    // without reopening, the same as a status broadcast does.
    if (isPanelOpen()) {
      if (panelKind === "direct") renderPanel();
      else if (panelKind === "ytdlp") renderYtDlpPanel();
      else if (panelKind === "empty") renderEmptyPanel();
    }
  }
  function updatePanelLinkStatus() {
    const panel = panelEl();
    if (!panel) return;
    let line = panel.querySelector(".p-link-status");
    const text = panelLinkStatusText();
    if (!text) { if (line) line.remove(); return; }
    if (!line) {
      line = document.createElement("div");
      line.className = "p-link-status";
      const head = panel.querySelector(".p-head");
      const progress = panel.querySelector(".p-progress");
      const anchor = progress || head;
      if (anchor && anchor.nextSibling) panel.insertBefore(line, anchor.nextSibling);
      else if (anchor) panel.append(line);
      else panel.prepend(line);
    }
    // Something answering ends the opening state: the flip the
    // poll was waiting for has landed.
    const state = panelLinkEffectiveState();
    if (state !== "app-not-running") {
      panelLinkOpening = false;
      panelLinkOpenError = "";
    }
    line.replaceChildren();
    const span = document.createElement("span");
    span.textContent = text;
    line.append(span);
    // Nothing is answering: one tap opens the app. When the
    // native host answers the state is native-fallback and this
    // button never shows; connected and pairing-needed have
    // their own next steps.
    if (state === "app-not-running") {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "p-open-app";
      button.textContent = "Open ThunderLoad";
      button.disabled = panelLinkOpening;
      button.addEventListener("click", () => { void openPanelApp(button); });
      line.append(button);
    }
  }

  // M3: the connect button is only for a disconnected panel. The
  // host's death sets the flag; anything else goes by the last
  // inspect failure, which must itself be a connection failure. A
  // listed format set means the last inspect succeeded, and a media
  // failure (login-gated manifest, no qualities) cannot be fixed by
  // connecting, so neither shows the button.
  function panelNeedsConnect(error) {
    return nativeDisconnected
      || panelLinkStatus?.state === "pairing-needed"
      || (!!error && isNativeConnectionError(error));
  }

  // Mirror of background.js isNativeConnectionError: a permission /
  // disconnect / timeout failure is a connection failure, not a
  // media failure, and the connect button is the way out of it.
  // The two regexes carry the same list on both browsers. Chrome
  // reports a missing host as "native messaging host not found",
  // a forbidden extension ID as "forbidden", and a dead host as
  // "Native host has exited." Firefox reports a missing host as
  // "No such native application" and a dead host as a disconnect.
  // The mapped X3 messages match too: the panel stores the mapped
  // text (see nativeConnectionMessage), and the connect button
  // label below is picked from the mapped cause, so a mapped
  // timeout must still read as a connection failure, not a media
  // failure.
  function isNativeConnectionError(message) {
    return /permission has not been granted|disconnected|timed out|native messaging host not found|no such native application|forbidden|native host has exited|desktop app permission|is not installed or not registered|is not registered in the ThunderLoad desktop app|closed unexpectedly|taking too long to answer|app is not running|connect this browser|pairing was declined|nobody answered in the ThunderLoad app/i.test(String(message || ""));
  }

  // X3: same cause split as background.js/popup.js. One generic
  // "not connected" string hid which of the five causes had
  // happened. nativeConnectionMessage maps a raw failure to its
  // cause message; a message already mapped matches no cause
  // pattern, so double-mapping is a no-op.
  const NATIVE_CONNECTION_MESSAGES = {
    permission: "ThunderLoad is missing the desktop app permission. Disable and re-enable the extension from the browser extension settings, then try again.",
    "not-found": "ThunderLoad desktop app is not installed or not registered. Open the ThunderLoad desktop app, go to Settings → Browser connection, select this browser, and choose Connect browser, then try again.",
    forbidden: "This extension is not registered in the ThunderLoad desktop app. Open Settings in the desktop app and enter this extension ID again, then try again.",
    died: "The ThunderLoad desktop app closed unexpectedly. Open the desktop app again, then try again.",
    timeout: "The ThunderLoad desktop app is taking too long to answer. Wait a few seconds and try again. If it keeps happening, restart the desktop app."
  };
  // The mapped X3 phrases are part of the patterns: the panel stores
  // the mapped text (see nativeConnectionMessage), so the cause must
  // still be readable from it, for the connect button label below.
  // Firefox reports a missing host as "No such native application",
  // not Chrome's "native messaging host not found".
  function nativeConnectionCause(message) {
    const text = String(message || "");
    if (/permission has not been granted|permission was not granted|desktop engine permission was not granted|missing the desktop app permission/i.test(text)) return "permission";
    if (/native messaging host not found|specified native messaging host not found|no such native application|is not installed or not registered/i.test(text)) return "not-found";
    if (/forbidden|is not registered in the ThunderLoad desktop app/i.test(text)) return "forbidden";
    if (/native host has exited|native host disconnected|closed unexpectedly/i.test(text)) return "died";
    if (/timed out|taking too long to answer/i.test(text)) return "timeout";
    if (/disconnected/i.test(text)) return "died";
    return null;
  }
  function nativeConnectionMessage(message) {
    const text = String(message || "");
    // Link status lines already name the exact state (app not
    // running, pairing declined); the cause split below would
    // only blur them into a native-host message.
    if (/app is not running|connect this browser|pairing was declined|nobody answered in the ThunderLoad app|check the ThunderLoad app and tap Allow/i.test(text)) return text;
    const cause = nativeConnectionCause(text);
    if (cause) return NATIVE_CONNECTION_MESSAGES[cause];
    return text;
  }

  // Group 4: the connect button says "Try again" only when the
  // failure is transient (the host died or timed out) or the host
  // died after a connection that worked before. Any other cause
  // keeps the default "Connect desktop app" label: a setup failure
  // is fixed in Settings, not by retrying. The disconnected flag
  // alone does not prove a retry can work: the background sends it
  // on every port disconnect, including a first connect to a host
  // that was never installed. So it only counts as retryable when
  // a live native reply already proved the host was up in this
  // page session (nativeEverConnected). This is a fresh label
  // decision from the failure cause at each call site, not a
  // stored note.
  function connectRetryLabel(error, disconnected) {
    if (disconnected && nativeEverConnected) return "Try again";
    const cause = nativeConnectionCause(error || "");
    return cause === "timeout" || cause === "died" ? "Try again" : undefined;
  }

  // The extension's runtime is invalidated when the extension reloads or updates, so this content script's next message fails with this error. The panel must offer a page refresh, not another connect.
  const EXTENSION_RELOADED_NOTE = "ThunderLoad reloaded. Refresh this page and the formats will load.";
  function isExtensionInvalidated(error) {
    return /extension context invalidated/i.test(error?.message || String(error || ""));
  }

  // Pushes a connect result to the live note (if any) as well as
  // remembering it: covers a re-render landing mid-click, when the
  // note the handler closed over is already detached.
  function applyConnectNote(text) {
    lastConnectNote = text;
    const live = panelEl()?.querySelector(".p-note");
    if (live) {
      live.textContent = text;
      live.classList.add("show");
    }
  }

  function panelEl() {
    return overlayRoot?.querySelector(".panel") || null;
  }

  function showStatus(message) {
    if (!status) return;
    panelEl()?.classList.remove("show");
    status.textContent = message;
    status.classList.add("show");
    // The message lives in the pill wrap: keep the pill up while it
    // is shown, then restart the auto-hide clock.
    clearTimeout(autoHideTimer);
    clearTimeout(showStatus.timer);
    showStatus.timer = setTimeout(() => { status?.classList.remove("show"); scheduleAutoHide(); }, 3500);
  }

  function rankKind(kind) {
    if (kind === "DASH manifest") return 0;
    if (kind === "HLS playlist") return 1;
    return 2;
  }

  // Quality label from a real variant only: "{height}p" (+ " HD" at
  // 720p and up), "Audio" for audio-only streams, otherwise the
  // engine's own quality string. Slice 6: a live row is prefixed
  // "Live · ", and the frame rate rides next to the quality when the
  // source carries it — shown only when present, never guessed.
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

  // Slice 6: subtitle tracks the engine surfaced for the first
  // variant (they ride on every variant). One row per language with
  // its own Download button — the format is what the source carries.
  function subtitleSection(variants, target) {
    const subtitles = variants?.[0]?.subtitles || [];
    if (!subtitles.length) return null;
    const section = document.createElement("div");
    section.className = "p-subtitles";
    const heading = document.createElement("div");
    heading.className = "p-sub-head";
    heading.textContent = "Subtitles";
    section.append(heading);
    for (const subtitle of subtitles) {
      const row = document.createElement("div");
      row.className = "p-row";
      const label = document.createElement("span");
      label.className = "p-label";
      label.textContent = subtitle.name || subtitle.language || "Subtitles";
      const download = document.createElement("button");
      download.type = "button";
      download.className = "p-dl";
      download.textContent = "Download";
      download.addEventListener("click", () => downloadSubtitle(subtitle, target));
      row.append(label, download);
      section.append(row);
    }
    return section;
  }

  // Slice 6: one subtitle download. An HLS subtitle playlist
  // (format "m3u8") goes to the host, which assembles it into one
  // .vtt; a single file (vtt/ttml/srt) downloads directly in the
  // browser. Success shows as a completed progress state, failure
  // as an error state — same surface as a video download.
  async function downloadSubtitle(subtitle, target) {
    if (!subtitle?.url || !target) return;
    panelDownloadState = { label: subtitle.name || subtitle.language || "Subtitles", percent: 0, phase: "preparing" };
    panelDownloadSource = subtitle.url;
    progressSection();
    try {
      if (subtitle.format === "m3u8") {
        // X7: background waits 30 s for a native call; 45 s here.
        const result = await sendMessageTimeout({
          type: "NATIVE_REQUEST",
          action: "hls.subtitles.download",
          payload: { playlistUrl: subtitle.url, url: subtitle.url, filename: sanitizeSubtitleFilename((subtitle.language || "subtitles") + ".vtt"), referer: location.href }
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
      panelDownloadState = { label: subtitle.name || subtitle.language || "Subtitles", phase: "complete" };
      progressSection();
    } catch (error) {
      panelDownloadState = { label: subtitle.name || subtitle.language || "Subtitles", phase: "error", text: nativeConnectionMessage(error?.message || String(error)) };
      if (isPanelOpen()) progressSection();
    }
  }

  // Slice 6: a note when downloads intercepted while the desktop app
  // was down are still waiting for the handoff — the user should know
  // the file is queued, not lost. Appended after Connect; guarded
  // against duplicates across re-renders.
  function appendInterceptNote(panel) {
    if (!panel) return;
    api.runtime.sendMessage({ type: "GET_INTERCEPT_STATUS" }).then((result) => {
      const pending = Array.isArray(result?.pending) ? result.pending : [];
      if (!pending.length) return;
      if (!panel.isConnected || panel.querySelector(".p-intercept-note")) return;
      const note = document.createElement("div");
      note.className = "p-note show p-intercept-note";
      note.textContent = pending.length === 1
        ? "1 download is waiting for the desktop app."
        : pending.length + " downloads are waiting for the desktop app.";
      panel.append(note);
    }).catch(() => {});
  }

  // Slice 1b: a long (often gibberish) filename is shown short —
  // truncated with … — never the full hash. The full name stays in
  // the row's title attribute for hover.
  const OTHER_NAME_MAX = 26;
  function otherLabel(source) {
    try {
      const parsed = new URL(source.url);
      const name = decodeURIComponent(parsed.pathname.split("/").pop() || "");
      if (name) return name.length > OTHER_NAME_MAX ? name.slice(0, OTHER_NAME_MAX - 1) + "…" : name;
      return parsed.hostname;
    } catch (_) { return source.kind || "Media"; }
  }
  function otherFullName(source) {
    try {
      const parsed = new URL(source.url);
      const name = decodeURIComponent(parsed.pathname.split("/").pop() || "");
      return name || parsed.hostname;
    } catch (_) { return source.kind || "Media"; }
  }
  // Quality slot for an "Other media" row: exactly what the source
  // carries. A manifest source carries its format (DASH/HLS); a
  // direct file carries only its container — never a guessed
  // resolution.
  function otherQuality(source) {
    if (source.kind === "DASH manifest") return "DASH";
    if (source.kind === "HLS playlist") return "HLS";
    try {
      const ext = new URL(source.url).pathname.split("/").pop()?.split(".").pop() || "";
      if (/^[a-z0-9]{2,5}$/i.test(ext)) return ext.toUpperCase();
    } catch (_) {}
    return source.kind || "Media";
  }

  function variantRow(variant, target, isBest) {
    const row = document.createElement("div");
    row.className = "p-row" + (isBest ? " best" : "");
    const label = document.createElement("span");
    label.className = "p-label";
    label.textContent = qualityLabel(variant);
    const download = document.createElement("button");
    download.type = "button";
    download.className = "p-dl";
    download.textContent = "Download";
    download.addEventListener("click", () => startDownload({ ...panelPrimary, selectedVariant: variant }, target));
    row.append(label);
    const sizeLabel = variantSizeLabel(variant);
    if (sizeLabel) {
      const size = document.createElement("span");
      size.className = "p-size";
      size.textContent = sizeLabel;
      row.append(size);
    }
    if (isBest) {
      const best = document.createElement("span");
      best.className = "p-best";
      best.textContent = "Best";
      row.append(best);
    }
    row.append(download);
    return row;
  }

  // Direct media has no qualities to list — one row for the file
  // itself: its short name, its container, and a Download button.
  function directRow(source, target) {
    const row = document.createElement("div");
    row.className = "p-row";
    const label = document.createElement("span");
    label.className = "p-label";
    label.textContent = otherLabel(source);
    label.title = otherFullName(source);
    const quality = document.createElement("span");
    quality.className = "p-q";
    quality.textContent = otherQuality(source);
    const download = document.createElement("button");
    download.type = "button";
    download.className = "p-dl";
    download.textContent = "Download";
    download.addEventListener("click", () => startDownload(source, target));
    row.append(label, quality, download);
    return row;
  }

  // Shared panel header: the video/page title at the top (Slice 5,
  // IDM-style) + a clean close control. The title truncates with an
  // ellipsis — long page titles never push the panel wider. Closing
  // the panel restarts the pill's auto-hide clock.
  function pageTitle() {
    const title = (document.title || "").trim();
    return title || "Download this video";
  }

  function panelHead(titleText) {
    const head = document.createElement("div");
    head.className = "p-head";
    const title = document.createElement("span");
    title.className = "p-title";
    const bolt = document.createElement("span");
    bolt.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M13 2 3 14h7l-1 7 10-12h-7l1-7z" fill="#3ce165"/></svg>';
    const text = document.createElement("span");
    text.className = "p-title-text";
    text.textContent = titleText || pageTitle();
    title.append(bolt, text);
    const close = document.createElement("button");
    close.type = "button";
    close.className = "p-close";
    close.textContent = "×";
    close.setAttribute("aria-label", "Close");
    close.addEventListener("click", () => {
      panelEl()?.classList.remove("show");
      // Slice 5 fix: a finished download's state never survives the
      // panel being closed — reopening starts clean.
      if (panelDownloadState?.phase === "complete" || panelDownloadState?.phase === "error") {
        panelDownloadState = null;
        panelDownloadJobId = null;
        panelDownloadSource = null;
      }
      scheduleAutoHide();
    });
    head.append(title, close);
    return head;
  }

  // Slice 5: live in-panel progress for a download started from
  // this panel. The background returns the native jobId at start;
  // the native host then reports download.progress/complete/error
  // events with the same jobId, forwarded as NATIVE_EVENTs. The
  // panel only ever tracks its own download.
  let panelDownloadJobId = null;
  let panelDownloadPath = null; // "link" | "native" | null: which transport started it
  let panelDownloadState = null; // { label, percent, downloaded, total, phase, text } | null
  async function controlPanelDownload(action, buttonEl) {
    if (!panelDownloadJobId) return;
    if (buttonEl) buttonEl.disabled = true;
    try {
      const result = await sendMessageTimeout({ type: "LINK_JOB_CONTROL", jobId: panelDownloadJobId, action }, 20000);
      if (!result?.ok) showStatus(result?.error || "The ThunderLoad app could not do that.");
      else if (action === "pause" && panelDownloadState) {
        panelDownloadState = { ...panelDownloadState, phase: "paused" };
        if (isPanelOpen()) progressSection();
      } else if (action === "resume" && panelDownloadState) {
        panelDownloadState = { ...panelDownloadState, phase: "downloading" };
        if (isPanelOpen()) progressSection();
      }
    } catch (error) {
      showStatus(nativeConnectionMessage(error?.message || String(error)));
    } finally {
      if (buttonEl) buttonEl.disabled = false;
    }
  }
  let panelDownloadSource = null; // URL of the download the panel is tracking, or null

  // X6: watchdog for a panel download gone quiet. A download that
  // started sets phase "preparing" and only a matching NATIVE_EVENT
  // ever moves it; a service-worker restart wipes the background's
  // jobTabById, after which no progress, complete or error event
  // ever reaches the panel, so it sat on "Preparing download…"
  // forever. The timer arms while a tracked download is in flight
  // and resets on every progress event (see progressSection and the
  // NATIVE_EVENT handler); a full silence window fires the
  // re-check below instead of erroring outright.
  let panelDownloadWatchdogTimer = null;
  const PANEL_DOWNLOAD_SILENCE_MS = 30000;
  // 2b: cap on consecutive silent re-checks. A job the worker
  // still tracks but that never sends progress re-armed the
  // watchdog forever, so the panel sat on "Preparing download…"
  // with no way out. Ten silent re-checks is 10 x 30 s, about
  // 5 minutes of total silence; the tenth silent re-check errors
  // the job instead of re-arming. The count resets on every real progress
  // event (see the NATIVE_EVENT handler) and when a new download
  // starts, so a slow-but-alive download never trips it.
  let panelDownloadSilentRechecks = 0;
  const PANEL_DOWNLOAD_MAX_SILENT_RECHECKS = 10;
  function syncPanelDownloadWatchdog() {
    clearTimeout(panelDownloadWatchdogTimer);
    panelDownloadWatchdogTimer = null;
    if (panelDownloadState && panelDownloadState.phase !== "complete" && panelDownloadState.phase !== "error" && panelDownloadState.phase !== "paused" && panelDownloadJobId) {
      panelDownloadWatchdogTimer = setTimeout(onPanelDownloadSilent, PANEL_DOWNLOAD_SILENCE_MS);
    }
  }
  async function onPanelDownloadSilent() {
    panelDownloadWatchdogTimer = null;
    if (!panelDownloadState || panelDownloadState.phase === "complete" || panelDownloadState.phase === "error" || !panelDownloadJobId) return;
    const jobId = panelDownloadJobId;
    // Re-check with the background: a download the worker still
    // tracks is alive (slow start, big file), so the wait
    // continues. One the worker lost, a worker restart wiped
    // jobTabById or the terminal event never arrived, can never
    // report into this panel again, so the panel says so instead
    // of sitting on "Preparing download…" forever.
    let tracked = false;
    try {
      const status = await sendMessageTimeout({ type: "GET_DOWNLOAD_STATUS", jobId }, 10000);
      tracked = status?.tracked === true;
    } catch (_) {
      // The background itself did not answer: the worker is gone,
      // so the job is lost with it.
      tracked = false;
    }
    if (panelDownloadState?.phase === "complete" || panelDownloadState?.phase === "error" || panelDownloadJobId !== jobId) return;
    if (tracked) {
      panelDownloadSilentRechecks += 1;
      if (panelDownloadSilentRechecks >= PANEL_DOWNLOAD_MAX_SILENT_RECHECKS) {
        // 2b: tracked but silent for about 5 minutes. The job is
        // stuck, not slow: stop re-arming and show a real terminal
        // error instead of waiting on "Preparing download…" forever.
        panelDownloadJobId = null;
        panelDownloadState = { ...(panelDownloadState || { label: "Download" }), phase: "error", text: "Download stalled. ThunderLoad heard nothing from this download for 5 minutes, so it stopped waiting. Check the desktop app for the file, then try again if it is not there." };
        if (isPanelOpen()) progressSection();
      } else {
        syncPanelDownloadWatchdog();
      }
    } else {
      panelDownloadJobId = null;
      panelDownloadState = { ...(panelDownloadState || { label: "Download" }), phase: "error", text: "Download interrupted. ThunderLoad lost track of this download, so its progress stopped. Check the desktop app for the file, then try again if it is not there." };
      if (isPanelOpen()) progressSection();
    }
  }

  // Slice 5 fix: progress state belongs to one download on one
  // source. A terminal state (complete/error) never carries over to
  // the next panel open, and an in-flight download's progress never
  // follows the panel to a different video — reopening the panel for
  // the same source keeps its live progress.
  function resetPanelDownloadStateFor(sourceUrl) {
    if (!panelDownloadState) {
      panelDownloadJobId = null;
      panelDownloadSource = null;
      return;
    }
    const terminal = panelDownloadState.phase === "complete" || panelDownloadState.phase === "error";
    if (terminal || panelDownloadSource !== sourceUrl) {
      panelDownloadState = null;
      panelDownloadJobId = null;
      panelDownloadSource = null;
    }
  }

  function formatBytes(bytes) {
    if (typeof bytes !== "number" || !Number.isFinite(bytes) || bytes < 0) return "";
    if (bytes < 1024) return bytes + " B";
    if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + " KB";
    if (bytes < 1024 * 1024 * 1024) return (bytes / (1024 * 1024)).toFixed(1) + " MB";
    return (bytes / (1024 * 1024 * 1024)).toFixed(1) + " GB";
  }

  // Size next to a quality row: the engine's byte count when it knows
  // one ("~" when it estimated it from bitrate x duration), the
  // bitrate when it does not, nothing when it knows neither. Same
  // rule as the popup's variantSizeLabel, formatted with the panel's
  // own formatBytes.
  function variantSizeLabel(variant) {
    if (variant?.sizeBytes) return (variant.sizeEstimated ? "~" : "") + formatBytes(variant.sizeBytes);
    if (variant?.bandwidth) return Math.round(variant.bandwidth / 1000) + " kbps";
    return "";
  }

  function progressText(state) {
    if (state.phase === "error") return state.text || "Download failed.";
    // PR 2: a finished download that carries its own text (the
    // standalone browser fallback) shows that text, so the panel
    // labels it a browser download instead of an engine download.
    if (state.phase === "complete") return state.text || "Download complete";
    if (state.phase === "preparing") return state.text || "Preparing download…";
    if (state.phase === "paused") return "Paused";
    const percent = typeof state.percent === "number" ? Math.max(0, Math.min(100, Math.round(state.percent))) : null;
    const downloaded = formatBytes(state.downloaded);
    const total = formatBytes(state.total);
    const parts = [];
    if (percent !== null) parts.push(percent + "%");
    if (downloaded && total) parts.push(downloaded + " of " + total);
    else if (downloaded) parts.push(downloaded);
    if (typeof state.speedBps === "number" && state.speedBps > 0) parts.push(formatBytes(state.speedBps) + "/s");
    if (typeof state.etaSecs === "number" && Number.isFinite(state.etaSecs)) {
      const seconds = Math.round(state.etaSecs);
      parts.push(seconds < 60 ? seconds + "s left" : Math.floor(seconds / 60) + "m " + (seconds % 60) + "s left");
    }
    parts.push("Downloading…");
    return parts.join(" · ");
  }

  // Creates (or updates, or removes) the progress section directly
  // under the panel header. Called after every render — renderPanel
  // and renderYtDlpPanel both replaceChildren() — and on every
  // download event, so the bar stays live without rebuilding the
  // whole panel. Returns the section, or null when no download is
  // in flight for this panel.
  function progressSection() {
    // X6: progressSection runs after every state change, so this
    // is the one place the watchdog stays in sync with the state.
    syncPanelDownloadWatchdog();
    const panel = panelEl();
    if (!panel) return null;
    let section = panel.querySelector(".p-progress");
    if (!panelDownloadState) {
      if (section) section.remove();
      return null;
    }
    if (!section) {
      section = document.createElement("div");
      section.className = "p-progress";
      const title = document.createElement("div");
      title.className = "p-progress-title";
      const bar = document.createElement("div");
      bar.className = "p-progress-bar";
      const fill = document.createElement("div");
      fill.className = "p-progress-fill";
      bar.append(fill);
      const text = document.createElement("div");
      text.className = "p-progress-text";
      section.append(title, bar, text);
      const head = panel.querySelector(".p-head");
      if (head && head.nextSibling) panel.insertBefore(section, head.nextSibling);
      else panel.append(section);
    }
    section.querySelector(".p-progress-title").textContent = panelDownloadState.label || "Download";
    const percent = typeof panelDownloadState.percent === "number"
      ? Math.max(0, Math.min(100, Math.round(panelDownloadState.percent))) : 0;
    section.querySelector(".p-progress-fill").style.width = percent + "%";
    section.querySelector(".p-progress-text").textContent = progressText(panelDownloadState);
    // Pause/cancel ride on the progress section for link jobs:
    // the app owns the job, so control is one call away. Native
    // jobs have no control action and show no buttons.
    let actions = section.querySelector(".p-progress-actions");
    const controllable = panelDownloadJobId && panelDownloadPath === "link"
      && (panelDownloadState.phase === "downloading" || panelDownloadState.phase === "paused" || panelDownloadState.phase === "preparing");
    if (!controllable) {
      if (actions) actions.remove();
    } else {
      if (!actions) {
        actions = document.createElement("div");
        actions.className = "p-progress-actions";
        section.append(actions);
      }
      actions.replaceChildren();
      const toggle = document.createElement("button");
      toggle.type = "button";
      toggle.className = "p-dl";
      toggle.textContent = panelDownloadState.phase === "paused" ? "Resume" : "Pause";
      toggle.addEventListener("click", () => controlPanelDownload(panelDownloadState?.phase === "paused" ? "resume" : "pause", toggle));
      const cancel = document.createElement("button");
      cancel.type = "button";
      cancel.className = "p-dl";
      cancel.textContent = "Cancel";
      cancel.addEventListener("click", () => controlPanelDownload("cancel", cancel));
      actions.append(toggle, cancel);
    }
    return section;
  }

  // m6: a download that failed while this panel was closed left no
  // trace here (the state is cleared on close). The background keeps
  // the last failure; on open, show it again for this tab's download
  // instead of a clean panel that hides the failure. Only when
  // nothing is already in flight, and only for this panel's source.
  // fromNotice marks the state so a fresh inspect that succeeds can
  // clear it: the failure is old news once the panel loads formats.
  async function showStoredDownloadError(sourceUrl) {
    if (panelDownloadState) return;
    let result;
    try {
      result = await sendMessageTimeout({ type: "GET_LAST_DOWNLOAD_NOTICE" }, 10000);
    } catch (_) { return; }
    const notice = result?.notice;
    if (!notice) return;
    if (notice.url && sourceUrl && notice.url !== sourceUrl) return;
    if (notice.kind === "download-error") {
      // F4: a direct panel renders its row as the fresh state, so a
      // stored failure is old news by the time this fetch resolves.
      // Other kinds show the stored failure until a fresh inspect
      // that succeeds clears it; a direct panel runs no inspect.
      if (panelPrimary?.kind === "Direct media") return;
      panelDownloadState = { label: "Download", phase: "error", text: (notice.error || "Download failed.") + (notice.detail ? " (" + notice.detail + ")" : ""), fromNotice: true };
    } else if (notice.kind === "intercept-fallback" || notice.kind === "context-fallback" || notice.kind === "browser-fallback") {
      // F7: a fallback notice has no tabId, so it is matched by URL
      // instead, and shown with the same sentence the popup uses.
      // F4: a failed fallback is a stored failure like any other,
      // so a direct panel skips it too; a fallback that succeeded
      // is a completed outcome, not a stale error, so it shows.
      if (!notice.ok && panelPrimary?.kind === "Direct media") return;
      panelDownloadState = { label: "Download", phase: notice.ok ? "complete" : "error", percent: notice.ok ? 100 : undefined, text: notice.ok ? (notice.message || "Downloaded in the browser.") : ("Browser download failed: " + (notice.error || "Unknown error.")), fromNotice: true };
    } else return;
    if (isPanelOpen()) progressSection();
  }

  // Slice 1b: the reconnect action. Callers append it only when
  // panelNeedsConnect says the panel is disconnected; a healthy
  // panel never shows it (M3). The note below it reports the
  // result and stays in the panel so the user can retry.
  // Returns a fragment (button + note) for the caller to append.
  // onRetry (optional) re-runs the check that failed, e.g. the
  // inspect that failed for lack of the connection, so the panel
  // re-renders from the fresh result instead of leaving the stale
  // error on screen. There is no permission prompt here:
  // nativeMessaging is a required permission, so a missing
  // permission cannot be granted from the panel; the click only
  // retries, and a still-failing check re-renders the same error.
  function connectButton(onRetry, label) {
    const connect = document.createElement("button");
    connect.type = "button";
    connect.className = "p-connect";
    connect.textContent = label || "Connect desktop app";
    const note = document.createElement("div");
    note.className = "p-note";
    if (lastConnectNote) {
      note.textContent = lastConnectNote;
      note.classList.add("show");
    }
    connect.addEventListener("click", async () => {
      connect.disabled = true;
      note.classList.remove("show");
      try {
        // Pairing needed is the one case retrying the inspect
        // cannot fix: pair first (Allow prompt in the app), then
        // re-run whatever failed. Pairing runs in the background,
        // so it completes even if this panel closes meanwhile.
        await fetchPanelLinkStatus(true);
        if (panelLinkStatus?.state === "pairing-needed") {
          panelLinkStatus = { state: "pairing", path: "link" };
          updatePanelLinkStatus();
          applyConnectNote("Check the ThunderLoad app and tap Allow.");
          const paired = await sendMessageTimeout({ type: "LINK_PAIR" }, 80000);
          if (paired?.status) { panelLinkStatus = paired.status; panelLinkStatusAt = Date.now(); }
          updatePanelLinkStatus();
          if (!paired?.ok) {
            applyConnectNote(paired?.error || "Could not connect to the ThunderLoad app.");
            return;
          }
          nativeDisconnected = false;
          nativeEverConnected = true;
          applyConnectNote("Connected to the ThunderLoad app.");
        }
        if (typeof onRetry === "function") onRetry();
      } catch (error) {
        // The extension reloaded (for example on update); this script's runtime is invalidated until the page refreshes.
        if (isExtensionInvalidated(error)) applyConnectNote(EXTENSION_RELOADED_NOTE);
      } finally {
        note.classList.add("show");
        connect.disabled = false;
      }
    });
    const frag = document.createDocumentFragment();
    frag.append(connect, note);
    return frag;
  }

  // Slice 1b: the no-media panel. The pill click used to show only
  // a status message here, which left no way to retry from here:
  // the popup has no Download button when nothing is detected. The
  // panel opens instead, with the reason plus the connect button
  // when disconnected (M3).
  function openEmptyPanel(target) {
    void fetchPanelLinkStatus();
    panelPrimary = null;
    panelTarget = target;
    panelOthers = [];
    panelVariants = [];
    panelInspectError = null;
    panelInspectDetail = null;
    panelYtDlp = null;
    resetPanelDownloadStateFor(null);
    renderEmptyPanel();
    // Slice 6: GenericIE fallback. Nothing was detected, so ask
    // yt-dlp's generic extractor what the page itself exposes. If it
    // finds formats the panel becomes the formats panel; if not (or
    // the user closed the panel meanwhile) the empty panel stays.
    tryGenericInspect(target);
  }

  // M3: the no-media panel on its own, so a failed generic inspect
  // or a host disconnect can re-render it without resetting the
  // state openEmptyPanel already set up.
  function renderEmptyPanel() {
    panelKind = "empty";
    const panel = panelEl();
    if (!panel) return;
    panel.replaceChildren();
    panel.append(panelHead());
    updatePanelLinkStatus();
    const empty = document.createElement("div");
    empty.className = "p-empty";
    empty.textContent = "No downloadable media URL is exposed by this player. DRM or protected streams may not be accessible.";
    panel.append(empty);
    // M3: the button is the way to retry when the app is not
    // connected, so it shows here only then. A connected app with
    // nothing detected shows no button: there is nothing to connect
    // to. The retry re-runs the generic inspect: it is what failed
    // for lack of the connection, and a success turns this panel
    // into the formats panel (or hides the button).
    if (panelNeedsConnect(panelInspectError)) panel.append(connectButton(() => {
      if (panelTarget) tryGenericInspect(panelTarget);
    }, connectRetryLabel(panelInspectError, nativeDisconnected)));
    appendInterceptNote(panel);
    status?.classList.remove("show");
    panel.classList.add("show");
    clearTimeout(autoHideTimer);
  }

  let ytdlpInspectRun = 0;
  async function tryGenericInspect(target) {
    const run = ++ytdlpInspectRun;
    const inspectedUrl = location.href;
    let result;
    try {
      // X7: background waits 90 s for a yt-dlp inspect; 100 s here.
      result = await sendMessageTimeout({ type: "YTDLP_INSPECT_GENERIC", pageUrl: inspectedUrl }, 100000);
    } catch (_) { return; }
    if (run !== ytdlpInspectRun || location.href !== inspectedUrl || panelTarget !== target || panelPrimary !== null || !panelEl()?.classList.contains("show")) return;
    if (!result?.ok) {
      // M3: the generic inspect failed with a connection failure,
      // so the empty panel gains the connect button it hid while
      // the inspect was in flight. The panelKind guard keeps this
      // off the yt-dlp error panel, which runs the same fallback
      // after its own failed inspect.
      if (panelKind === "empty" && isNativeConnectionError(result?.error)) {
        panelInspectError = nativeConnectionMessage(result?.error || "Could not inspect this page.");
        renderEmptyPanel();
      }
      return;
    }
    // M3: a live inspect answered, so the app is back. A cached
    // answer proves nothing about the host: the background serves
    // it with zero host contact, so it must not clear a disconnect
    // flag set by a host death.
    if (!result.cached) nativeDisconnected = false;
    if (!result.cached) nativeEverConnected = true;
    const variants = (result.variants || []).filter((item) => item?.downloadable && item?.url);
    if (!variants.length) {
      // M3: connected, but the page exposes nothing. Clear the
      // connection error the empty panel showed and re-render so
      // the button hides. The yt-dlp error panel runs this same
      // fallback, so only the empty panel is touched here.
      if (panelKind === "empty") {
        panelInspectError = null;
        if (panelEl()?.classList.contains("show")) renderEmptyPanel();
      }
      return;
    }
    variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
    panelYtDlp = { variants, title: result.title || "", generic: true };
    if (panelDownloadState?.fromNotice) { panelDownloadState = null; panelDownloadJobId = null; panelDownloadSource = null; }
    renderYtDlpPanel();
  }

  // Slice 3: yt-dlp panel state. null = inspect in flight;
  // { variants, title } after a successful inspect;
  // { toolsMissing } when yt-dlp/Deno is not installed yet;
  // { error } when the inspect failed.
  let panelYtDlp = null;
  let ytdlpDenoMissing = false;
  let ytdlpToolProgressText = "";

  function ytdlpVariantRow(variant, target, isBest) {
    const row = document.createElement("div");
    row.className = "p-row" + (isBest ? " best" : "");
    const label = document.createElement("span");
    label.className = "p-label";
    label.textContent = qualityLabel(variant);
    const download = document.createElement("button");
    download.type = "button";
    download.className = "p-dl";
    download.textContent = "Download";
    download.addEventListener("click", () => startYtDlpDownload(variant, target));
    row.append(label);
    const sizeLabel = variantSizeLabel(variant);
    if (sizeLabel) {
      const size = document.createElement("span");
      size.className = "p-size";
      size.textContent = sizeLabel;
      row.append(size);
    }
    if (isBest) {
      const best = document.createElement("span");
      best.className = "p-best";
      best.textContent = "Best";
      row.append(best);
    }
    row.append(download);
    return row;
  }

  // One named tool-download button (consent + progress, FINAL
  // requirement): the button names the tool ("Download yt-dlp" /
  // "Download Deno"), the progress line names it too ("yt-dlp
  // download ho raha hai — 45%") — never a generic label
  // label anywhere. The tap itself is the consent: nothing is
  // fetched until the user presses this button. The manual link
  // below it is only the backup.
  function ytdlpToolDownloadFragment(tool, onDone) {
    const toolId = normalizeMissingTool(tool) || "ytdlp";
    const frag = document.createDocumentFragment();
    const name = ytdlpDisplayName(toolId);
    const downloadBtn = document.createElement("button");
    downloadBtn.type = "button";
    downloadBtn.className = "p-connect";
    downloadBtn.textContent = "Download " + name;
    const progress = document.createElement("div");
    progress.className = "p-note p-tool-progress";
    if (ytdlpToolProgressText) {
      progress.textContent = ytdlpToolProgressText;
      progress.classList.add("show");
    }
    const note = document.createElement("div");
    note.className = "p-note";
    downloadBtn.addEventListener("click", async () => {
      downloadBtn.disabled = true;
      note.classList.remove("show");
      try {
        // X7: background waits 600 s for a tool download; 630 s here.
        const result = await sendMessageTimeout({ type: "YTDLP_ENSURE_TOOL", tool: toolId }, 630000);
        if (result?.ok) {
          if (typeof onDone === "function") onDone();
        } else {
          // 1b m-2: a connection failure shows its cause message
          // (host died, timeout, not installed), not the raw host
          // error. Other errors pass through unchanged.
          note.textContent = nativeConnectionMessage(result?.error || "Download failed.");
          note.classList.add("show");
          downloadBtn.disabled = false;
        }
      } catch (error) {
        note.textContent = nativeConnectionMessage(error?.message || String(error));
        note.classList.add("show");
        downloadBtn.disabled = false;
      }
    });
    const manual = document.createElement("button");
    manual.type = "button";
    manual.className = "p-link";
    manual.textContent = "or download it yourself";
    manual.addEventListener("click", () => {
      api.runtime.sendMessage({ type: "YTDLP_OPEN_MANUAL_PAGE", tool: toolId }).catch(() => {});
    });
    frag.append(downloadBtn, progress, note, manual);
    return frag;
  }

  function renderYtDlpPanel() {
    const panel = panelEl();
    if (!panel) return;
    panelKind = "ytdlp";
    panel.replaceChildren();
    // Slice 5: the video title at the top, the quality list as the
    // primary rows (best first, one Download per row), live progress
    // under the header, Connect at the bottom only while
    // disconnected (M3). The layout matches
    // thunderload/extension/panel-mockup.html.
    panel.append(panelHead(panelYtDlp?.title || undefined));
    progressSection();
    updatePanelLinkStatus();
    if (panelYtDlp === null) {
      const loading = document.createElement("div");
      loading.className = "p-empty";
      loading.textContent = "Getting formats…";
      panel.append(loading);
    } else if (panelYtDlp.toolsMissing) {
      const name = ytdlpDisplayName(panelYtDlp.toolsMissing);
      const empty = document.createElement("div");
      empty.className = "p-empty";
      empty.textContent = name + " is not installed yet. Download it to get formats from this page.";
      panel.append(empty);
      panel.append(ytdlpToolDownloadFragment(panelYtDlp.toolsMissing, () => {
        if (panelTarget) openYtDlpPanel(panelTarget);
      }));
    } else if (panelYtDlp.error) {
      const empty = document.createElement("div");
      empty.className = "p-empty";
      empty.textContent = panelYtDlp.error;
      panel.append(empty);
      // X4: the raw detail (one yt-dlp stderr line) under the label,
      // so a TLS, DNS, or 429 failure does not read the same as any
      // other failure.
      if (panelYtDlp.detail) {
        const detail = document.createElement("div");
        detail.className = "p-empty";
        detail.textContent = panelYtDlp.detail;
        panel.append(detail);
      }
      // The extension reloaded, so this panel's runtime is invalidated until the page refreshes: offer a refresh, not another connect that cannot go through.
      if (panelYtDlp.needsRefresh) {
        const refresh = document.createElement("button");
        refresh.type = "button";
        refresh.className = "p-connect";
        refresh.textContent = "Refresh page";
        refresh.addEventListener("click", () => location.reload());
        panel.append(refresh);
      } else if (panelNeedsConnect(panelYtDlp.error)) {
        // A retry re-runs the inspect for this panel, the same
        // onDone pattern as the tool-download fragment, so the
        // stale connection error clears and the formats load.
        // M3: a media failure shows no button at all here:
        // connecting cannot fix it, and the app is connected.
        panel.append(connectButton(() => {
          if (panelTarget) openYtDlpPanel(panelTarget);
        }, connectRetryLabel(panelYtDlp.error, nativeDisconnected)));
      }
    } else {
      const variants = panelYtDlp.variants || [];
      const scroll = document.createElement("div");
      scroll.className = "p-scroll";
      if (variants.length) {
        // m3: these rows came from the GenericIE fallback, not the
        // normal inspect. Say so, so the user knows why the list
        // may look sparse. The flag rides on panelYtDlp (set by
        // tryGenericInspect); a normal inspect leaves it unset.
        if (panelYtDlp.generic) {
          const genericNote = document.createElement("div");
          genericNote.className = "p-empty";
          genericNote.textContent = "Generic formats from the page itself, not the video service.";
          scroll.append(genericNote);
        }
        const list = document.createElement("div");
        list.className = "p-qualities";
        for (const [index, variant] of variants.entries()) list.append(ytdlpVariantRow(variant, panelTarget, index === 0));
        scroll.append(list);
        // Slice 6: subtitle tracks ride on the first variant.
        const subs = subtitleSection(variants, panelTarget);
        if (subs) scroll.append(subs);
      } else {
        const empty = document.createElement("div");
        empty.className = "p-empty";
        empty.textContent = "No downloadable formats found for this page.";
        scroll.append(empty);
      }
      if (ytdlpDenoMissing) {
        const note = document.createElement("div");
        note.className = "p-empty";
        note.textContent = "Deno is not installed — YouTube shows fewer formats without it.";
        scroll.append(note);
        scroll.append(ytdlpToolDownloadFragment("deno", () => {
          ytdlpDenoMissing = false;
          renderYtDlpPanel();
        }));
      }
      if (scroll.childElementCount) panel.append(scroll);
      // M3: formats listed means the inspect succeeded, so the app
      // is connected and the button stays hidden, unless the host
      // died after the formats loaded. The retry re-runs the panel:
      // without an onRetry the button would stay after a
      // successful retry even though the app is back.
      if (panelNeedsConnect()) panel.append(connectButton(() => {
        if (panelTarget) openYtDlpPanel(panelTarget);
      }, connectRetryLabel(null, nativeDisconnected)));
    }
    appendInterceptNote(panel);
    status?.classList.remove("show");
    panel.classList.add("show");
    clearTimeout(autoHideTimer);
  }

  function openYtDlpPanel(target) {
    void fetchPanelLinkStatus();
    panelPrimary = null;
    panelTarget = target;
    panelOthers = [];
    panelVariants = null;
    panelInspectError = null;
    panelInspectDetail = null;
    resetPanelDownloadStateFor(location.href);
    panelYtDlp = null;
    ytdlpDenoMissing = false;
    ytdlpToolProgressText = "";
    renderYtDlpPanel();
    void showStoredDownloadError(location.href);
    const run = ++ytdlpInspectRun;
    const inspectedUrl = location.href;
    (async () => {
      try {
        // X7: background waits 90 s for a yt-dlp inspect; 100 s here.
        const result = await sendMessageTimeout({ type: "YTDLP_INSPECT", pageUrl: inspectedUrl }, 100000);
        if (run !== ytdlpInspectRun || location.href !== inspectedUrl || panelTarget !== target || !panelEl()?.classList.contains("show")) return;
        if (!result?.ok) {
          const missingTool = normalizeMissingTool(result?.toolsMissing);
          panelYtDlp = missingTool
            ? { toolsMissing: missingTool }
            : { error: nativeConnectionMessage(result?.error || "Could not inspect this page."), detail: result?.detail || null };
          // Slice 6 fix (MINOR 1): the normal inspect found nothing
          // usable — try the GenericIE fallback before settling on
          // the error state. toolsMissing is the exception: generic
          // needs the same yt-dlp binary, so it cannot run either.
          if (!missingTool) tryGenericInspect(target);
        } else {
          const variants = (result.variants || []).filter((item) => item?.downloadable && item?.url);
          variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
          // M3: a live inspect answered, so the app is back: a
          // disconnect flag from an earlier host death no longer
          // applies, even if this inspect found no formats. A
          // cached answer proves nothing about the host, so it
          // must not clear the flag.
          if (!result.cached) nativeDisconnected = false;
          if (!result.cached) nativeEverConnected = true;
          panelYtDlp = { variants, title: result.title || "" };
          if (panelDownloadState?.fromNotice) { panelDownloadState = null; panelDownloadJobId = null; panelDownloadSource = null; }
          if (!variants.length) {
            // Slice 6 fix (MINOR 1): no usable formats from the normal
            // inspect — try the GenericIE fallback.
            tryGenericInspect(target);
          } else {
            // Deno check: after a successful inspect, a missing Deno
            // means YouTube fell back to fewer formats — offer the
            // download right here instead of failing silently.
            try {
              // X7: background waits 30 s for a native call; 45 s here.
              const toolStatus = await sendMessageTimeout({ type: "YTDLP_TOOLS_STATUS" }, 45000);
              if (run !== ytdlpInspectRun || location.href !== inspectedUrl || panelTarget !== target) return;
              if (toolStatus?.ok && toolStatus.deno && toolStatus.deno.present === false) ytdlpDenoMissing = true;
            } catch (_) { /* Tools status is best-effort here. */ }
          }
        }
        if (panelEl()?.classList.contains("show")) renderYtDlpPanel();
      } catch (error) {
        if (run !== ytdlpInspectRun || location.href !== inspectedUrl || panelTarget !== target) return;
        // The extension reloaded, invalidating this script's runtime: the generic fallback cannot run either, so show the refresh state instead.
        if (isExtensionInvalidated(error)) {
          panelYtDlp = { error: EXTENSION_RELOADED_NOTE, needsRefresh: true };
        } else {
          // PR 2: keep the real failure text (e.g. the host's
          // yt-dlp error) instead of the generic string, so the
          // panel shows why the inspect failed and it stays.
          // X3: a connection failure maps to its cause message.
          panelYtDlp = { error: nativeConnectionMessage(error?.message || "Could not inspect this page.") };
          // Slice 6 fix (MINOR 1): a failed inspect is not the end —
          // try the GenericIE fallback before settling on the error.
          tryGenericInspect(target);
        }
        if (panelEl()?.classList.contains("show")) renderYtDlpPanel();
      }
    })();
  }

  // m1: while a download is starting (the async handshake with the
  // background), the panel's row Download buttons are disabled. A
  // second click in that window used to start a duplicate download.
  // The pill button is already disabled by the callers; the rows
  // need the same treatment. Only `.p-dl` row buttons are touched:
  // the Connect button and the tool-download buttons stay enabled.
  // Re-enabled when the start settles (see the finally blocks).
  function setPanelRowButtonsDisabled(disabled) {
    const panel = panelEl();
    if (!panel) return;
    for (const rowButton of panel.querySelectorAll(".p-dl")) rowButton.disabled = disabled;
  }

  async function startYtDlpDownload(variant, target) {
    if (!variant || !target || !button) return;
    // Slice 5: the panel stays open with live progress instead of
    // closing to a status toast. The start response carries the
    // native jobId; download.progress/complete/error events for that
    // jobId update the section (see the NATIVE_EVENT handler).
    panelDownloadJobId = null;
    panelDownloadSilentRechecks = 0;
    panelDownloadState = { label: qualityLabel(variant), percent: 0, phase: "preparing" };
    panelDownloadSource = location.href;
    progressSection();
    button.disabled = true;
    setPanelRowButtonsDisabled(true);
    try {
      // The engine's formatSelector already carries the fallback
      // chain (picked format / same height / best), the same chain
      // the popup uses, so a probed format that vanishes on the
      // download run degrades instead of failing. Older variants
      // without it fall back to the plain
      // representationId+audio build.
      const formatSelector = variant.formatSelector
        || (variant.audioRepresentationId
          ? variant.representationId + "+" + variant.audioRepresentationId
          : variant.representationId);
      const filename = panelYtDlp?.title ? panelYtDlp.title + ".mp4" : "video.mp4";
      // X7: background waits 30 s for the start call; 120 s
      // here because a first download may pair first (Allow
      // prompt in the app, up to 60 s).
      const result = await sendMessageTimeout({
        type: "YTDLP_DOWNLOAD",
        pageUrl: location.href,
        formatSelector,
        filename
      }, 120000);
      if (!result?.ok) throw new Error(result?.error || "Could not start the download.");
      // M3: the host accepted the download, so it is back.
      nativeDisconnected = false;
      nativeEverConnected = true;
      panelDownloadJobId = result.jobId || null;
      panelDownloadPath = result.path || "native";
      // 2b: arm the silence clock as soon as the job exists. Before
      // this, nothing re-armed the watchdog until the first progress
      // event or panel re-render, so a job that never reported
      // progress could sit on "Preparing download…" with the timer
      // never even armed, and the cap below could never fire.
      syncPanelDownloadWatchdog();
      if (!panelDownloadJobId) {
        // No jobId to track (older host): fall back to the toast.
        panelDownloadState = null;
        progressSection();
        showStatus(result.message || "Download added.");
      }
    } catch (error) {
      panelDownloadState = { label: qualityLabel(variant), phase: "error", text: nativeConnectionMessage(error?.message || String(error)) };
      if (isPanelOpen()) progressSection();
      else showStatus(nativeConnectionMessage(error?.message || String(error)));
    } finally {
      button.disabled = false;
      setPanelRowButtonsDisabled(false);
    }
  }

  function renderPanel() {
    const panel = panelEl();
    if (!panel || !panelPrimary) return;
    panelKind = "direct";
    // F4: a direct panel renders its row as the fresh state, so a
    // stored failure from an earlier open is old news here. Other
    // kinds clear fromNotice when an inspect succeeds; a direct
    // panel runs no inspect, so the row render clears it before
    // the progress section below is built. Only a failure is
    // cleared: a completed fallback outcome is a fact about the
    // past, not a stale error, so it stays (see F7).
    if (panelPrimary.kind === "Direct media" && panelDownloadState?.fromNotice && panelDownloadState.phase === "error") { panelDownloadState = null; panelDownloadJobId = null; panelDownloadSource = null; }
    panel.replaceChildren();
    // Slice 5: the video/page title at the top, the quality list as
    // the primary rows (best first, one Download per row), live
    // progress under the header, Connect at the bottom only while
    // disconnected (M3). Header + progress stay visible; only the
    // lists scroll, inside the panel, so the panel fits one
    // viewport. The layout matches
    // thunderload/extension/panel-mockup.html.
    panel.append(panelHead());
    progressSection();
    updatePanelLinkStatus();
    const scroll = document.createElement("div");
    scroll.className = "p-scroll";
    if (panelPrimary.kind === "DASH manifest" || panelPrimary.kind === "HLS playlist") {
      const list = document.createElement("div");
      list.className = "p-qualities";
      if (panelVariants === null) {
        const loading = document.createElement("div");
        loading.className = "p-empty";
        loading.textContent = "Checking qualities…";
        list.append(loading);
      } else if (!panelVariants.length) {
        // Slice 5 fix: this manifest WAS detected — a failed or
        // empty inspect is not "no media". Show the inspect error
        // (e.g. the login label for a gated manifest) and offer
        // "Download anyway": the old primary's fallback, starting
        // the detected stream directly. The download path inspects
        // again, and a failure there surfaces via the panel's error
        // event, which already shows the label.
        const empty = document.createElement("div");
        empty.className = "p-empty";
        empty.textContent = panelInspectError || "No downloadable qualities are exposed.";
        list.append(empty);
        // X4: the raw detail under the label.
        if (panelInspectDetail) {
          const detail = document.createElement("div");
          detail.className = "p-empty";
          detail.textContent = panelInspectDetail;
          list.append(detail);
        }
        // The reloaded note means this script's runtime is dead
        // until the page refreshes — "Download anyway" cannot go
        // through either, so it is not offered here (the Refresh
        // button at the bottom is, instead of the connect button).
        if (panelInspectError !== EXTENSION_RELOADED_NOTE) {
          const fallback = document.createElement("button");
          fallback.type = "button";
          fallback.className = "p-connect";
          fallback.textContent = "Download anyway";
          // An explicit "Download anyway" skips the re-inspect
          // (forceDirect): the user already saw the detected stream
          // fail inspection and chose to take it as-is. Any other
          // path still inspects first — a "Direct media" entry is
          // often one googlevideo DASH segment, not the video.
          fallback.addEventListener("click", () => startDownload({ ...panelPrimary, forceDirect: true }, panelTarget));
          list.append(fallback);
        }
      } else {
        for (const [index, variant] of panelVariants.entries()) list.append(variantRow(variant, panelTarget, index === 0));
      }
      scroll.append(list);
      // Slice 6: subtitle tracks ride on the first variant.
      const subs = subtitleSection(panelVariants, panelTarget);
      if (subs) scroll.append(subs);
    } else {
      // Direct media has no qualities to list — one row for the file
      // itself: its short name, its container, and a Download button.
      const list = document.createElement("div");
      list.className = "p-qualities";
      list.append(directRow(panelPrimary, panelTarget));
      scroll.append(list);
    }
    if (panelOthers.length) {
      const details = document.createElement("details");
      details.className = "p-other";
      const summary = document.createElement("summary");
      summary.textContent = "Other media on this page (" + panelOthers.length + ")";
      details.append(summary);
      const otherList = document.createElement("div");
      otherList.className = "p-other-list";
      for (const source of panelOthers) {
        const row = document.createElement("div");
        row.className = "p-row";
        const label = document.createElement("span");
        label.className = "p-label";
        label.textContent = otherLabel(source);
        label.title = otherFullName(source);
        const quality = document.createElement("span");
        quality.className = "p-q";
        quality.textContent = otherQuality(source);
        const download = document.createElement("button");
        download.type = "button";
        download.className = "p-dl";
        download.textContent = "Inspect";
        download.addEventListener("click", (event) => {
          event.preventDefault();
          event.stopPropagation();
          // Switching to another source re-opens the panel for it.
          openPanelFor(source, panelTarget, [panelPrimary, ...panelOthers.filter((item) => item !== source)]);
        });
        row.append(label, quality, download);
        otherList.append(row);
      }
      details.append(otherList);
      scroll.append(details);
    }
    if (scroll.childElementCount) panel.append(scroll);
    // The extension reloaded, so this panel's runtime is invalidated until the page refreshes: offer a refresh, not another connect that cannot go through (same branch as the yt-dlp panel's needsRefresh state).
    if (panelInspectError === EXTENSION_RELOADED_NOTE) {
      const refresh = document.createElement("button");
      refresh.type = "button";
      refresh.className = "p-connect";
      refresh.textContent = "Refresh page";
      refresh.addEventListener("click", () => location.reload());
      panel.append(refresh);
    } else if (panelNeedsConnect(panelInspectError)) {
      // Same stale-error pattern as the yt-dlp panel: a manifest
      // inspect that failed for lack of the connection leaves its
      // error text here, so a successful retry re-runs that inspect,
      // only when an inspect error is actually showing. M3: formats
      // listed, or a media failure, shows no button at all: the app
      // is connected, or connecting cannot fix the failure. The
      // retry re-proves the connection instead of keeping a button
      // that now means disconnected: a failed inspect re-runs, and
      // a healthy panel just re-renders (the retry already cleared
      // the disconnect flag).
      panel.append(connectButton(() => {
        if (panelInspectError && panelPrimary && panelTarget) inspectPanelVariants(panelPrimary, panelTarget);
        else if (panelPrimary) renderPanel();
      }, connectRetryLabel(panelInspectError, nativeDisconnected)));
    }
    appendInterceptNote(panel);
    status?.classList.remove("show");
    panel.classList.add("show");
    clearTimeout(autoHideTimer);
  }

  function openPanelFor(source, target, others) {
    void fetchPanelLinkStatus();
    panelPrimary = source;
    panelTarget = target;
    panelOthers = others || [];
    panelVariants = null;
    panelInspectError = null;
    panelInspectDetail = null;
    resetPanelDownloadStateFor(source.url);
    renderPanel();
    void showStoredDownloadError(source.url);
    if (source.kind === "Direct media") return;
    inspectPanelVariants(source, target);
  }

  async function inspectPanelVariants(source, target) {
    try {
      // X7: background waits 30 s for a native call; 45 s here.
      const result = await sendMessageTimeout({
        type: "INSPECT_MEDIA",
        url: source.url,
        pageUrl: location.href
      }, 45000);
      // The user may have switched sources while inspecting.
      if (panelPrimary !== source) return;
      const variants = (result?.variants || []).filter((item) => item?.downloadable && item?.url);
      if (!result?.ok || !variants.length) {
        // Slice 5 fix: the inspect failed (or returned no usable
        // qualities) for a manifest we DID detect. Keep the error
        // text so renderPanel can show it with the "Download
        // anyway" fallback instead of the generic empty text.
        // Do not re-open the panel if the user already closed it.
        panelVariants = [];
        panelInspectError = !result?.ok ? nativeConnectionMessage(result?.error || "Could not inspect this stream.") : null;
        panelInspectDetail = !result?.ok ? (result?.detail || null) : null;
        // M3: INSPECT_MEDIA is uncached, so any ok here is live
        // contact: the app is back even when the manifest exposes
        // no usable qualities. Clear the flag here too, mirroring
        // the other inspect paths.
        if (result?.ok) nativeDisconnected = false;
        if (result?.ok) nativeEverConnected = true;
        if (panelEl()?.classList.contains("show")) renderPanel();
        return;
      }
      panelInspectError = null;
      panelInspectDetail = null;
      variants.sort((a, b) => (b.height || 0) - (a.height || 0) || (b.bandwidth || 0) - (a.bandwidth || 0));
      panelVariants = variants;
      if (panelDownloadState?.fromNotice) { panelDownloadState = null; panelDownloadJobId = null; panelDownloadSource = null; }
      // M3: the inspect answered, so the app is back.
      nativeDisconnected = false;
      nativeEverConnected = true;
      if (panelEl()?.classList.contains("show")) renderPanel();
    } catch (error) {
      if (panelPrimary !== source) return;
      panelVariants = [];
      // The extension reloaded, invalidating this script's runtime: show the refresh state, not the raw "Extension context invalidated" text.
      panelInspectError = isExtensionInvalidated(error) ? EXTENSION_RELOADED_NOTE : nativeConnectionMessage(error?.message || "Could not inspect this stream.");
      panelInspectDetail = null;
      if (panelEl()?.classList.contains("show")) renderPanel();
    }
  }

  async function startDownload(source, target) {
    if (!source || !target || !button) return;
    // Slice 5: the panel stays open with live progress instead of
    // closing to a status toast (same shape as startYtDlpDownload).
    const label = source.selectedVariant
      ? qualityLabel(source.selectedVariant)
      : source.kind === "Direct media" ? otherLabel(source) : source.kind || "Download";
    panelDownloadJobId = null;
    panelDownloadSilentRechecks = 0;
    panelDownloadState = { label, percent: 0, phase: "preparing" };
    panelDownloadSource = source.url;
    progressSection();
    button.disabled = true;
    setPanelRowButtonsDisabled(true);
    try {
      // X7: quickDownloadMedia can run two 30 s calls back to
      // back (inspect, then start), and a first download may pair
      // before them (Allow prompt, up to 60 s), so 150 s here.
      const result = await sendMessageTimeout({
        type: "QUICK_DOWNLOAD_MEDIA",
        url: source.url,
        kind: source.kind,
        selectedVariant: source.selectedVariant || null,
        forceDirect: !!source.forceDirect,
        pageUrl: location.href,
        filename: target.getAttribute("data-filename") || ""
      }, 150000);
      if (!result?.ok) throw new Error(result?.error || "Could not start the download.");
      // M3: the host accepted the download, so it is back. The
      // browser fallback does not count: it runs exactly when the
      // app is not connected.
      if (!result.browserDownload) nativeDisconnected = false;
      if (!result.browserDownload) nativeEverConnected = true;
      panelDownloadJobId = result.jobId || null;
      panelDownloadPath = result.path || "native";
      // 2b: arm the silence clock as soon as the job exists (same
      // reason as in startYtDlpDownload: a job that never reports
      // progress must still reach the total-silence cap).
      syncPanelDownloadWatchdog();
      if (result.browserDownload) {
        // PR 2: standalone browser fallback. The desktop app is not
        // connected, so this direct file downloaded in the browser
        // instead of the engine. Keep the label in the panel like
        // any finished download state, so it stays visible.
        panelDownloadState = { label, percent: 100, phase: "complete", text: result.message || "Downloaded in the browser." };
        progressSection();
      } else if (!panelDownloadJobId) {
        // No jobId to track (older host): fall back to the toast.
        panelDownloadState = null;
        progressSection();
        showStatus(result.message || "Download added.");
      }
    } catch (error) {
      panelDownloadState = { label, phase: "error", text: nativeConnectionMessage(error?.message || String(error)) };
      if (isPanelOpen()) progressSection();
      else showStatus(nativeConnectionMessage(error?.message || String(error)));
    } finally {
      button.disabled = false;
      setPanelRowButtonsDisabled(false);
    }
  }

  function positionOverlay(video) {
    if (!buttonHost || !overlayRoot?.wrap || !video?.isConnected) return;
    const rect = anchorRectFor(video);
    if (rect.width < 64 || rect.height < 48 || rect.bottom < 0 || rect.top > innerHeight) {
      overlayRoot.wrap.style.display = "none";
      return;
    }
    const right = Math.min(innerWidth - 8, rect.right - 10);
    // Clamp inside the viewport and inside the visible player: the
    // pill never sits above the player top or below its bottom edge.
    const bottomLimit = Math.min(innerHeight - 48, rect.bottom - 40);
    const top = bottomLimit <= 8 ? 8 : Math.min(Math.max(8, rect.top + 10), bottomLimit);
    overlayRoot.wrap.style.display = "block";
    overlayRoot.wrap.style.left = "auto";
    overlayRoot.wrap.style.right = Math.max(8, innerWidth - right) + "px";
    overlayRoot.wrap.style.top = top + "px";
  }

  // PR 2: a parked <video> has a rect that does not match what the
  // user sees. YouTube parks the element off-screen (top -491px)
  // before playback, so anchoring the pill to the video rect puts
  // it at the top of the viewport, over the masthead. Anchor to the
  // visible player instead when the video rect is unusable: the
  // player box on YouTube, else the nearest visible ancestor.
  function visibleRect(element) {
    if (!element?.isConnected) return null;
    const rect = element.getBoundingClientRect();
    if (rect.width < 64 || rect.height < 48) return null;
    if (rect.bottom < 0 || rect.top > innerHeight) return null;
    return rect;
  }

  function anchorRectFor(video) {
    const videoRect = video.getBoundingClientRect();
    const parked = videoRect.top < 0 || videoRect.height === 0 || video.readyState === 0;
    if (!parked) return videoRect;
    const player = document.querySelector("#movie_player");
    const playerRect = player ? visibleRect(player) : null;
    if (playerRect) return playerRect;
    let ancestor = video.parentElement;
    while (ancestor) {
      const rect = visibleRect(ancestor);
      if (rect) return rect;
      ancestor = ancestor.parentElement;
    }
    return videoRect;
  }

  function isPanelOpen() {
    return !!panelEl()?.classList.contains("show");
  }
  // Slice 1b: the pill hides a few seconds after appearing and
  // reappears on cursor-over-video; the clock restarts on mouse
  // movement (show() and the pointermove handler both reschedule).
  // The pill never hides while the download panel is open.
  function scheduleAutoHide() {
    clearTimeout(autoHideTimer);
    autoHideTimer = setTimeout(() => {
      if (isPanelOpen()) return;
      if (overlayRoot?.wrap) overlayRoot.wrap.style.display = "none";
      activeVideo = null;
    }, PILL_AUTO_HIDE_MS);
  }

  function scheduleHide() {
    clearTimeout(hideTimer);
    hideTimer = setTimeout(() => {
      // A playing video keeps its button: the control is for the
      // video being watched, not only for the hovered one.
      if (activeVideo && !activeVideo.paused) return;
      // Slice 1b: never hide under an open panel.
      if (isPanelOpen()) return;
      if (overlayRoot?.wrap) overlayRoot.wrap.style.display = "none";
      activeVideo = null;
    }, 140);
  }

  function attachVideo(video, index) {
    if (video.dataset.thunderLoadAttached === "1") return;
    video.dataset.thunderLoadAttached = "1";
    const show = () => {
      const source = sourceFor(video);
      if (source) add(source.url, "Video " + (index + 1));
      activeVideo = video;
      ensureOverlay();
      clearTimeout(hideTimer);
      positionOverlay(video);
      scheduleAutoHide();
    };
    video.addEventListener("pointerenter", show, { passive: true });
    video.addEventListener("pointermove", () => {
      if (activeVideo === video) { positionOverlay(video); scheduleAutoHide(); }
      else if (video.matches(":hover")) show();
    }, { passive: true });
    video.addEventListener("loadedmetadata", () => {
      const source = sourceFor(video);
      if (source) add(source.url, "Video " + (index + 1));
    }, { passive: true });
    video.addEventListener("play", () => {
      const source = sourceFor(video);
      if (source) add(source.url, "Video " + (index + 1));
      // A playing video shows its button even before any hover.
      show();
    }, { passive: true });
    video.addEventListener("pause", () => {
      if (activeVideo === video) scheduleHide();
    }, { passive: true });
    video.addEventListener("pointerleave", scheduleHide, { passive: true });
    const source = sourceFor(video);
    if (source) add(source.url, "Video " + (index + 1));
  }

  function scan() {
    // Recompute truncation from the current DOM on every scan (R1):
    // a page that shrank below both caps must stop reporting truncated.
    // The recompute at the end uses the distinct URLs this scan saw,
    // not `found` (which is accumulative), so a repeat scan of an
    // unchanged overflowing page still reports truncated.
    truncated = false;
    truncatedNotified = false;
    currentScanUrls = new Set();
    let anchorsOverCap = false;
    const videos = Array.from(document.querySelectorAll("video"));
    videos.forEach(attachVideo);
    // Count video sources for this scan even when attachVideo
    // early-returns for already-attached videos (R1 follow-up):
    // add() dedups against `found`, so re-adding is free, and the
    // per-scan set is what the truncation recompute reads.
    videos.forEach((video, index) => {
      const source = sourceFor(video);
      if (source) add(source.url, "Video " + (index + 1));
    });
    // Audio elements expose their sources the same way videos do, but
    // get no hover overlay — their entries go straight to the popup.
    Array.from(document.querySelectorAll("audio")).forEach((audio, audioIndex) => {
      const urls = [
        audio.currentSrc,
        audio.src,
        ...Array.from(audio.querySelectorAll("source")).map((node) => node.src)
      ];
      urls.forEach((url) => {
        if (classify(url)) add(url, "Audio " + (audioIndex + 1));
      });
    });
    // Same-page media links: the grabber's main new source. Only the
    // first 500 anchors are read so a link-heavy page stays cheap; the
    // 100-item cap does the rest. A page with more than 500 anchors
    // counts as truncated too, so the popup says the list is partial.
    // data:/blob: links never classify.
    const links = Array.from(document.querySelectorAll("a[href]"));
    if (links.length > 500) anchorsOverCap = true;
    for (const link of links.slice(0, 500)) {
      const href = link.href;
      if (classify(href)) {
        let name = href;
        try { name = decodeURIComponent(new URL(href).pathname.split("/").pop() || href); } catch (_) {}
        add(href, "Link · " + name);
      }
    }
    // Include manifest and direct media resources for the extension popup.
    for (const entry of performance.getEntriesByType("resource").slice(-700)) {
      const kind = classify(entry.name);
      if (kind) add(entry.name, kind);
    }
    // Final word on truncation for this scan: more distinct media than
    // the cap, or more anchors than the anchor bound. A mid-scan notify
    // from add() may already have fired; the guard dedups it.
    truncated = currentScanUrls.size > MAX_FOUND || anchorsOverCap;
    currentScanUrls = null;
    if (truncated) notifyTruncated();
    if (activeVideo && !activeVideo.matches(":hover")) scheduleHide();
    return found.size;
  }

  function scheduleScan() {
    if (scanScheduled) return;
    scanScheduled = true;
    requestAnimationFrame(() => {
      scanScheduled = false;
      scan();
    });
  }

  api.runtime.onMessage.addListener((message, _sender, sendResponse) => {
    if (message?.type === "SCAN_NOW") {
      sendResponse({ ok: true, count: scan(), truncated });
      return false;
    }
    if (message?.type === "GET_SCANNED_MEDIA") {
      sendResponse({ sources: Array.from(found.values()), truncated });
      return false;
    }
    // X6: the host died (the background broadcasts this to every
    // tab on disconnect; runtime.sendMessage alone never reaches
    // content scripts). A download still in flight can never
    // report progress now, so clear it to a real error instead of
    // leaving "Preparing download…" on screen. A download that
    // already settled (complete/error) is untouched, and a tracked
    // job already got its download.error event just before this.
    if (message?.type === "LINK_STATUS_CHANGED") {
      if (message.status) {
        panelLinkStatus = message.status;
        panelLinkStatusAt = Date.now();
        if (message.status.state === "connected") {
          nativeDisconnected = false;
          nativeEverConnected = true;
        }
        // A download waiting on pairing says so in its progress
        // section instead of a bare "Preparing download…".
        if (message.status.state === "pairing" && panelDownloadState?.phase === "preparing") {
          panelDownloadState = { ...panelDownloadState, text: "Check the ThunderLoad app and tap Allow." };
          if (isPanelOpen()) progressSection();
        }
        if (isPanelOpen()) {
          updatePanelLinkStatus();
          // The Connect button's presence follows the status:
          // re-render the open panel so pairing-needed gains it
          // and connected loses it, without reopening.
          if (panelKind === "direct") renderPanel();
          else if (panelKind === "ytdlp") renderYtDlpPanel();
          else if (panelKind === "empty") renderEmptyPanel();
        }
      }
      return false;
    }
    if (message?.type === "NATIVE_DISCONNECTED") {
      // M3: the last connect note is no longer true. Clear it, or
      // the panel shows the stale note next to a failing inspect.
      lastConnectNote = "";
      nativeDisconnected = true;
      const liveNote = panelEl()?.querySelector(".p-note");
      if (liveNote) {
        liveNote.textContent = "";
        liveNote.classList.remove("show");
      }
      if (panelDownloadState && panelDownloadState.phase !== "complete" && panelDownloadState.phase !== "error") {
        panelDownloadState = { ...(panelDownloadState || { label: "Download" }), phase: "error", text: NATIVE_CONNECTION_MESSAGES.died };
        panelDownloadJobId = null;
        if (isPanelOpen()) progressSection();
      }
      // M3: re-render the open panel so it shows the disconnect
      // state (connect button, no stale note) instead of the healthy
      // layout the host's death just invalidated. An in-flight
      // inspect, if any, resolves with the disconnect error next
      // and re-renders again from that error.
      if (isPanelOpen()) {
        if (panelKind === "direct") renderPanel();
        else if (panelKind === "ytdlp") renderYtDlpPanel();
        else if (panelKind === "empty") renderEmptyPanel();
      }
      return false;
    }
    // Slice 3: tool-download progress forwarded by the background
    // (NATIVE_EVENT from the native host's ytdlp.tool_progress).
    // The line names the tool, per the FINAL requirement.
    if (message?.type === "NATIVE_EVENT" && message.event?.event === "ytdlp.tool_progress") {
      const tool = ytdlpDisplayName(message.event.tool === "deno" ? "deno" : "ytdlp");
      const percent = message.event.percent;
      ytdlpToolProgressText = tool + " download ho raha hai"
        + (typeof percent === "number" ? " — " + Math.round(percent) + "%" : "…");
      const live = panelEl()?.querySelector(".p-tool-progress");
      if (live) {
        live.textContent = ytdlpToolProgressText;
        live.classList.add("show");
      }
      return false;
    }
    // Slice 5: live in-panel progress for a download started from
    // this panel. The host reports download.progress/complete/error
    // with the native jobId; only the matching download updates
    // this panel, and only while it is open. A completed or failed
    // download stops tracking so a later download starts clean.
    if (message?.type === "NATIVE_EVENT" && panelDownloadJobId && message.event?.jobId === panelDownloadJobId) {
      const event = message.event;
      if (event.event === "download.progress" && event.progress) {
        const progress = event.progress;
        // 2b: real progress resets the silence count with the
        // silence clock, so a slow-but-alive download never
        // trips the total-silence cap.
        panelDownloadSilentRechecks = 0;
        panelDownloadState = {
          label: panelDownloadState?.label || "Download",
          percent: typeof progress.percent === "number" ? progress.percent : null,
          downloaded: typeof progress.downloaded === "number" ? progress.downloaded : null,
          total: typeof progress.total === "number" ? progress.total : null,
          speedBps: typeof progress.speedBps === "number" ? progress.speedBps : null,
          etaSecs: typeof progress.etaSecs === "number" ? progress.etaSecs : null,
          phase: "downloading"
        };
        if (isPanelOpen()) progressSection();
        // X6: a progress event resets the silence clock even with
        // the panel closed (progressSection above only runs open).
        syncPanelDownloadWatchdog();
      } else if (event.event === "download.paused") {
        panelDownloadState = { ...(panelDownloadState || { label: "Download" }), phase: "paused" };
        if (isPanelOpen()) progressSection();
        syncPanelDownloadWatchdog();
      } else if (event.event === "download.cancelled") {
        panelDownloadState = { ...(panelDownloadState || { label: "Download" }), phase: "error", text: "Download cancelled." };
        if (isPanelOpen()) progressSection();
        panelDownloadJobId = null;
        panelDownloadPath = null;
        syncPanelDownloadWatchdog();
      } else if (event.event === "download.complete") {
        panelDownloadState = { ...(panelDownloadState || { label: "Download" }), phase: "complete", percent: 100 };
        if (isPanelOpen()) progressSection();
        panelDownloadJobId = null;
        syncPanelDownloadWatchdog();
      } else if (event.event === "download.error") {
        // X4: the host's detail rides on the event beside the label.
        panelDownloadState = { ...(panelDownloadState || { label: "Download" }), phase: "error", text: (event.error || "Download failed.") + (event.detail ? " (" + event.detail + ")" : "") };
        if (isPanelOpen()) progressSection();
        panelDownloadJobId = null;
        syncPanelDownloadWatchdog();
      }
      return false;
    }
    return false;
  });

  const observer = new MutationObserver(scheduleScan);
  observer.observe(document.documentElement || document, {
    childList: true,
    subtree: true,
    attributes: true,
    attributeFilter: ["src"]
  });
  try {
    const resourceObserver = new PerformanceObserver((list) => {
      for (const entry of list.getEntries()) {
        const kind = classify(entry.name);
        if (kind) add(entry.name, kind);
      }
      const hovered = activeVideo || Array.from(document.querySelectorAll("video")).find((video) => video.matches(":hover"));
      if (hovered && !activeVideo) {
        const source = sourceFor(hovered);
        if (source) add(source.url, "Video");
        activeVideo = hovered;
        ensureOverlay();
        clearTimeout(hideTimer);
        positionOverlay(hovered);
        scheduleAutoHide();
      }
    });
    resourceObserver.observe({ type: "resource", buffered: true });
  } catch (_) {
    // Resource observation is optional; direct video URLs remain detectable.
  }
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") scheduleScan();
  });
  window.addEventListener("scroll", () => {
    if (activeVideo) positionOverlay(activeVideo);
  }, { passive: true });
  window.addEventListener("resize", () => {
    if (activeVideo) positionOverlay(activeVideo);
  }, { passive: true });
  // Slice 2: MAIN-world hook bridge. The hook (hook.js, world MAIN,
  // document_start) sees MediaSource/blob/fetch URLs the isolated
  // world cannot. Findings arrive via window.postMessage guarded by
  // a per-page random token the hook announces in a HELLO handshake.
  // The token is NOT a secret from the page (page scripts can read
  // postMessage traffic) — it stops accidental collisions and casual
  // spoofing. Every finding is re-validated here (source + token +
  // payload shape + this world's own classifier), and segments never
  // become sources.
  let hookToken = null;
  let hookHelloReceived = false;
  // Slice 3 MINOR (a): the HELLO must echo the nonce of the latest
  // PING. The first HELLO no longer wins unconditionally — a hostile
  // page that answers the first PING before the real hook is undone
  // by the next re-PING, when the real hook echoes the fresh nonce
  // and the bridge re-latches. This cannot authenticate the hook
  // (postMessage traffic is readable by the page), so it bounds the
  // denial-of-service to a page that actively races every re-PING;
  // findings are still re-classified here and downloads still go
  // through the native host's inspect, so a spoofed finding can only
  // plant a fake list entry, never a download.
  let hookNonce = null;
  function newHookNonce() {
    return (globalThis.crypto && typeof globalThis.crypto.randomUUID === "function")
      ? globalThis.crypto.randomUUID()
      : "tl-n-" + Math.random().toString(36).slice(2) + Date.now().toString(36);
  }
  // Evidence-only state for blob: players (never a source list):
  // blob URL -> { mediaSourceId, mimeTypes, duration, segments,
  // bytes }. It proves a blob player exists and is streaming; the
  // downloadable media itself still comes through add(), from the
  // manifest URLs the hook reports alongside.
  const blobMedia = new Map();
  const BLOB_MEDIA_MAX = 20;
  function hookPost(type) {
    try {
      if (type === "THUNDERLOAD_HOOK_PING") {
        hookNonce = newHookNonce();
        window.postMessage({ __thunderLoadHook: true, type, nonce: hookNonce }, "*");
      } else {
        window.postMessage({ __thunderLoadHook: true, type }, "*");
      }
    } catch (_) {}
  }
  function handleHookMessage(event) {
    try {
      if (event.source !== window) return;
      const data = event.data;
      if (!data || data.__thunderLoadHook !== true) return;
      if (data.type === "THUNDERLOAD_HOOK_HELLO") {
        if (typeof data.token !== "string" || !data.token) return;
        if (data.nonce !== hookNonce) return;
        hookToken = data.token;
        hookHelloReceived = true;
        return;
      }
      if (!hookHelloReceived || data.token !== hookToken) return;
      if (data.type === "THUNDERLOAD_HOOK_FINDING") {
        if (typeof data.url !== "string") return;
        // Re-classify in the isolated world: the hook's kind is only
        // accepted if this world's own classifier agrees — segments
        // and YouTube service URLs can never become sources this way.
        const kind = classify(data.url);
        if (!kind) return;
        add(data.url, kind);
        return;
      }
      if (data.type === "THUNDERLOAD_HOOK_BLOB") {
        if (typeof data.blobUrl !== "string" || !/^blob:/i.test(data.blobUrl)) return;
        if (blobMedia.size >= BLOB_MEDIA_MAX && !blobMedia.has(data.blobUrl)) return;
        blobMedia.set(data.blobUrl, {
          mediaSourceId: typeof data.mediaSourceId === "number" ? data.mediaSourceId : null,
          mimeTypes: Array.isArray(data.mimeTypes) ? data.mimeTypes.filter((m) => typeof m === "string") : [],
          duration: Number.isFinite(data.duration) ? data.duration : null,
          segments: 0,
          bytes: 0
        });
        // A blob player just started: the manifest likely arrived
        // alongside, so rescan now instead of waiting for the next
        // observer tick.
        scheduleScan();
        return;
      }
      if (data.type === "THUNDERLOAD_HOOK_MSE") {
        if (typeof data.mediaSourceId !== "number") return;
        for (const info of blobMedia.values()) {
          if (info.mediaSourceId === data.mediaSourceId) {
            if (Number.isFinite(data.segments)) info.segments = data.segments;
            if (Number.isFinite(data.bytes)) info.bytes = data.bytes;
            if (Array.isArray(data.mimeTypes)) {
              info.mimeTypes = data.mimeTypes.filter((m) => typeof m === "string");
            }
            if (Number.isFinite(data.duration)) info.duration = data.duration;
          }
        }
        return;
      }
    } catch (_) { /* A malformed hook message is ignored. */ }
  }
  window.addEventListener("message", handleHookMessage);
  // Ping the hook for its token; one retry covers a late hook
  // install, and a 30 s re-PING re-latches on the real hook's HELLO
  // if a hostile page ever won the first race (Slice 3 MINOR (a)).
  // Without a HELLO the bridge stays silent and detection degrades
  // to the DOM scan + webRequest paths.
  hookPost("THUNDERLOAD_HOOK_PING");
  setTimeout(() => { if (!hookHelloReceived) hookPost("THUNDERLOAD_HOOK_PING"); }, 1000);
  setInterval(() => { hookPost("THUNDERLOAD_HOOK_PING"); }, 30000);

  scan();
})();