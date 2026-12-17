# ThunderLoad Privacy Policy

**Last updated:** 19 November 2026

ThunderLoad processes all browsing, media detection, session handoff, and download data **100% locally on your device**. ThunderLoad operates no remote backend, telemetry, analytics, or advertising servers.

## Browser Extension

### Permissions & What They Access
- **Host access (`<all_urls>`) & automatic scripts (`content.js`, `hook.js`):** To provide automatic IDM-style media detection without requiring manual per-site activation, the extension injects `content.js` (isolated world, `document_idle`) and `hook.js` (`MAIN` world, `document_start`) across frames to observe video/audio elements, MediaSource/fetch/XHR media URLs, and resource timing entries. Observation is read-only and feeds your local download list only.
- **Network observation (`webRequest`, and `webRequestBlocking` on Firefox):** The background worker observes media network requests to detect streams (HLS, DASH, direct media) that DOM scanning alone cannot see. On Firefox only, `webRequestBlocking` is used to optionally intercept direct-media navigations and hand them to the local desktop engine. Nothing is redirected to external servers.
- **Local storage (`storage` / `chrome.storage.local`):** Used strictly on-device to persist per-tab detected media state across service-worker restarts, your extension preferences (such as the download-interception toggle), and the local pending-intercept retry queue (`thunderload.interceptQueue.v1`). Per-tab entries are cleared when tabs close.
- **Cookies (`cookies`):** Used exclusively when you initiate a media inspection or download that requires your browser's authenticated session. Cookies matching the target media origin are read locally and handed off solely to your paired ThunderLoad desktop app over the local ThunderLink connection (127.0.0.1, token-authenticated) so authenticated media can be fetched on your behalf. Cookies are origin-validated, never logged, and never transmitted to any third-party or ThunderLoad server.
- **Downloads (`downloads`):** Used for direct browser-handled downloads (such as single-file subtitle tracks) and optional browser-download interception.
- **Active tab (`activeTab`):** When you invoke the extension (toolbar button, keyboard shortcut, or right-click menu item), it identifies the tab you are on so it can scan that page for media or hand a link to the desktop app. Only the tab needed for the action you just took is looked up; nothing about the tab is sent anywhere.
- **On-demand script injection (`scripting`):** When you ask for a fresh scan of the current page (keyboard shortcut or toolbar action), the background worker injects `content.js` into that tab on demand so the scan runs immediately instead of waiting for a page reload. It runs the same local detection code already injected automatically at page load; nothing is sent anywhere.
- **Right-click menu (`contextMenus`):** Adds one item, "Download link with ThunderLoad", to the right-click menu on links. Choosing it hands that link's URL to the local desktop app (or falls back to a browser download if the desktop app is not installed). The menu item reads only the link you right-clicked.
- **Wake-up timer (`alarms`):** The background worker sets a 30-second timer that retries handing off intercepted downloads to the local desktop app when it was not ready the first time (the pending-intercept retry queue in local storage). The timer fires only to retry those local handoffs; it collects nothing.
- **Local desktop connection (ThunderLink):** The extension connects to the ThunderLoad desktop app on 127.0.0.1:47823 only after you pair the browser with one Allow click in the app; the pairing token is stored in the extension and only its SHA-256 hash is kept by the app. Media inspection, HLS/DASH/yt-dlp transfers, live recording and subtitle downloads run in the desktop app. The desktop app or the extension can also download the yt-dlp and Deno executables on demand from GitHub Releases (yt-dlp 2026.10.26, Deno 2.9.8) — only when you click the Download button for that tool. A first install is SHA256-verified against a pinned hash before it is used. Updating yt-dlp downloads and installs the latest release unpinned, via `yt-dlp -U`, after asking for confirmation; the new binary's own hash is then recorded and used as tamper-evidence on later launches, not as a pinned-release guarantee.

### Local Job State
- Browser-started transfers run in the desktop app and are recorded in its durable job database (`jobs.json` in the app-data directory, owner-only `0o600` permissions on Unix).
- Any temporary session/cookie data stored for an active resumable transfer is kept in the job record while the job is `Interrupted` or `Paused`, so it can still be resumed, and is **automatically scrubbed** when the job reaches `Completed`, `Failed`, or `Cancelled`. It is never returned to the app's frontend and never logged.
- Local desktop settings (`ffmpeg.path`, `speed-limit.bytes`) are stored in the desktop application's local configuration directory.
- Scheduled downloads on Windows create a per-job Task Scheduler entry (`ThunderLoad-<job-id>`) and a small local launcher script in the application configuration directory, both removed when the job starts or is cancelled.

## Desktop Application
The desktop application downloads URLs you submit and saves files to your local ThunderLoad download folder. Resumable HTTP jobs store partial checkpoints beside the destination using a `.thunderload.part` suffix; checkpoints are deleted on completion or cancellation and retained on pause or network interruption to support resume. Queue history is stored locally on your device. No account, cloud sync, or telemetry is included.

**Clipboard watcher (off by default):** If you turn it on in Settings, the desktop app reads the clipboard text every 2 seconds, but only while the app window is focused. It looks only for http(s) links to media files or video pages; when it finds a new one it opens the LinkGrabber dialog so you can choose what to do — nothing downloads on its own, and the clipboard text is never stored or sent anywhere. The watcher is off unless you enable it.

## Third-Party Websites
When you inspect or download a URL, your browser or the local ThunderLoad application makes ordinary network requests directly to the destination website hosting that media. That website's own terms and privacy policy govern those requests.

## Data Retention
- Per-tab extension detections are removed from `chrome.storage.local` when the tab is closed.
- Temporary HLS/DASH segment work directories are removed after assembly or cancellation.
- Session credentials in a job record are scrubbed when the job reaches `Completed`, `Failed`, or `Cancelled`.
- Job history records remain in the desktop job database until removed from the queue or deleted by you.
- Downloaded files remain on your device until you delete them.

## Contact & Support
For privacy questions, support requests, or data-handling inquiries, open an issue or review the project documentation in the official ThunderLoad repository.
