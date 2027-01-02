//! ThunderLink: the local connection engine between the browser
//! extension and the desktop app.
//!
//! The desktop app runs this server bound to 127.0.0.1 only. The
//! extension talks to it directly over HTTP and WebSocket, so there
//! is no per-browser registry manifest and no extension ID to copy:
//! an unpacked extension in any Chromium browser or Firefox
//! connects the same way.
//!
//! Pairing is one click: the first time an extension asks to pair,
//! the desktop app shows an Allow prompt. The browser name in that
//! prompt is self-asserted by the caller, so the prompt also shows
//! the extension id from the Origin header when one was sent, and
//! says the identity is unverified when none was. Allow issues a
//! random token that the extension stores and presents as
//! `Authorization: Bearer <token>` on every later call. Tokens are
//! stored only as SHA-256 hashes in the app data directory, one per
//! paired extension origin, and can be revoked from Settings. A
//! caller with no Origin gets its own entry: pairing again under
//! the same name from a different origin never kills the token an
//! earlier pairing issued. Entries paired before origin binding
//! existed are marked legacy on load, distinct from no-Origin
//! entries, so the two are never confused for each other.
//!
//! Security boundaries, in order:
//! - The listener binds 127.0.0.1 only, never a routable interface.
//! - The Host header must name this machine (127.0.0.1 or localhost),
//!   which defeats DNS rebinding from a website.
//! - A web Origin (http:// or https://) is rejected outright on
//!   every endpoint. Only extension origins (chrome-extension://,
//!   moz-extension://, safari-web-extension://) or no Origin at all
//!   are accepted, and no CORS headers are ever sent, so a website
//!   cannot read responses even if it can reach the port.
//! - Everything except GET /v1/health, POST /v1/pair and
//!   POST /v1/challenge needs a valid pairing token. The token is
//!   never accepted in a URL
//!   query string. The WebSocket event stream authenticates with a
//!   first message after connect, because a browser WebSocket
//!   cannot set an Authorization header.
//! - Pairing prompts are rate limited: one pending prompt at a
//!   time, and a cooldown after a deny or timeout, so a local
//!   process cannot spam Allow dialogs.
//! - The app proves it is the app the extension paired with. It
//!   holds a persistent identity secret beside the token store
//!   and hands each pairing a proof key derived from it; the
//!   extension pins that key and, before sending any token or
//!   session cookies, asks POST /v1/challenge to answer a fresh
//!   nonce with an HMAC under the pinned key. A program squatting
//!   on the port cannot answer, so it never receives either. The
//!   first pairing itself is trust on first use: whatever answers
//!   the pair call that day is what gets pinned, and only the
//!   Allow prompt in the real app guards that moment.
//!
//! The server itself owns no download logic. The desktop crate
//! supplies a `LinkHost` that executes inspect, download and job
//! control through the same machinery the desktop UI uses, so a
//! browser-started job is a normal desktop job with live progress.
//! Job events flow back through `LinkHandle::publish_event` and are
//! streamed to every authenticated /v1/events subscriber.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::Message;

use crate::jobstore::now_ms;

/// Fixed port the extension knocks on. One fixed port, no silent
/// fallback: if another program holds it, startup fails loudly and
/// Settings shows the error instead of the extension hunting across
/// ports and finding some other service. 47823 is an uncommon high
/// port with no well-known service on it.
pub const LINK_PORT: u16 = 47823;

/// Wire protocol version reported by GET /v1/health so a future
/// extension can tell whether the running app speaks its language.
pub const LINK_PROTOCOL_VERSION: u32 = 1;

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);
const WS_AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const WS_HEARTBEAT: Duration = Duration::from_secs(25);
const EVENT_CHANNEL_CAPACITY: usize = 512;
const MAX_CONNECTIONS: usize = 64;
/// After an Allow, a second browser may pair almost immediately.
const PAIR_COOLDOWN_AFTER_ALLOW: Duration = Duration::from_secs(2);
/// After a Deny or a timeout the prompt stays quiet for a while, so
/// a local process cannot wear the user down with repeated dialogs.
const PAIR_COOLDOWN_AFTER_DENY: Duration = Duration::from_secs(30);

/// What the extension sends when it asks to pair, plus the
/// extension id the server read from the Origin header. The
/// browser name is self-asserted: any local program can claim to
/// be "Chrome", so it is length capped and stripped of control
/// and text-direction characters before it reaches the desktop
/// UI, and the prompt shows it beside the origin id instead of
/// presenting it as verified. The origin id never comes from the
/// request body, only from the header the browser set.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairingRequest {
    pub browser: String,
    #[serde(default)]
    pub extension_version: String,
    #[serde(skip)]
    pub origin_id: Option<String>,
}

/// Inspect request: kind "video" lists adaptive variants for a
/// media URL, kind "ytdlp" lists yt-dlp formats for a page URL.
/// The session bundle (browser cookies) is passed through
/// untouched; the host validates it against the URL. It is never
/// logged.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectRequest {
    pub kind: String,
    pub url: String,
    #[serde(default)]
    pub referer: Option<String>,
    #[serde(default)]
    pub generic: bool,
    #[serde(default)]
    pub session: Option<Value>,
}

impl std::fmt::Debug for InspectRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InspectRequest")
            .field("kind", &self.kind)
            .field("url", &self.url)
            .field("session", &self.session.as_ref().map(|_| "[redacted]"))
            .finish_non_exhaustive()
    }
}

/// Download request, mirroring what the extension sends today.
/// kind is "direct" (a plain file), "hls" or "dash" (an adaptive
/// variant picked from inspect) or "ytdlp" (a page plus a format
/// selector chain). For ytdlp the page address may arrive as
/// pageUrl or url; pageUrl wins when both are present. The session
/// bundle is passed through untouched and never logged.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadRequest {
    pub kind: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub page_url: Option<String>,
    #[serde(default)]
    pub format_selector: Option<String>,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub referer: Option<String>,
    #[serde(default)]
    pub representation_id: Option<String>,
    #[serde(default)]
    pub audio_representation_id: Option<String>,
    #[serde(default)]
    pub connections: Option<usize>,
    /// HLS master playlist URL when `url` is the picked variant's
    /// media playlist. The host resolves the master with the
    /// selection so the picked audio rendition is kept.
    #[serde(default)]
    pub master_url: Option<String>,
    /// Live HLS recording. Only valid for kind "hls": the engine
    /// polls the live playlist and appends segments as they arrive.
    #[serde(default)]
    pub live: bool,
    #[serde(default)]
    pub session: Option<Value>,
}

/// HLS subtitle playlist download: a one-shot that assembles the
/// subtitle segments into one .vtt file and returns its path.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubtitlesRequest {
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub playlist_url: Option<String>,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub referer: Option<String>,
    #[serde(default)]
    pub session: Option<Value>,
}

impl SubtitlesRequest {
    pub fn target_url(&self) -> &str {
        match self.playlist_url.as_deref() {
            Some(playlist) if !playlist.trim().is_empty() => playlist,
            _ => &self.url,
        }
    }
}

impl std::fmt::Debug for SubtitlesRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubtitlesRequest")
            .field("url", &self.target_url())
            .field("session", &self.session.as_ref().map(|_| "[redacted]"))
            .finish_non_exhaustive()
    }
}

/// One yt-dlp tool action. `tool` is the wire id ("ytdlp" or
/// "deno") for ensure; the status and update actions ignore it.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolRequest {
    #[serde(default)]
    pub tool: String,
}

/// A host failure in the shape the extension renders: `error` is
/// the plain label, `detail` (when present) is the raw underlying
/// cause capped by the engine, and `tools_missing` names the
/// yt-dlp tools the user still has to download, when that is the
/// cause. Mirrors the error shape the extension already handles.
#[derive(Debug, Clone, Default)]
pub struct LinkError {
    pub error: String,
    pub detail: Option<String>,
    pub tools_missing: Vec<String>,
}

impl LinkError {
    pub fn new(error: impl Into<String>) -> Self {
        Self { error: error.into(), detail: None, tools_missing: Vec::new() }
    }

    /// One engine failure in this shape: the plain label, the raw
    /// cause in detail, and the missing tool names when a yt-dlp
    /// tool still has to be downloaded.
    pub fn from_engine_error(error: &anyhow::Error) -> Self {
        Self {
            error: crate::session::error_text(error),
            detail: crate::session::error_detail(error),
            tools_missing: error
                .downcast_ref::<crate::ytdlp::ToolsMissing>()
                .map(|missing| {
                    missing.tools.iter().map(|tool| tool.id().to_string()).collect()
                })
                .unwrap_or_default(),
        }
    }
}

impl From<String> for LinkError {
    fn from(error: String) -> Self {
        Self::new(error)
    }
}

impl From<&str> for LinkError {
    fn from(error: &str) -> Self {
        Self::new(error)
    }
}

impl DownloadRequest {
    /// The address the download actually targets: the page URL for
    /// a yt-dlp download when the caller sent one, else the URL.
    pub fn target_url(&self) -> &str {
        match self.page_url.as_deref() {
            Some(page) if !page.trim().is_empty() => page,
            _ => &self.url,
        }
    }
}

impl std::fmt::Debug for DownloadRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DownloadRequest")
            .field("kind", &self.kind)
            .field("url", &self.url)
            .field("session", &self.session.as_ref().map(|_| "[redacted]"))
            .finish_non_exhaustive()
    }
}

/// Job control actions the extension can ask for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobAction {
    Pause,
    Cancel,
    Resume,
}

impl JobAction {
    fn from_segment(segment: &str) -> Option<Self> {
        match segment {
            "pause" => Some(JobAction::Pause),
            "cancel" => Some(JobAction::Cancel),
            "resume" => Some(JobAction::Resume),
            _ => None,
        }
    }
}

pub type LinkFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The desktop side of the link. The server calls these after
/// authentication and request validation; implementations execute
/// through the desktop's own download machinery so browser-started
/// jobs appear in the app like any other job.
pub trait LinkHost: Send + Sync {
    /// Show the Allow prompt for one pairing request. Resolves
    /// true on Allow, false on Deny. The server applies its own
    /// timeout and drops this future when it fires, so an
    /// implementation should clean its prompt up on drop.
    fn approve_pairing(&self, request: PairingRequest) -> LinkFuture<'_, bool>;
    /// Run an inspect and return the JSON payload the extension
    /// expects (variants, and title/generic for yt-dlp).
    fn inspect(&self, request: InspectRequest) -> LinkFuture<'_, Result<Value, LinkError>>;
    /// Start a download and return its job id.
    fn start_download(&self, request: DownloadRequest) -> LinkFuture<'_, Result<String, LinkError>>;
    /// Download one HLS subtitle playlist; returns the saved path.
    fn download_subtitles(&self, request: SubtitlesRequest) -> LinkFuture<'_, Result<String, LinkError>>;
    /// yt-dlp and Deno presence, as { ytdlp, deno, toolsDir }.
    fn tools_status(&self) -> LinkFuture<'_, Result<Value, LinkError>>;
    /// Download one missing tool on demand; returns its path.
    /// Progress streams as ytdlp-tool-progress events.
    fn ensure_tool(&self, request: ToolRequest) -> LinkFuture<'_, Result<Value, LinkError>>;
    /// Update yt-dlp to the latest release; returns { message }.
    fn check_tool_update(&self) -> LinkFuture<'_, Result<Value, LinkError>>;
    /// Current jobs as a JSON array, session material stripped.
    fn list_jobs(&self) -> LinkFuture<'_, Value>;
    /// Pause, cancel or resume one job.
    fn control_job(&self, job_id: String, action: JobAction) -> LinkFuture<'_, Result<(), LinkError>>;
}

/// Server configuration. Port 0 asks the OS for a free port and
/// exists for tests; production always passes LINK_PORT so the
/// extension knows where to knock.
#[derive(Debug, Clone)]
pub struct LinkServerConfig {
    pub port: u16,
    pub token_store_path: PathBuf,
    pub app_version: String,
    pub pair_timeout: Duration,
}

impl LinkServerConfig {
    pub fn new(token_store_path: PathBuf, app_version: String) -> Self {
        Self {
            port: LINK_PORT,
            token_store_path,
            app_version,
            pair_timeout: Duration::from_secs(60),
        }
    }
}

/// One paired browser as Settings shows it. Never carries the
/// token or its hash.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PairedBrowserView {
    pub id: String,
    pub browser: String,
    pub extension_version: String,
    /// Extension id from the pairing Origin header, when one was
    /// sent. None means the pairing identity is unverified.
    pub origin_id: Option<String>,
    /// Paired before origin binding existed, so no extension id
    /// was ever recorded for it. Distinct from a caller that
    /// paired with no Origin after binding existed.
    pub legacy: bool,
    pub paired_at_ms: u64,
    pub last_seen_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PairedBrowser {
    id: String,
    browser: String,
    extension_version: String,
    /// Extension id from the pairing Origin header. Legacy
    /// entries and callers that sent no Origin both carry None;
    /// the legacy flag below is what tells them apart.
    #[serde(default)]
    origin_id: Option<String>,
    /// True only for entries paired before origin binding
    /// existed. Files written back then have no such field, so
    /// the serde default reads a missing field as legacy, and
    /// every entry issued since carries an explicit false. A
    /// no-Origin entry is therefore never mistaken for a legacy
    /// one, or the other way round.
    #[serde(default = "legacy_by_default")]
    legacy: bool,
    /// Hex SHA-256 of the token. The raw token exists only in the
    /// extension's storage and in the one pairing response.
    token_hash: String,
    paired_at_ms: u64,
    last_seen_ms: u64,
}

fn legacy_by_default() -> bool {
    true
}

impl PairedBrowser {
    /// A pre-origin-binding entry. The origin check matters for
    /// stores written while binding existed but this marker did
    /// not: those origin-bound entries load with the default
    /// true, yet they are bound, not legacy.
    fn is_legacy(&self) -> bool {
        self.legacy && self.origin_id.is_none()
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct TokenStoreFile {
    #[serde(default)]
    browsers: Vec<PairedBrowser>,
}

/// Paired-browser tokens, persisted as JSON in the app data
/// directory. Writes are atomic (temp file plus rename) so a crash
/// mid-write cannot corrupt the store and unpair every browser.
struct TokenStore {
    path: PathBuf,
    browsers: Vec<PairedBrowser>,
    last_persisted_touch_ms: u64,
}

impl TokenStore {
    fn load(path: PathBuf) -> Self {
        let browsers = match std::fs::read_to_string(&path) {
            Ok(text) => match serde_json::from_str::<TokenStoreFile>(&text) {
                Ok(file) => file.browsers,
                Err(error) => {
                    eprintln!(
                        "ThunderLoad link server: paired-browser store {} is unreadable ({error}); starting with no paired browsers",
                        path.display()
                    );
                    Vec::new()
                }
            },
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => {
                eprintln!(
                    "ThunderLoad link server: paired-browser store {} could not be read ({error}); starting with no paired browsers",
                    path.display()
                );
                Vec::new()
            }
        };
        Self { path, browsers, last_persisted_touch_ms: 0 }
    }

    fn persist(&self) -> io::Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = TokenStoreFile { browsers: self.browsers.clone() };
        let text = serde_json::to_string_pretty(&file)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let temporary = self.path.with_extension("json.tmp");
        std::fs::write(&temporary, text)?;
        std::fs::rename(&temporary, &self.path)
    }

    /// Issue a token for a freshly approved pairing. The raw token
    /// is returned once, here; only its hash is kept.
    fn issue(
        &mut self,
        browser: &str,
        extension_version: &str,
        origin_id: Option<&str>,
    ) -> io::Result<(String, String)> {
        let token = new_token();
        let id = uuid::Uuid::new_v4().to_string();
        let now = now_ms();
        // An entry is bound to the extension origin that paired
        // it, never to the self-asserted label. Re-pairing from
        // the same origin replaces that origin's entry and kills
        // its old token. The same label from a different origin
        // gets its own entry, so an unrelated extension or local
        // program claiming to be "Chrome" cannot silently unpair
        // the real browser. A caller with no Origin replaces only
        // an earlier no-Origin entry under the same label, never
        // a legacy entry: it has proven nothing about who it is,
        // so it must not kill a pairing from before binding.
        //
        // An origin pairing does retire a legacy entry under the
        // same label. It cannot prove it is the same browser the
        // legacy entry came from, but the user just tapped Allow
        // for this origin under this label, and the alternative
        // is worse: the legacy token, issued when any local
        // caller could claim the label, would stay valid
        // indefinitely beside the bound entry, with nothing ever
        // prompting its holder to re-pair. A legacy entry under
        // a different label is untouched, and a browser whose
        // legacy token dies this way simply pairs again.
        let previous = self.browsers.clone();
        self.browsers.retain(|entry| match origin_id {
            Some(origin) => {
                entry.origin_id.as_deref() != Some(origin)
                    && !(entry.is_legacy() && entry.browser == browser)
            }
            None => {
                !(entry.origin_id.is_none() && !entry.is_legacy() && entry.browser == browser)
            }
        });
        self.browsers.push(PairedBrowser {
            id: id.clone(),
            browser: browser.to_string(),
            extension_version: extension_version.to_string(),
            origin_id: origin_id.map(str::to_string),
            legacy: false,
            token_hash: hash_token(&token),
            paired_at_ms: now,
            last_seen_ms: now,
        });
        if let Err(error) = self.persist() {
            self.browsers = previous;
            return Err(error);
        }
        Ok((id, token))
    }

    /// Resolve a presented token to its browser id. Every stored
    /// hash is compared in constant time and the scan never exits
    /// early, so response timing does not reveal which entry (if
    /// any) matched.
    fn verify(&self, presented: &str) -> Option<String> {
        if presented.is_empty() || presented.len() > 256 {
            return None;
        }
        let presented_hash = hash_token(presented);
        let mut matched: Option<String> = None;
        for entry in &self.browsers {
            if constant_time_eq(presented_hash.as_bytes(), entry.token_hash.as_bytes()) {
                matched = Some(entry.id.clone());
            }
        }
        matched
    }

    fn touch(&mut self, id: &str) {
        let now = now_ms();
        if let Some(entry) = self.browsers.iter_mut().find(|entry| entry.id == id) {
            entry.last_seen_ms = now;
        }
        // Persist at most once a minute: last-seen is display
        // metadata, not worth a disk write per request.
        if now.saturating_sub(self.last_persisted_touch_ms) >= 60_000 {
            self.last_persisted_touch_ms = now;
            let _ = self.persist();
        }
    }

    fn contains(&self, id: &str) -> bool {
        self.browsers.iter().any(|entry| entry.id == id)
    }

    fn revoke(&mut self, id: &str) -> io::Result<bool> {
        let previous = self.browsers.clone();
        self.browsers.retain(|entry| entry.id != id);
        if self.browsers.len() == previous.len() {
            return Ok(false);
        }
        if let Err(error) = self.persist() {
            // Never report a removal that a restart would undo.
            self.browsers = previous;
            return Err(error);
        }
        Ok(true)
    }

    fn views(&self) -> Vec<PairedBrowserView> {
        self.browsers
            .iter()
            .map(|entry| PairedBrowserView {
                id: entry.id.clone(),
                browser: entry.browser.clone(),
                extension_version: entry.extension_version.clone(),
                origin_id: entry.origin_id.clone(),
                legacy: entry.is_legacy(),
                paired_at_ms: entry.paired_at_ms,
                last_seen_ms: entry.last_seen_ms,
            })
            .collect()
    }
}

/// 64 hex characters from two v4 UUIDs. UUID v4 randomness comes
/// from the OS CSPRNG (getrandom), so the token carries about 244
/// bits of entropy without a new dependency.
fn new_token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

fn hash_token(token: &str) -> String {
    hex_encode(&Sha256::digest(token.as_bytes()))
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

fn hex_decode_32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0u8; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}

/// HMAC-SHA256 (RFC 2104) over the sha2 crate the engine already
/// carries, so server proofs need no new dependency.
fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|byte| byte ^ 0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(block.map(|byte| byte ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ServerIdentityFile {
    secret_hash: String,
}

/// The app's persistent identity key, generated once and kept in
/// link-server-identity.json beside the token store. Like the
/// token store it holds a SHA-256 hash, never the generated
/// secret itself; the digest is the key every pairing proof key
/// is derived from, so the file is key material and is written
/// owner-only where the platform supports it. A missing file is
/// a first run and mints a fresh identity. A corrupt file is an
/// error, never a silent re-mint: quietly changing identity
/// would leave every paired extension unable to verify the app
/// with no sign of why.
fn load_server_identity(token_store_path: &std::path::Path) -> io::Result<[u8; 32]> {
    let path = token_store_path.with_file_name("link-server-identity.json");
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let file: ServerIdentityFile = serde_json::from_str(&text).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("server identity file {} is unreadable: {error}", path.display()),
                )
            })?;
            hex_decode_32(&file.secret_hash).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("server identity file {} is corrupt", path.display()),
                )
            })
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let identity: [u8; 32] = Sha256::digest(new_token().as_bytes()).into();
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let file = ServerIdentityFile { secret_hash: hex_encode(&identity) };
            let text = serde_json::to_string_pretty(&file)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            let temporary = path.with_extension("json.tmp");
            {
                use std::io::Write;
                let mut out = std::fs::File::create(&temporary)?;
                out.write_all(text.as_bytes())?;
                // The identity must survive a crash right after
                // pairing, or the extension pins a key the app
                // forgets. Sync before the rename.
                out.sync_all()?;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(
                    &temporary,
                    std::fs::Permissions::from_mode(0o600),
                );
            }
            std::fs::rename(&temporary, &path)?;
            Ok(identity)
        }
        Err(error) => Err(error),
    }
}

/// The proof key one pairing pins. Derived from the identity and
/// the pairing id, so the app stores nothing per pairing and a
/// key handed to one browser proves nothing about another.
fn pairing_proof_key(identity: &[u8; 32], browser_id: &str) -> [u8; 32] {
    hmac_sha256(
        identity,
        format!("thunderload-link-pairing-v1:{browser_id}").as_bytes(),
    )
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for index in 0..a.len() {
        diff |= a[index] ^ b[index];
    }
    diff == 0
}

struct PairState {
    pending: bool,
    cooldown_until: Option<Instant>,
}

struct ServerState {
    host: Arc<dyn LinkHost>,
    identity: [u8; 32],
    tokens: Mutex<TokenStore>,
    pair_state: Mutex<PairState>,
    events: broadcast::Sender<Value>,
    app_version: String,
    pair_timeout: Duration,
}

/// A running link server. Cloneable pieces live behind Arcs; the
/// desktop keeps one handle for Settings (paired list, revoke) and
/// for publishing job events to subscribed extensions.
#[derive(Clone)]
pub struct LinkHandle {
    port: u16,
    state: Arc<ServerState>,
}

impl LinkHandle {
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Stream one job event to every authenticated extension.
    /// Events are the same JSON payloads the desktop emits to its
    /// own frontend, plus a "type" field naming the event.
    pub fn publish_event(&self, event: Value) {
        let _ = self.state.events.send(event);
    }

    pub fn paired_browsers(&self) -> Vec<PairedBrowserView> {
        lock(&self.state.tokens).views()
    }

    pub fn revoke_browser(&self, id: &str) -> io::Result<bool> {
        lock(&self.state.tokens).revoke(id)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Bind and start the link server. Binding happens synchronously
/// so a taken port is an immediate, reportable error at app
/// startup, never a silent retry on another port. Must be called
/// inside a tokio runtime: the accept loop is spawned onto it.
pub fn start_link_server(
    config: LinkServerConfig,
    host: Arc<dyn LinkHost>,
) -> io::Result<LinkHandle> {
    // Identity first: a corrupt identity file fails startup
    // loudly for Settings instead of the app answering health
    // checks it can never prove.
    let identity = load_server_identity(&config.token_store_path)?;
    let listener = std::net::TcpListener::bind(("127.0.0.1", config.port))?;
    listener.set_nonblocking(true)?;
    let port = listener.local_addr()?.port();
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let (events, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
    let state = Arc::new(ServerState {
        host,
        identity,
        tokens: Mutex::new(TokenStore::load(config.token_store_path)),
        pair_state: Mutex::new(PairState { pending: false, cooldown_until: None }),
        events,
        app_version: config.app_version,
        pair_timeout: config.pair_timeout,
    });
    let accept_state = state.clone();
    tokio::spawn(async move {
        // Bounded concurrency: a local process dripping bytes into
        // many sockets cannot pile up unbounded tasks. Excess
        // connections are dropped at once; the extension opens a
        // handful at most.
        let permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
        loop {
            match listener.accept().await {
                Ok((stream, _peer)) => {
                    let Ok(permit) = permits.clone().try_acquire_owned() else {
                        drop(stream);
                        continue;
                    };
                    let connection_state = accept_state.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        handle_connection(stream, connection_state).await;
                    });
                }
                Err(error) => {
                    eprintln!("ThunderLoad link server: accept failed: {error}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    });
    Ok(LinkHandle { port, state })
}

struct HttpRequest {
    method: String,
    path: String,
    query: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl HttpRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

async fn handle_connection(mut stream: TcpStream, state: Arc<ServerState>) {
    // Peek first: a WebSocket upgrade must reach tungstenite with
    // its headers unconsumed, so decide the route from peeked
    // bytes before reading anything.
    if peek_is_websocket_events(&stream).await {
        handle_websocket(stream, state).await;
        return;
    }
    let request = match read_http_request(&mut stream).await {
        Ok(request) => request,
        Err(response) => {
            let _ = write_response(&mut stream, response).await;
            return;
        }
    };
    let response = route_http(request, &state).await;
    let _ = write_response(&mut stream, response).await;
}

/// True when the incoming bytes are a WebSocket upgrade for
/// /v1/events. Peeking never consumes, so the stream can still be
/// handed to the HTTP parser when this returns false.
async fn peek_is_websocket_events(stream: &TcpStream) -> bool {
    let mut buffer = vec![0u8; 16 * 1024];
    let deadline = Instant::now() + HEADER_READ_TIMEOUT;
    loop {
        match stream.peek(&mut buffer).await {
            Ok(0) => return false,
            Ok(count) => {
                let text = String::from_utf8_lossy(&buffer[..count]).to_ascii_lowercase();
                if text.contains("\r\n\r\n") {
                    // Exact route only: /v1/eventsXYZ is not the
                    // event stream, and a token in the query string
                    // is refused by the HTTP router instead of
                    // riding into the upgrade.
                    let target = text
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or_default();
                    let (path, query) = match target.split_once('?') {
                        Some((path, query)) => (path, query),
                        None => (target, ""),
                    };
                    return path == "/v1/events"
                        && !query_has_token(query)
                        && text.contains("upgrade: websocket");
                }
                if count == buffer.len() || Instant::now() >= deadline {
                    return false;
                }
            }
            Err(_) => return false,
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

struct HttpResponse {
    status: u16,
    body: Value,
}

impl HttpResponse {
    fn ok(body: Value) -> Self {
        Self { status: 200, body }
    }

    fn error(status: u16, code: &str, message: &str) -> Self {
        Self {
            status,
            body: json!({ "ok": false, "code": code, "error": message }),
        }
    }

    fn link_error(status: u16, code: &str, error: &LinkError) -> Self {
        let mut body = json!({ "ok": false, "code": code, "error": error.error });
        if let Some(detail) = &error.detail {
            body["detail"] = json!(detail);
        }
        if !error.tools_missing.is_empty() {
            body["toolsMissing"] = json!(error.tools_missing);
        }
        Self { status, body }
    }
}

async fn write_response(stream: &mut TcpStream, response: HttpResponse) -> io::Result<()> {
    let body = serde_json::to_vec(&response.body).unwrap_or_default();
    let reason = match response.status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        411 => "Length Required",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        _ => "Error",
    };
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        response.status,
        reason,
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.shutdown().await
}

async fn read_http_request(stream: &mut TcpStream) -> Result<HttpRequest, HttpResponse> {
    let bad = |message: &str| HttpResponse::error(400, "bad_request", message);
    let mut buffer: Vec<u8> = Vec::new();
    // Boxed so the read buffer stays out of this future and
    // every caller future it nests in.
    let mut chunk = Box::new([0u8; 8192]);
    // One deadline for the whole header block, not per read: a
    // client dripping a byte at a time still runs out of time.
    let header_deadline = tokio::time::Instant::now() + HEADER_READ_TIMEOUT;
    let header_end = loop {
        if let Some(position) = find_subslice(&buffer, b"\r\n\r\n") {
            if position + 4 > MAX_HEADER_BYTES {
                return Err(HttpResponse::error(413, "headers_too_large", "Request headers are too large"));
            }
            break position + 4;
        }
        if buffer.len() > MAX_HEADER_BYTES {
            return Err(HttpResponse::error(413, "headers_too_large", "Request headers are too large"));
        }
        let read = tokio::time::timeout_at(header_deadline, stream.read(&mut chunk[..]))
            .await
            .map_err(|_| bad("Timed out reading the request"))?
            .map_err(|_| bad("Could not read the request"))?;
        if read == 0 {
            return Err(bad("Connection closed before the request completed"));
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    if method.is_empty() || target.is_empty() {
        return Err(bad("Malformed request line"));
    }
    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            // Security headers must appear at most once: a
            // duplicated Host, Origin or Authorization is ambiguous
            // about which value a check should trust, so refuse it.
            if matches!(name.as_str(), "host" | "origin" | "authorization")
                && headers.contains_key(&name)
            {
                return Err(bad("Duplicate security header"));
            }
            headers.insert(name, value.trim().to_string());
        }
    }
    if headers.contains_key("transfer-encoding") {
        return Err(bad("Chunked request bodies are not supported"));
    }
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_string(), query.to_string()),
        None => (target, String::new()),
    };
    let mut body: Vec<u8> = buffer.split_off(header_end);
    if method == "POST" {
        let length: usize = headers
            .get("content-length")
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| {
                HttpResponse::error(411, "length_required", "A Content-Length header is required")
            })?;
        if length > MAX_BODY_BYTES {
            return Err(HttpResponse::error(413, "body_too_large", "Request body is too large"));
        }
        let body_deadline = tokio::time::Instant::now() + BODY_READ_TIMEOUT;
        while body.len() < length {
            let read = tokio::time::timeout_at(body_deadline, stream.read(&mut chunk[..]))
                .await
                .map_err(|_| bad("Timed out reading the request body"))?
                .map_err(|_| bad("Could not read the request body"))?;
            if read == 0 {
                return Err(bad("Connection closed before the request body completed"));
            }
            body.extend_from_slice(&chunk[..read]);
        }
        body.truncate(length);
    }
    Ok(HttpRequest { method, path, query, headers, body })
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// The Host header must name this machine. A website that
/// DNS-rebinds its name to 127.0.0.1 still sends its own name in
/// Host, so this closes that hole even before Origin is checked.
fn host_header_ok(value: Option<&str>) -> bool {
    let Some(value) = value else { return false };
    let host = value.trim().to_ascii_lowercase();
    let name = match host.rsplit_once(':') {
        Some((name, port)) if port.chars().all(|c| c.is_ascii_digit()) && !port.is_empty() => name,
        _ => host.as_str(),
    };
    name == "127.0.0.1" || name == "localhost" || name == "[::1]"
}

const EXTENSION_ORIGIN_SCHEMES: [&str; 3] = [
    "chrome-extension://",
    "moz-extension://",
    "safari-web-extension://",
];

/// Only extension origins (or no Origin, for local tools) may talk
/// to the server. A web page origin is rejected on every endpoint,
/// including health and pairing.
fn origin_ok(value: Option<&str>) -> bool {
    match value {
        None => true,
        Some(origin) => {
            let origin = origin.trim().to_ascii_lowercase();
            EXTENSION_ORIGIN_SCHEMES
                .iter()
                .any(|scheme| origin.starts_with(scheme))
        }
    }
}

/// The extension id inside an extension Origin header, when the
/// header carries a plausible one. A browser sets this header
/// itself for extension requests, so the id names the extension
/// that is really asking; a local program can still write any
/// header it likes, which is why the pairing prompt shows the id
/// beside the self-asserted label instead of calling either one
/// verified. Anything that is not a short id-shaped value reads
/// as no identity at all.
fn origin_extension_id(value: Option<&str>) -> Option<String> {
    let origin = value?.trim().to_ascii_lowercase();
    let id = EXTENSION_ORIGIN_SCHEMES
        .iter()
        .find_map(|scheme| origin.strip_prefix(scheme))?;
    let id = id.split(['/', ':', '?', '#']).next().unwrap_or_default();
    let plausible = !id.is_empty()
        && id.len() <= 64
        && id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
        && !id.contains("..")
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    plausible.then(|| id.to_string())
}

fn query_has_token(query: &str) -> bool {
    query
        .split('&')
        .any(|pair| pair.split('=').next() == Some("token"))
}

async fn route_http(request: HttpRequest, state: &Arc<ServerState>) -> HttpResponse {
    if !host_header_ok(request.header("host")) {
        return HttpResponse::error(403, "bad_host", "This server only answers to 127.0.0.1");
    }
    if !origin_ok(request.header("origin")) {
        return HttpResponse::error(403, "web_origin", "Websites cannot talk to ThunderLoad");
    }
    if query_has_token(&request.query) {
        return HttpResponse::error(
            400,
            "token_in_query",
            "Send the pairing token in the Authorization header, not the URL",
        );
    }
    match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/v1/health") => {
            let paired = lock(&state.tokens).browsers.len();
            HttpResponse::ok(json!({
                "ok": true,
                "app": "ThunderLoad",
                "version": state.app_version,
                "protocol": LINK_PROTOCOL_VERSION,
                "pairedBrowsers": paired,
                "pairingRequired": paired == 0,
            }))
        }
        ("POST", "/v1/pair") => handle_pair(&request, state).await,
        ("POST", "/v1/challenge") => handle_challenge(&request, state),
        ("POST", "/v1/inspect") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            let inspect: InspectRequest = match parse_body(&request) {
                Ok(value) => value,
                Err(response) => return response,
            };
            if let Err(message) = validate_inspect(&inspect) {
                return HttpResponse::error(400, "invalid_request", &message);
            }
            match state.host.inspect(inspect).await {
                Ok(data) => HttpResponse::ok(json!({ "ok": true, "data": data })),
                Err(error) => HttpResponse::link_error(500, "inspect_failed", &error),
            }
        }
        ("POST", "/v1/download") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            let download: DownloadRequest = match parse_body(&request) {
                Ok(value) => value,
                Err(response) => return response,
            };
            if let Err(message) = validate_download(&download) {
                return HttpResponse::error(400, "invalid_request", &message);
            }
            match state.host.start_download(download).await {
                Ok(job_id) => HttpResponse::ok(json!({ "ok": true, "jobId": job_id })),
                Err(error) => HttpResponse::link_error(500, "download_failed", &error),
            }
        }
        ("POST", "/v1/subtitles") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            let subtitles: SubtitlesRequest = match parse_body(&request) {
                Ok(value) => value,
                Err(response) => return response,
            };
            if !is_http_url(subtitles.target_url()) {
                return HttpResponse::error(
                    400,
                    "invalid_request",
                    "Only HTTP and HTTPS subtitle playlist URLs are supported",
                );
            }
            match state.host.download_subtitles(subtitles).await {
                Ok(path) => HttpResponse::ok(json!({ "ok": true, "data": { "path": path } })),
                Err(error) => HttpResponse::link_error(500, "subtitles_failed", &error),
            }
        }
        ("GET", "/v1/tools/status") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            match state.host.tools_status().await {
                Ok(data) => HttpResponse::ok(json!({ "ok": true, "data": data })),
                Err(error) => HttpResponse::link_error(500, "tools_status_failed", &error),
            }
        }
        ("POST", "/v1/tools/ensure") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            let tool: ToolRequest = match parse_body(&request) {
                Ok(value) => value,
                Err(response) => return response,
            };
            if !matches!(tool.tool.as_str(), "ytdlp" | "yt-dlp" | "deno") {
                return HttpResponse::error(400, "invalid_request", "Unknown tool");
            }
            match state.host.ensure_tool(tool).await {
                Ok(data) => HttpResponse::ok(json!({ "ok": true, "data": data })),
                Err(error) => HttpResponse::link_error(500, "ensure_tool_failed", &error),
            }
        }
        ("POST", "/v1/tools/check-update") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            match state.host.check_tool_update().await {
                Ok(data) => HttpResponse::ok(json!({ "ok": true, "data": data })),
                Err(error) => HttpResponse::link_error(500, "check_update_failed", &error),
            }
        }
        ("GET", "/v1/jobs") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            let jobs = state.host.list_jobs().await;
            HttpResponse::ok(json!({ "ok": true, "jobs": jobs }))
        }
        ("POST", path) if path.starts_with("/v1/jobs/") => {
            if let Err(response) = authenticate(&request, state) {
                return response;
            }
            let rest = &path["/v1/jobs/".len()..];
            let Some((job_id, action)) = rest.rsplit_once('/') else {
                return HttpResponse::error(404, "not_found", "Unknown link endpoint");
            };
            let Some(action) = JobAction::from_segment(action) else {
                return HttpResponse::error(404, "not_found", "Unknown job action");
            };
            if job_id.is_empty() || job_id.contains('/') {
                return HttpResponse::error(400, "invalid_request", "A job id is required");
            }
            match state.host.control_job(job_id.to_string(), action).await {
                Ok(()) => HttpResponse::ok(json!({ "ok": true })),
                Err(error) => HttpResponse::link_error(500, "control_failed", &error),
            }
        }
        ("GET", "/v1/events") => HttpResponse::error(
            400,
            "websocket_required",
            "The event stream needs a WebSocket upgrade",
        ),
        _ => {
            let known = matches!(
                request.path.as_str(),
                "/v1/health" | "/v1/pair" | "/v1/challenge" | "/v1/inspect" | "/v1/download"
                    | "/v1/subtitles"
                    | "/v1/tools/status" | "/v1/tools/ensure" | "/v1/tools/check-update"
                    | "/v1/jobs" | "/v1/events"
            ) || request.path.starts_with("/v1/jobs/");
            if known {
                HttpResponse::error(405, "method_not_allowed", "That method is not supported here")
            } else {
                HttpResponse::error(404, "not_found", "Unknown link endpoint")
            }
        }
    }
}

fn parse_body<T: serde::de::DeserializeOwned>(request: &HttpRequest) -> Result<T, HttpResponse> {
    serde_json::from_slice(&request.body).map_err(|_| {
        HttpResponse::error(400, "invalid_json", "The request body must be valid JSON")
    })
}

fn authenticate(request: &HttpRequest, state: &Arc<ServerState>) -> Result<String, HttpResponse> {
    let unauthorized = || {
        HttpResponse::error(
            401,
            "unauthorized",
            "This browser is not paired with ThunderLoad yet",
        )
    };
    let header = request.header("authorization").ok_or_else(unauthorized)?;
    // The auth scheme is case-insensitive (RFC 9110); the token
    // itself is compared exactly.
    let (scheme, token) = header.split_once(' ').ok_or_else(unauthorized)?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(unauthorized());
    }
    let token = token.trim();
    let mut tokens = lock(&state.tokens);
    let id = tokens.verify(token).ok_or_else(unauthorized)?;
    tokens.touch(&id);
    Ok(id)
}

fn is_http_url(url: &str) -> bool {
    url.starts_with("http://") || url.starts_with("https://")
}

fn validate_inspect(request: &InspectRequest) -> Result<(), String> {
    if !matches!(request.kind.as_str(), "video" | "ytdlp") {
        return Err("Inspect kind must be \"video\" or \"ytdlp\"".to_string());
    }
    if !is_http_url(&request.url) {
        return Err("Only HTTP and HTTPS URLs are supported".to_string());
    }
    Ok(())
}

fn validate_download(request: &DownloadRequest) -> Result<(), String> {
    if !matches!(request.kind.as_str(), "direct" | "hls" | "dash" | "ytdlp") {
        return Err("Download kind must be \"direct\", \"hls\", \"dash\" or \"ytdlp\"".to_string());
    }
    if !is_http_url(request.target_url()) {
        return Err("Only HTTP and HTTPS download URLs are supported".to_string());
    }
    if let Some(master) = request.master_url.as_deref() {
        if !master.trim().is_empty() && !is_http_url(master) {
            return Err("Only HTTP and HTTPS playlist URLs are supported".to_string());
        }
    }
    if request.live && request.kind != "hls" {
        return Err("Only an HLS stream can be recorded live".to_string());
    }
    if request.kind == "ytdlp" {
        let selector = request.format_selector.as_deref().unwrap_or_default().trim();
        let representation = request.representation_id.as_deref().unwrap_or_default().trim();
        let audio = request.audio_representation_id.as_deref().unwrap_or_default().trim();
        if selector.is_empty() && representation.is_empty() && audio.is_empty() {
            return Err("No format was selected for this download".to_string());
        }
    }
    if request.kind == "dash" {
        let representation = request.representation_id.as_deref().unwrap_or_default().trim();
        if representation.is_empty() {
            return Err("No DASH representation was selected".to_string());
        }
    }
    Ok(())
}

/// Browser names reach a desktop dialog, so keep them short and
/// strip the known invisible and text-direction characters a
/// caller could hide in one: control characters, the bidi
/// embedding, override and isolate controls (U+202A to U+202E,
/// U+2066 to U+2069), the Arabic letter mark U+061C, the
/// directional marks U+200E and U+200F, the deprecated format
/// controls U+206A to U+206F, the invisible operators U+2061 to
/// U+2064, the zero-width characters, the soft hyphen U+00AD,
/// the combining grapheme joiner U+034F, the Mongolian vowel
/// separator U+180E, the interlinear annotation anchors U+FFF9
/// to U+FFFB, variation selectors (U+FE00 to U+FE0F and U+E0100
/// to U+E01EF), tag characters (U+E0001 and U+E0020 to U+E007F),
/// and the Hangul fillers U+3164 and U+FFA0. Most of these are
/// format characters, not control characters, so is_control
/// alone lets a label like "Chrome" plus U+202E render as
/// different text than it holds. This is a known set, not a
/// guarantee: lookalike letters and other disguises can still
/// pass, which is why the prompt shows the origin id beside the
/// label instead of calling the label verified.
fn clean_label(value: &str, max_chars: usize) -> String {
    value
        .chars()
        .filter(|c| {
            !c.is_control()
                && !matches!(
                    c,
                    '\u{00ad}'
                        | '\u{034f}'
                        | '\u{061c}'
                        | '\u{180e}'
                        | '\u{200b}'..='\u{200f}'
                        | '\u{202a}'..='\u{202e}'
                        | '\u{2060}'..='\u{2064}'
                        | '\u{2066}'..='\u{206f}'
                        | '\u{3164}'
                        | '\u{fe00}'..='\u{fe0f}'
                        | '\u{feff}'
                        | '\u{ffa0}'
                        | '\u{fff9}'..='\u{fffb}'
                        | '\u{e0001}'
                        | '\u{e0020}'..='\u{e007f}'
                        | '\u{e0100}'..='\u{e01ef}'
                )
        })
        .take(max_chars)
        .collect::<String>()
        .trim()
        .to_string()
}

async fn handle_pair(request: &HttpRequest, state: &Arc<ServerState>) -> HttpResponse {
    let pairing: PairingRequest = match parse_body(request) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let browser = clean_label(&pairing.browser, 64);
    if browser.is_empty() {
        return HttpResponse::error(400, "invalid_request", "A browser name is required to pair");
    }
    let extension_version = clean_label(&pairing.extension_version, 32);
    let origin_id = origin_extension_id(request.header("origin"));
    {
        let mut pair_state = lock(&state.pair_state);
        if pair_state.pending {
            return HttpResponse::error(
                429,
                "pairing_pending",
                "A pairing request is already waiting in ThunderLoad",
            );
        }
        if let Some(until) = pair_state.cooldown_until {
            if Instant::now() < until {
                return HttpResponse::error(
                    429,
                    "pairing_cooldown",
                    "Pairing was just declined. Wait a moment, then try again",
                );
            }
        }
        pair_state.pending = true;
    }
    let approved = tokio::time::timeout(
        state.pair_timeout,
        state.host.approve_pairing(PairingRequest {
            browser: browser.clone(),
            extension_version: extension_version.clone(),
            origin_id: origin_id.clone(),
        }),
    )
    .await;
    let (response, cooldown) = match approved {
        Ok(true) => {
            let issued =
                lock(&state.tokens).issue(&browser, &extension_version, origin_id.as_deref());
            match issued {
                Ok((id, token)) => {
                    // The extension pins this proof key beside the
                    // token and challenges the app with it before
                    // trusting the port again. First pairing is
                    // trust on first use: this key is only as
                    // trustworthy as the Allow tap that issued it.
                    let proof_key = pairing_proof_key(&state.identity, &id);
                    (
                        HttpResponse::ok(json!({
                            "ok": true,
                            "browserId": id,
                            "token": token,
                            "serverProofKey": hex_encode(&proof_key),
                        })),
                        PAIR_COOLDOWN_AFTER_ALLOW,
                    )
                }
                Err(error) => (
                    HttpResponse::error(
                        500,
                        "pairing_store_failed",
                        &format!("Could not save the pairing: {error}"),
                    ),
                    PAIR_COOLDOWN_AFTER_DENY,
                ),
            }
        }
        Ok(false) => (
            HttpResponse::error(
                403,
                "pairing_denied",
                "Pairing was declined in ThunderLoad",
            ),
            PAIR_COOLDOWN_AFTER_DENY,
        ),
        Err(_) => (
            HttpResponse::error(
                408,
                "pairing_timeout",
                "Nobody answered the pairing prompt in ThunderLoad",
            ),
            PAIR_COOLDOWN_AFTER_DENY,
        ),
    };
    {
        let mut pair_state = lock(&state.pair_state);
        pair_state.pending = false;
        pair_state.cooldown_until = Some(Instant::now() + cooldown);
    }
    response
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChallengeRequest {
    browser_id: String,
    nonce: String,
}

/// Answer one server-identity challenge: HMAC of the caller's
/// fresh nonce under the proof key derived for that pairing id.
/// No token is asked for or accepted here, because the whole
/// point is proving the app before the extension sends one. Any
/// well-formed pairing id gets its derived answer, paired or
/// revoked: a revoked browser still needs to learn it is talking
/// to the real app so its next authenticated call earns the 401
/// that sends it back to pairing, and the answer for one id
/// proves nothing about any other.
fn handle_challenge(request: &HttpRequest, state: &Arc<ServerState>) -> HttpResponse {
    let challenge: ChallengeRequest = match parse_body(request) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let id_ok = !challenge.browser_id.is_empty()
        && challenge.browser_id.len() <= 128
        && challenge
            .browser_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'));
    let nonce_ok = (32..=128).contains(&challenge.nonce.len())
        && challenge.nonce.len() % 2 == 0
        && challenge.nonce.chars().all(|c| c.is_ascii_hexdigit());
    if !id_ok || !nonce_ok {
        return HttpResponse::error(
            400,
            "invalid_request",
            "A pairing id and a hex nonce are required",
        );
    }
    let proof_key = pairing_proof_key(&state.identity, &challenge.browser_id);
    let proof = hmac_sha256(
        &proof_key,
        format!("thunderload-link-challenge-v1:{}", challenge.nonce).as_bytes(),
    );
    HttpResponse::ok(json!({ "ok": true, "proof": hex_encode(&proof) }))
}

async fn handle_websocket(stream: TcpStream, state: Arc<ServerState>) {
    let check_headers = |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
        let headers = request.headers();
        let host = headers.get("host").and_then(|value| value.to_str().ok());
        let origin = headers.get("origin").and_then(|value| value.to_str().ok());
        let uri = request.uri();
        let route_ok = uri.path() == "/v1/events"
            && !query_has_token(uri.query().unwrap_or_default());
        if !route_ok || !host_header_ok(host) || !origin_ok(origin) {
            let mut error = ErrorResponse::new(Some(
                "Websites cannot talk to ThunderLoad".to_string(),
            ));
            *error.status_mut() = StatusCode::FORBIDDEN;
            return Err(error);
        }
        Ok(response)
    };
    let socket = match tokio_tungstenite::accept_hdr_async(stream, check_headers).await {
        Ok(socket) => socket,
        Err(_) => return,
    };
    let (mut sink, mut source) = socket.split();
    // First message must authenticate. A browser WebSocket cannot
    // set an Authorization header, and the token must never ride
    // in the URL, so it arrives as the first frame instead.
    let auth_deadline = tokio::time::sleep(WS_AUTH_TIMEOUT);
    tokio::pin!(auth_deadline);
    let mut browser_id: Option<String> = None;
    let authenticated = loop {
        tokio::select! {
            _ = &mut auth_deadline => break false,
            message = source.next() => {
                match message {
                    Some(Ok(Message::Text(text))) => {
                        let parsed: Option<Value> = serde_json::from_str(&text).ok();
                        let token = parsed
                            .as_ref()
                            .filter(|value| value.get("type").and_then(Value::as_str) == Some("auth"))
                            .and_then(|value| value.get("token").and_then(Value::as_str))
                            .unwrap_or_default()
                            .to_string();
                        let mut tokens = lock(&state.tokens);
                        match tokens.verify(&token) {
                            Some(id) => {
                                tokens.touch(&id);
                                browser_id = Some(id);
                                break true;
                            }
                            None => break false,
                        }
                    }
                    Some(Ok(Message::Ping(data))) => {
                        let _ = sink.send(Message::Pong(data)).await;
                    }
                    _ => break false,
                }
            }
        }
    };
    if !authenticated {
        let _ = sink
            .send(Message::Text(
                json!({ "type": "auth-failed", "error": "This browser is not paired with ThunderLoad yet" })
                    .to_string()
                    .into(),
            ))
            .await;
        let _ = sink.close().await;
        return;
    }
    // Subscribe before auth-ok goes out, so an event published in
    // between is queued for this socket instead of lost.
    let mut events = state.events.subscribe();
    if sink
        .send(Message::Text(json!({ "type": "auth-ok" }).to_string().into()))
        .await
        .is_err()
    {
        return;
    }
    let browser_id = browser_id.unwrap_or_default();
    let mut heartbeat = tokio::time::interval(WS_HEARTBEAT);
    heartbeat.tick().await;
    let mut pairing_check = tokio::time::interval(Duration::from_secs(5));
    pairing_check.tick().await;
    loop {
        tokio::select! {
            event = events.recv() => {
                if !lock(&state.tokens).contains(&browser_id) {
                    let _ = sink.close().await;
                    return;
                }
                match event {
                    Ok(event) => {
                        if sink.send(Message::Text(event.to_string().into())).await.is_err() {
                            return;
                        }
                    }
                    // A slow subscriber that fell behind gets a
                    // resync hint instead of a silent gap; the
                    // extension re-reads GET /v1/jobs on receipt.
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let hint = json!({ "type": "resync" }).to_string();
                        if sink.send(Message::Text(hint.into())).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
            message = source.next() => {
                match message {
                    Some(Ok(Message::Ping(data))) => {
                        if sink.send(Message::Pong(data)).await.is_err() {
                            return;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => return,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => return,
                }
            }
            _ = heartbeat.tick() => {
                if sink.send(Message::Ping(Vec::new().into())).await.is_err() {
                    return;
                }
            }
            _ = pairing_check.tick() => {
                if !lock(&state.tokens).contains(&browser_id) {
                    let _ = sink.close().await;
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Notify;

    #[derive(Clone)]
    enum ApproveMode {
        Allow,
        Deny,
        Never,
        Gated(Arc<Notify>),
    }

    struct StubHost {
        mode: ApproveMode,
        calls: Mutex<Vec<String>>,
    }

    impl StubHost {
        fn new(mode: ApproveMode) -> Arc<Self> {
            Arc::new(Self { mode, calls: Mutex::new(Vec::new()) })
        }

        fn calls(&self) -> Vec<String> {
            lock(&self.calls).clone()
        }

        fn record(&self, call: String) {
            lock(&self.calls).push(call);
        }
    }

    impl LinkHost for StubHost {
        fn approve_pairing(&self, request: PairingRequest) -> LinkFuture<'_, bool> {
            self.record(format!(
                "pair:{}:{}",
                request.browser,
                request.origin_id.as_deref().unwrap_or("unverified")
            ));
            let mode = self.mode.clone();
            Box::pin(async move {
                match mode {
                    ApproveMode::Allow => true,
                    ApproveMode::Deny => false,
                    ApproveMode::Never => std::future::pending().await,
                    ApproveMode::Gated(gate) => {
                        gate.notified().await;
                        true
                    }
                }
            })
        }

        fn inspect(&self, request: InspectRequest) -> LinkFuture<'_, Result<Value, LinkError>> {
            self.record(format!("inspect:{}:{}", request.kind, request.url));
            let fail = request.url.contains("inspect-fail");
            Box::pin(async move {
                if fail {
                    return Err(LinkError {
                        error: "This page needs a login".to_string(),
                        detail: Some("HTTP 403 from the page".to_string()),
                        tools_missing: Vec::new(),
                    });
                }
                Ok(json!({ "variants": [{ "kind": "hls", "quality": "720p" }] }))
            })
        }

        fn start_download(
            &self,
            request: DownloadRequest,
        ) -> LinkFuture<'_, Result<String, LinkError>> {
            self.record(format!(
                "download:{}:{}:{}:live={}:master={}",
                request.kind,
                request.target_url(),
                request.format_selector.as_deref().unwrap_or_default(),
                request.live,
                request.master_url.as_deref().unwrap_or_default()
            ));
            let fail = request.target_url().contains("start-fail");
            Box::pin(async move {
                if fail {
                    return Err(LinkError {
                        error: "Missing download helper: yt-dlp".to_string(),
                        detail: Some("yt-dlp is not in the tools folder".to_string()),
                        tools_missing: vec!["ytdlp".to_string()],
                    });
                }
                Ok("job-123".to_string())
            })
        }

        fn download_subtitles(
            &self,
            request: SubtitlesRequest,
        ) -> LinkFuture<'_, Result<String, LinkError>> {
            self.record(format!("subtitles:{}", request.target_url()));
            Box::pin(async move { Ok("/downloads/subtitles.vtt".to_string()) })
        }

        fn tools_status(&self) -> LinkFuture<'_, Result<Value, LinkError>> {
            self.record("tools-status".to_string());
            Box::pin(async move {
                Ok(json!({ "ytdlp": { "present": true }, "deno": { "present": false }, "toolsDir": "/tools" }))
            })
        }

        fn ensure_tool(&self, request: ToolRequest) -> LinkFuture<'_, Result<Value, LinkError>> {
            self.record(format!("ensure-tool:{}", request.tool));
            Box::pin(async move { Ok(json!({ "tool": request.tool, "path": "/tools/tool" })) })
        }

        fn check_tool_update(&self) -> LinkFuture<'_, Result<Value, LinkError>> {
            self.record("check-update".to_string());
            Box::pin(async move { Ok(json!({ "message": "yt-dlp is up to date" })) })
        }

        fn list_jobs(&self) -> LinkFuture<'_, Value> {
            self.record("jobs".to_string());
            Box::pin(async move { json!([{ "id": "job-123", "state": "Downloading" }]) })
        }

        fn control_job(
            &self,
            job_id: String,
            action: JobAction,
        ) -> LinkFuture<'_, Result<(), LinkError>> {
            self.record(format!("control:{job_id}:{action:?}"));
            Box::pin(async move { Ok(()) })
        }
    }

    fn test_config(pair_timeout: Duration) -> (LinkServerConfig, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "thunderlink-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let store_path = dir.join("link-tokens.json");
        (
            LinkServerConfig {
                port: 0,
                token_store_path: store_path,
                app_version: "0.3.16-test".to_string(),
                pair_timeout,
            },
            dir,
        )
    }

    async fn start(mode: ApproveMode) -> (LinkHandle, Arc<StubHost>, PathBuf) {
        let (config, dir) = test_config(Duration::from_secs(5));
        let host = StubHost::new(mode);
        let handle = start_link_server(config, host.clone()).expect("server binds");
        (handle, host, dir)
    }

    async fn http(port: u16, request: &str) -> (u16, Value) {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.expect("connect");
        stream.write_all(request.as_bytes()).await.expect("write");
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.expect("read");
        let text = String::from_utf8_lossy(&raw).to_string();
        let status: u16 = text
            .split_whitespace()
            .nth(1)
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        let body = text.split("\r\n\r\n").nth(1).unwrap_or_default();
        let value: Value = serde_json::from_str(body).unwrap_or(Value::Null);
        (status, value)
    }

    fn get(path: &str, extra_headers: &str) -> String {
        format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{extra_headers}\r\n")
    }

    fn post(path: &str, body: &Value, extra_headers: &str) -> String {
        let body = body.to_string();
        format!(
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}\r\n{body}",
            body.len()
        )
    }

    async fn pair_as(port: u16, browser: &str, origin: Option<&str>) -> (u16, Value) {
        let headers = match origin {
            Some(origin) => format!("Origin: {origin}\r\n"),
            None => String::new(),
        };
        http(
            port,
            &post(
                "/v1/pair",
                &json!({ "browser": browser, "extensionVersion": "0.3.16" }),
                &headers,
            ),
        )
        .await
    }

    async fn pair(port: u16) -> String {
        let (status, body) = pair_as(
            port,
            "Chrome",
            Some("chrome-extension://abcdefghijklmnopabcdefghijklmnop"),
        )
        .await;
        assert_eq!(status, 200, "pair body: {body}");
        body["token"].as_str().expect("token issued").to_string()
    }

    async fn jobs_status(port: u16, token: &str) -> u16 {
        http(port, &get("/v1/jobs", &format!("Authorization: Bearer {token}\r\n")))
            .await
            .0
    }

    #[tokio::test]
    async fn health_reports_app_and_pairing_state() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let (status, body) = http(handle.port(), &get("/v1/health", "")).await;
        assert_eq!(status, 200);
        assert_eq!(body["app"], "ThunderLoad");
        assert_eq!(body["version"], "0.3.16-test");
        assert_eq!(body["protocol"], LINK_PROTOCOL_VERSION);
        assert_eq!(body["pairedBrowsers"], 0);
        assert_eq!(body["pairingRequired"], true);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn pair_then_authenticated_calls_route_to_host() {
        let (handle, host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let auth = format!("Authorization: Bearer {token}\r\n");

        let (status, body) = http(handle.port(), &get("/v1/jobs", &auth)).await;
        assert_eq!(status, 200);
        assert_eq!(body["jobs"][0]["id"], "job-123");

        let (status, body) = http(
            handle.port(),
            &post(
                "/v1/inspect",
                &json!({ "kind": "ytdlp", "url": "https://www.youtube.com/watch?v=abc" }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["data"]["variants"][0]["quality"], "720p");

        let (status, body) = http(
            handle.port(),
            &post(
                "/v1/download",
                &json!({
                    "kind": "ytdlp",
                    "pageUrl": "https://www.youtube.com/watch?v=abc",
                    "formatSelector": "628+251-drc/best",
                    "filename": "video.mp4"
                }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["jobId"], "job-123");

        let (status, _body) = http(
            handle.port(),
            &post("/v1/jobs/job-123/pause", &json!({}), &auth),
        )
        .await;
        assert_eq!(status, 200);

        assert_eq!(
            host.calls(),
            vec![
                "pair:Chrome:abcdefghijklmnopabcdefghijklmnop".to_string(),
                "jobs".to_string(),
                "inspect:ytdlp:https://www.youtube.com/watch?v=abc".to_string(),
                "download:ytdlp:https://www.youtube.com/watch?v=abc:628+251-drc/best:live=false:master=".to_string(),
                "control:job-123:Pause".to_string(),
            ]
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn auth_and_origin_rejections() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;

        // No token at all.
        let (status, body) = http(handle.port(), &get("/v1/jobs", "")).await;
        assert_eq!(status, 401);
        assert_eq!(body["code"], "unauthorized");

        // Wrong token.
        let (status, _body) = http(
            handle.port(),
            &get("/v1/jobs", "Authorization: Bearer not-the-token\r\n"),
        )
        .await;
        assert_eq!(status, 401);

        // The real token in the query string must not authenticate.
        let (status, body) = http(
            handle.port(),
            &get(&format!("/v1/jobs?token={token}"), ""),
        )
        .await;
        assert_eq!(status, 400);
        assert_eq!(body["code"], "token_in_query");

        // A website origin is rejected even with the real token.
        let (status, body) = http(
            handle.port(),
            &get(
                "/v1/jobs",
                &format!("Authorization: Bearer {token}\r\nOrigin: https://evil.example\r\n"),
            ),
        )
        .await;
        assert_eq!(status, 403);
        assert_eq!(body["code"], "web_origin");

        // A rebound DNS name in Host is rejected.
        let (status, body) = http(
            handle.port(),
            "GET /v1/health HTTP/1.1\r\nHost: evil.example\r\n\r\n",
        )
        .await;
        assert_eq!(status, 403);
        assert_eq!(body["code"], "bad_host");

        // Health and pairing also refuse web origins.
        let (status, _body) = http(
            handle.port(),
            &get("/v1/health", "Origin: https://evil.example\r\n"),
        )
        .await;
        assert_eq!(status, 403);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn pair_deny_then_cooldown() {
        let (handle, _host, dir) = start(ApproveMode::Deny).await;
        let body = json!({ "browser": "Chrome", "extensionVersion": "0.3.16" });
        let (status, response) = http(handle.port(), &post("/v1/pair", &body, "")).await;
        assert_eq!(status, 403);
        assert_eq!(response["code"], "pairing_denied");

        // An immediate retry hits the cooldown, not a second prompt.
        let (status, response) = http(handle.port(), &post("/v1/pair", &body, "")).await;
        assert_eq!(status, 429);
        assert_eq!(response["code"], "pairing_cooldown");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn pair_timeout_when_nobody_answers() {
        let (config, dir) = test_config(Duration::from_millis(200));
        let host = StubHost::new(ApproveMode::Never);
        let handle = start_link_server(config, host).expect("server binds");
        let (status, response) = http(
            handle.port(),
            &post("/v1/pair", &json!({ "browser": "Firefox" }), ""),
        )
        .await;
        assert_eq!(status, 408);
        assert_eq!(response["code"], "pairing_timeout");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn second_pair_while_one_is_pending_is_refused() {
        let gate = Arc::new(Notify::new());
        let (handle, host, dir) = start(ApproveMode::Gated(gate.clone())).await;
        let port = handle.port();
        let first = tokio::spawn(async move {
            http(port, &post("/v1/pair", &json!({ "browser": "Chrome" }), "")).await
        });
        // Wait until the first prompt is actually pending.
        for _ in 0..100 {
            if host.calls().iter().any(|call| call.starts_with("pair:Chrome:")) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (status, response) = http(
            handle.port(),
            &post("/v1/pair", &json!({ "browser": "Edge" }), ""),
        )
        .await;
        assert_eq!(status, 429);
        assert_eq!(response["code"], "pairing_pending");
        gate.notify_waiters();
        let (status, _body) = first.await.expect("first pair task");
        assert_eq!(status, 200);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn revoked_token_stops_working() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let auth = format!("Authorization: Bearer {token}\r\n");
        let (status, _body) = http(handle.port(), &get("/v1/jobs", &auth)).await;
        assert_eq!(status, 200);

        let paired = handle.paired_browsers();
        assert_eq!(paired.len(), 1);
        assert_eq!(paired[0].browser, "Chrome");
        assert!(handle.revoke_browser(&paired[0].id).expect("revoke persists"));

        let (status, _body) = http(handle.port(), &get("/v1/jobs", &auth)).await;
        assert_eq!(status, 401);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn token_is_hashed_at_rest() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let stored = std::fs::read_to_string(dir.join("link-tokens.json")).expect("store file");
        assert!(!stored.contains(&token), "raw token must never be stored");
        assert!(stored.contains(&hash_token(&token)), "only the hash is stored");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn request_validation() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let auth = format!("Authorization: Bearer {token}\r\n");

        let (status, _body) = http(
            handle.port(),
            &post(
                "/v1/download",
                &json!({ "kind": "direct", "url": "file:///etc/passwd" }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 400);

        let (status, _body) = http(
            handle.port(),
            &post(
                "/v1/download",
                &json!({ "kind": "ytdlp", "pageUrl": "https://example.com/watch" }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 400);

        let (status, _body) = http(handle.port(), &get("/v1/nope", &auth)).await;
        assert_eq!(status, 404);

        let (status, _body) = http(handle.port(), &get("/v1/pair", "")).await;
        assert_eq!(status, 405);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn second_server_on_same_port_fails_loudly() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let (mut config, dir2) = test_config(Duration::from_secs(5));
        config.port = handle.port();
        let host = StubHost::new(ApproveMode::Allow);
        assert!(start_link_server(config, host).is_err());
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(dir2);
    }

    #[tokio::test]
    async fn websocket_requires_auth_then_streams_events() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let url = format!("ws://127.0.0.1:{}/v1/events", handle.port());

        // Wrong token: auth-failed, then the server closes.
        let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.expect("ws connect");
        socket
            .send(Message::Text(
                json!({ "type": "auth", "token": "wrong" }).to_string().into(),
            ))
            .await
            .expect("send auth");
        let reply = socket.next().await.expect("reply").expect("frame");
        assert!(reply.to_text().unwrap_or_default().contains("auth-failed"));
        drop(socket);

        // Right token: auth-ok, then published events arrive.
        let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.expect("ws connect");
        socket
            .send(Message::Text(
                json!({ "type": "auth", "token": token }).to_string().into(),
            ))
            .await
            .expect("send auth");
        let reply = socket.next().await.expect("reply").expect("frame");
        assert!(reply.to_text().unwrap_or_default().contains("auth-ok"));

        handle.publish_event(json!({
            "type": "download-progress",
            "jobId": "job-123",
            "progress": { "downloaded": 42, "total": 100, "percent": 42.0 }
        }));
        let event = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("event within timeout")
            .expect("event frame")
            .expect("event ok");
        let parsed: Value =
            serde_json::from_str(event.to_text().expect("text frame")).expect("event json");
        assert_eq!(parsed["type"], "download-progress");
        assert_eq!(parsed["jobId"], "job-123");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn revoke_closes_the_websocket_stream() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let url = format!("ws://127.0.0.1:{}/v1/events", handle.port());
        let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.expect("ws connect");
        socket
            .send(Message::Text(
                json!({ "type": "auth", "token": token }).to_string().into(),
            ))
            .await
            .expect("send auth");
        let reply = socket.next().await.expect("reply").expect("frame");
        assert!(reply.to_text().unwrap_or_default().contains("auth-ok"));

        let paired = handle.paired_browsers();
        assert!(handle.revoke_browser(&paired[0].id).expect("revoke persists"));
        handle.publish_event(json!({ "type": "download-progress", "jobId": "job-123" }));

        // The next frame must be a close (or the stream ends), never
        // the published event.
        let next = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("stream reacts to revoke");
        match next {
            None => {}
            Some(Ok(Message::Close(_))) => {}
            Some(Err(_)) => {}
            Some(Ok(other)) => panic!("revoked browser still received: {other:?}"),
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn websocket_route_is_exact_and_rejects_query_token() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let wrong_path = format!("ws://127.0.0.1:{}/v1/eventsXYZ", handle.port());
        assert!(
            tokio_tungstenite::connect_async(&wrong_path).await.is_err(),
            "a lookalike path must not upgrade"
        );
        let query_token = format!("ws://127.0.0.1:{}/v1/events?token={token}", handle.port());
        assert!(
            tokio_tungstenite::connect_async(&query_token).await.is_err(),
            "a token in the URL must not upgrade"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn repair_same_browser_replaces_the_entry() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let first_token = pair(handle.port()).await;
        // Pairing cooldown after an Allow is two seconds.
        tokio::time::sleep(Duration::from_millis(2100)).await;
        let second_token = pair(handle.port()).await;
        assert_ne!(first_token, second_token);
        assert_eq!(handle.paired_browsers().len(), 1);

        let (status, _body) = http(
            handle.port(),
            &get("/v1/jobs", &format!("Authorization: Bearer {first_token}\r\n")),
        )
        .await;
        assert_eq!(status, 401, "the replaced token is dead");
        let (status, _body) = http(
            handle.port(),
            &get("/v1/jobs", &format!("Authorization: BEARER {second_token}\r\n")),
        )
        .await;
        assert_eq!(status, 200, "the new token works, scheme case aside");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn bidi_and_zero_width_label_chars_are_stripped() {
        let (handle, host, dir) = start(ApproveMode::Allow).await;
        let label = "Chrome\u{202e}evil\u{200b}\u{2066}x\u{200f}";
        let (status, _body) = pair_as(
            handle.port(),
            label,
            Some("chrome-extension://abcdefghijklmnopabcdefghijklmnop"),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(handle.paired_browsers()[0].browser, "Chromeevilx");
        assert!(host.calls().iter().any(|call| call.starts_with("pair:Chromeevilx")));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn same_label_from_a_different_origin_keeps_both_tokens() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let first = pair(handle.port()).await;
        tokio::time::sleep(Duration::from_millis(2100)).await;
        let (status, body) = pair_as(
            handle.port(),
            "Chrome",
            Some("chrome-extension://ponmlkjihgfedcbaponmlkjihgfedcba"),
        )
        .await;
        assert_eq!(status, 200, "pair body: {body}");
        let second = body["token"].as_str().expect("token issued").to_string();
        let views = handle.paired_browsers();
        assert_eq!(views.len(), 2);
        assert_eq!(
            views[0].origin_id.as_deref(),
            Some("abcdefghijklmnopabcdefghijklmnop")
        );
        assert_eq!(
            views[1].origin_id.as_deref(),
            Some("ponmlkjihgfedcbaponmlkjihgfedcba")
        );
        assert_eq!(jobs_status(handle.port(), &first).await, 200, "first token survives");
        assert_eq!(jobs_status(handle.port(), &second).await, 200);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn no_origin_pair_does_not_replace_an_extension_pair() {
        let (handle, host, dir) = start(ApproveMode::Allow).await;
        let first = pair(handle.port()).await;
        tokio::time::sleep(Duration::from_millis(2100)).await;
        let (status, body) = pair_as(handle.port(), "Chrome", None).await;
        assert_eq!(status, 200, "pair body: {body}");
        let second = body["token"].as_str().expect("token issued").to_string();
        let views = handle.paired_browsers();
        assert_eq!(views.len(), 2);
        assert_eq!(
            views[0].origin_id.as_deref(),
            Some("abcdefghijklmnopabcdefghijklmnop")
        );
        assert_eq!(views[1].origin_id, None, "no Origin means unverified");
        assert!(
            host.calls().iter().any(|call| call == "pair:Chrome:unverified"),
            "the prompt was told the identity is unverified: {:?}",
            host.calls()
        );
        assert_eq!(jobs_status(handle.port(), &first).await, 200, "extension token survives");
        assert_eq!(jobs_status(handle.port(), &second).await, 200);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn legacy_entries_are_distinct_from_no_origin_entries() {
        // A store file from before origin binding: no originId
        // field, no legacy marker. Both entries must load as
        // legacy, with their tokens still valid.
        let dir = std::env::temp_dir().join(format!(
            "thunderlink-legacy-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("link-tokens.json");
        let old_file = json!({
            "browsers": [
                {
                    "id": "legacy-chrome",
                    "browser": "Chrome",
                    "extensionVersion": "0.3.15",
                    "tokenHash": hash_token("legacy-chrome-token"),
                    "pairedAtMs": 1,
                    "lastSeenMs": 1
                },
                {
                    "id": "legacy-firefox",
                    "browser": "Firefox",
                    "extensionVersion": "0.3.15",
                    "tokenHash": hash_token("legacy-firefox-token"),
                    "pairedAtMs": 1,
                    "lastSeenMs": 1
                }
            ]
        });
        std::fs::write(&path, old_file.to_string()).expect("write old store");
        let mut store = TokenStore::load(path.clone());
        let views = store.views();
        assert_eq!(views.len(), 2);
        assert!(views.iter().all(|view| view.legacy), "old entries load as legacy");
        assert!(views.iter().all(|view| view.origin_id.is_none()));
        assert_eq!(store.verify("legacy-chrome-token").as_deref(), Some("legacy-chrome"));

        // A no-Origin pairing under the same label gets its own
        // entry and must not kill the legacy one. Repeating it
        // replaces only the earlier no-Origin entry.
        let (_id, first_no_origin) =
            store.issue("Chrome", "0.3.16", None).expect("no-origin issue");
        assert_eq!(store.views().len(), 3);
        assert_eq!(
            store.verify("legacy-chrome-token").as_deref(),
            Some("legacy-chrome"),
            "no-Origin pairing leaves the legacy token valid"
        );
        let (_id, second_no_origin) =
            store.issue("Chrome", "0.3.16", None).expect("no-origin reissue");
        assert_eq!(store.views().len(), 3, "no-Origin entry replaced, legacy kept");
        assert_eq!(store.verify(&first_no_origin), None);
        assert!(store.verify(&second_no_origin).is_some());
        assert_eq!(store.verify("legacy-chrome-token").as_deref(), Some("legacy-chrome"));
        let no_origin_view = store
            .views()
            .into_iter()
            .find(|view| view.origin_id.is_none() && !view.legacy)
            .expect("no-Origin entry is not legacy");
        assert_eq!(no_origin_view.browser, "Chrome");

        // The real extension re-pairing from its origin retires
        // the legacy entry under the same label, so the old
        // token does not stay valid beside the bound one. The
        // no-Origin entry and the other label's legacy entry
        // are untouched.
        let (_id, bound) = store
            .issue(
                "Chrome",
                "0.3.16",
                Some("abcdefghijklmnopabcdefghijklmnop"),
            )
            .expect("origin issue");
        assert_eq!(store.verify("legacy-chrome-token"), None, "legacy token retired");
        assert!(store.verify(&bound).is_some());
        assert!(store.verify(&second_no_origin).is_some(), "no-Origin entry kept");
        assert_eq!(
            store.verify("legacy-firefox-token").as_deref(),
            Some("legacy-firefox"),
            "a different label's legacy entry is untouched"
        );
        let views = store.views();
        assert_eq!(views.len(), 3);
        assert_eq!(views.iter().filter(|view| view.legacy).count(), 1);

        // The marker persists: reloading keeps legacy and
        // no-Origin entries distinct.
        let reloaded = TokenStore::load(path);
        let views = reloaded.views();
        assert_eq!(views.iter().filter(|view| view.legacy).count(), 1);
        assert_eq!(
            views
                .iter()
                .filter(|view| view.origin_id.is_none() && !view.legacy)
                .count(),
            1
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn audio_only_ytdlp_pick_and_duplicate_host_header() {
        let (handle, host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let auth = format!("Authorization: Bearer {token}\r\n");

        // Audio-only pick: audio id alone collapses to a bare audio
        // selector on the desktop side, so validation passes.
        let (status, _body) = http(
            handle.port(),
            &post(
                "/v1/download",
                &json!({
                    "kind": "ytdlp",
                    "pageUrl": "https://example.com/watch",
                    "audioRepresentationId": "140"
                }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert!(host.calls().iter().any(|call| call.starts_with("download:ytdlp:")));

        let (status, _body) = http(
            handle.port(),
            "GET /v1/health HTTP/1.1\r\nHost: evil.example\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert_eq!(status, 400, "duplicate Host is refused");
        let _ = std::fs::remove_dir_all(dir);
    }
    #[tokio::test]
    async fn subtitles_and_tool_actions_route_to_host() {
        let (handle, host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let auth = format!("Authorization: Bearer {token}\r\n");

        // Unauthenticated calls are refused before the host sees them.
        let (status, _body) = http(handle.port(), &get("/v1/tools/status", "")).await;
        assert_eq!(status, 401);
        let (status, _body) = http(
            handle.port(),
            &post("/v1/subtitles", &json!({ "url": "https://example.com/subs.m3u8" }), ""),
        )
        .await;
        assert_eq!(status, 401);
        let (status, _body) = http(
            handle.port(),
            &post("/v1/tools/ensure", &json!({ "tool": "ytdlp" }), ""),
        )
        .await;
        assert_eq!(status, 401);
        let (status, _body) = http(
            handle.port(),
            &post("/v1/tools/check-update", &json!({}), ""),
        )
        .await;
        assert_eq!(status, 401);

        let (status, body) = http(
            handle.port(),
            &post(
                "/v1/subtitles",
                &json!({ "playlistUrl": "https://example.com/subs.m3u8", "filename": "en.vtt" }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["data"]["path"], "/downloads/subtitles.vtt");

        let (status, body) = http(handle.port(), &get("/v1/tools/status", &auth)).await;
        assert_eq!(status, 200);
        assert_eq!(body["data"]["ytdlp"]["present"], true);
        assert_eq!(body["data"]["toolsDir"], "/tools");

        let (status, body) = http(
            handle.port(),
            &post("/v1/tools/ensure", &json!({ "tool": "deno" }), &auth),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["data"]["tool"], "deno");

        let (status, body) = http(
            handle.port(),
            &post("/v1/tools/check-update", &json!({}), &auth),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["data"]["message"], "yt-dlp is up to date");

        // Validation: unknown tool and a non-http subtitle URL.
        let (status, body) = http(
            handle.port(),
            &post("/v1/tools/ensure", &json!({ "tool": "ffmpeg" }), &auth),
        )
        .await;
        assert_eq!(status, 400);
        assert_eq!(body["error"], "Unknown tool");
        let (status, _body) = http(
            handle.port(),
            &post("/v1/subtitles", &json!({ "url": "file:///etc/passwd" }), &auth),
        )
        .await;
        assert_eq!(status, 400);

        let calls = host.calls();
        assert!(calls.iter().any(|call| call == "subtitles:https://example.com/subs.m3u8"));
        assert!(calls.iter().any(|call| call == "tools-status"));
        assert!(calls.iter().any(|call| call == "ensure-tool:deno"));
        assert!(calls.iter().any(|call| call == "check-update"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn live_flag_and_inspect_error_detail() {
        let (handle, host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let auth = format!("Authorization: Bearer {token}\r\n");

        let (status, _body) = http(
            handle.port(),
            &post(
                "/v1/download",
                &json!({
                    "kind": "hls",
                    "url": "https://example.com/variant.m3u8",
                    "masterUrl": "https://example.com/master.m3u8",
                    "live": true,
                    "filename": "stream.ts"
                }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 200);
        assert!(host.calls().iter().any(|call| {
            call == "download:hls:https://example.com/variant.m3u8::live=true:master=https://example.com/master.m3u8"
        }));

        // Live on a non-HLS kind is refused, never silently dropped.
        let (status, _body) = http(
            handle.port(),
            &post(
                "/v1/download",
                &json!({ "kind": "direct", "url": "https://example.com/file.bin", "live": true }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 400);

        // Inspect failures carry the detail beside the plain label.
        let (status, body) = http(
            handle.port(),
            &post(
                "/v1/inspect",
                &json!({ "kind": "video", "url": "https://example.com/inspect-fail.m3u8" }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 500);
        assert_eq!(body["error"], "This page needs a login");
        assert_eq!(body["detail"], "HTTP 403 from the page");
        let _ = std::fs::remove_dir_all(dir);
    }

    fn hex_decode(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex"))
            .collect()
    }

    fn hex_encode(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    // Independent HMAC-SHA256 for checking server proofs, written
    // from RFC 2104 so the test does not just mirror the code
    // under test.
    fn test_hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
        let mut block = [0u8; 64];
        if key.len() > 64 {
            block[..32].copy_from_slice(&Sha256::digest(key));
        } else {
            block[..key.len()].copy_from_slice(key);
        }
        let inner: Vec<u8> = block.iter().map(|byte| byte ^ 0x36).collect();
        let outer: Vec<u8> = block.iter().map(|byte| byte ^ 0x5c).collect();
        let inner_hash = Sha256::digest([inner.as_slice(), message].concat());
        Sha256::digest([outer.as_slice(), inner_hash.as_slice()].concat()).to_vec()
    }

    async fn challenge(port: u16, browser_id: &str, nonce: &str) -> (u16, Value) {
        http(
            port,
            &post(
                "/v1/challenge",
                &json!({ "browserId": browser_id, "nonce": nonce }),
                "Origin: chrome-extension://abcdefghijklmnopabcdefghijklmnop\r\n",
            ),
        )
        .await
    }

    #[tokio::test]
    async fn pair_proof_key_answers_the_challenge() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let (status, body) = pair_as(
            handle.port(),
            "Chrome",
            Some("chrome-extension://abcdefghijklmnopabcdefghijklmnop"),
        )
        .await;
        assert_eq!(status, 200, "pair body: {body}");
        let browser_id = body["browserId"].as_str().expect("browser id").to_string();
        let proof_key = body["serverProofKey"]
            .as_str()
            .expect("pairing returns a server proof key")
            .to_string();
        assert_eq!(proof_key.len(), 64, "proof key is 32 bytes of hex");

        let nonce = "0123456789abcdef".repeat(4);
        let (status, answer) = challenge(handle.port(), &browser_id, &nonce).await;
        assert_eq!(status, 200, "challenge body: {answer}");
        let expected = hex_encode(&test_hmac_sha256(
            &hex_decode(&proof_key),
            format!("thunderload-link-challenge-v1:{nonce}").as_bytes(),
        ));
        assert_eq!(answer["proof"], expected);

        // A fresh nonce earns a fresh proof, and another pairing
        // id cannot produce this pairing's proof.
        let other_nonce = "fedcba9876543210".repeat(4);
        let (_status, other) = challenge(handle.port(), &browser_id, &other_nonce).await;
        assert_ne!(other["proof"], expected);
        let (_status, stranger) =
            challenge(handle.port(), "123e4567-e89b-12d3-a456-426614174000", &nonce).await;
        assert_ne!(stranger["proof"], expected);

        // A malformed nonce is refused, never answered.
        let (status, _answer) = challenge(handle.port(), &browser_id, "not-hex").await;
        assert_eq!(status, 400);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn server_identity_survives_a_restart() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let (status, body) = pair_as(
            handle.port(),
            "Chrome",
            Some("chrome-extension://abcdefghijklmnopabcdefghijklmnop"),
        )
        .await;
        assert_eq!(status, 200, "pair body: {body}");
        let browser_id = body["browserId"].as_str().expect("browser id").to_string();
        let proof_key = body["serverProofKey"].as_str().expect("proof key").to_string();
        let nonce = "0123456789abcdef".repeat(4);
        let (_status, before) = challenge(handle.port(), &browser_id, &nonce).await;

        // A second server over the same store files is the app
        // after a restart: same identity, same proof, and the
        // identity file beside the token store holds no proof key.
        let identity_file = dir.join("link-server-identity.json");
        let stored = std::fs::read_to_string(&identity_file).expect("identity file");
        assert!(stored.contains("secretHash"), "identity stored hashed: {stored}");
        assert!(!stored.contains(&proof_key), "proof key is derived, not stored");
        let config = LinkServerConfig {
            port: 0,
            token_store_path: dir.join("link-tokens.json"),
            app_version: "0.3.16-test".to_string(),
            pair_timeout: Duration::from_secs(5),
        };
        let restarted =
            start_link_server(config, StubHost::new(ApproveMode::Allow)).expect("server binds");
        let (status, after) = challenge(restarted.port(), &browser_id, &nonce).await;
        assert_eq!(status, 200);
        assert_eq!(after["proof"], before["proof"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn hmac_sha256_matches_the_rfc_vector() {
        // RFC 4231 test case 1.
        let proof = hmac_sha256(&[0x0b; 20], b"Hi There");
        assert_eq!(
            hex_encode(&proof),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    #[test]
    fn clean_label_strips_direction_and_zero_width_chars() {
        let mut disguises: Vec<char> = vec![
            '\u{202a}', '\u{202b}', '\u{202c}', '\u{202d}', '\u{202e}',
            '\u{2066}', '\u{2067}', '\u{2068}', '\u{2069}',
            '\u{200e}', '\u{200f}', '\u{200b}', '\u{200c}', '\u{200d}',
            '\u{2060}', '\u{feff}', '\u{0007}',
            '\u{061c}', '\u{180e}', '\u{034f}', '\u{00ad}',
            '\u{3164}', '\u{ffa0}', '\u{e0001}',
        ];
        // Every character in each stripped range, not just the
        // ends, so a range typo cannot leave a gap.
        for range in [
            0x2061..=0x2064,
            0x206a..=0x206f,
            0xfff9..=0xfffb,
            0xfe00..=0xfe0f,
            0xe0100..=0xe01ef,
            0xe0020..=0xe007f,
        ] {
            disguises.extend(range.filter_map(char::from_u32));
        }
        for disguise in disguises {
            assert_eq!(
                clean_label(&format!("Ch{disguise}rome"), 64),
                "Chrome",
                "U+{:04X} must be stripped",
                disguise as u32
            );
        }
        assert_eq!(clean_label("  Firefox  ", 64), "Firefox");
    }

    #[test]
    fn origin_extension_id_reads_only_plausible_ids() {
        assert_eq!(
            origin_extension_id(Some("chrome-extension://abcdefghijklmnopabcdefghijklmnop"))
                .as_deref(),
            Some("abcdefghijklmnopabcdefghijklmnop")
        );
        assert_eq!(
            origin_extension_id(Some(
                "moz-extension://123e4567-e89b-12d3-a456-426614174000"
            ))
            .as_deref(),
            Some("123e4567-e89b-12d3-a456-426614174000")
        );
        assert_eq!(origin_extension_id(None), None);
        assert_eq!(origin_extension_id(Some("https://evil.example")), None);
        assert_eq!(origin_extension_id(Some("chrome-extension://")), None);
        assert_eq!(
            origin_extension_id(Some("chrome-extension://not an id!")),
            None
        );
        assert_eq!(
            origin_extension_id(Some("chrome-extension://../../etc")),
            None
        );
    }

    #[test]
    fn link_error_from_engine_error_carries_detail_and_tools_missing() {
        let missing = anyhow::Error::new(crate::ytdlp::ToolsMissing {
            tools: vec![crate::ytdlp::YtDlpTool::YtDlp],
        });
        let error = LinkError::from_engine_error(&missing);
        assert_eq!(error.tools_missing, vec!["ytdlp".to_string()]);
        assert!(error.error.contains("yt-dlp"), "label names the tool: {}", error.error);

        let chained = anyhow::anyhow!("dns lookup failed").context("Could not start");
        let error = LinkError::from_engine_error(&chained);
        assert_eq!(error.error, "Could not start");
        assert_eq!(error.detail.as_deref(), Some("dns lookup failed"));
        assert!(error.tools_missing.is_empty());
    }

    #[tokio::test]
    async fn download_start_error_carries_detail_and_tools_missing() {
        let (handle, _host, dir) = start(ApproveMode::Allow).await;
        let token = pair(handle.port()).await;
        let auth = format!("Authorization: Bearer {token}\r\n");

        // A start that fails before spawning (the tool vanished
        // after the inspect) answers with the same error shape an
        // inspect failure uses, so the extension can show the
        // consent UI instead of a plain label.
        let (status, body) = http(
            handle.port(),
            &post(
                "/v1/download",
                &json!({
                    "kind": "ytdlp",
                    "url": "https://example.com/start-fail",
                    "formatSelector": "best",
                    "filename": "video.mp4"
                }),
                &auth,
            ),
        )
        .await;
        assert_eq!(status, 500);
        assert_eq!(body["error"], "Missing download helper: yt-dlp");
        assert_eq!(body["detail"], "yt-dlp is not in the tools folder");
        assert_eq!(body["toolsMissing"], json!(["ytdlp"]));
        let _ = std::fs::remove_dir_all(dir);
    }

}
