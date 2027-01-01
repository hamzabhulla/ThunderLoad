//! yt-dlp routing (on-demand tools).
//!
//! YouTube's desktop web client serves SABR over UMP: `adaptiveFormats`
//! arrive without a `url`, so no sniffer — however good — can produce a
//! downloadable YouTube URL. yt-dlp is the extractor layer that can: it
//! asks YouTube's InnerTube API with a player client that still returns
//! direct URLs. The same routing covers the other API-driven social
//! sites (Instagram, TikTok, X, Facebook, Reddit, Twitch, Vimeo).
//!
//! Neither tool is bundled, so the installer stays ~5 MB. yt-dlp
//! and Deno download on first use,
//! with explicit user consent (the download button IS the consent —
//! never a silent background fetch), visible progress, and SHA256
//! verification against the pinned hashes below before use.
//!
//! Licenses: yt-dlp is Unlicense (public domain) and Deno is MIT.
//! Nothing is bundled, so the license facts live here, where the
//! tools are resolved.
//!
//! Player-client chain (measured live 2026-11-17 on Big Buck Bunny,
//! `aqz-KE-bpKQ`): `default,android_vr` returns 54 formats up to
//! 2160p with real googlevideo URLs; the android_vr-led chain alone
//! returns 5 formats capped at 360p (format 18 muxed). So the web
//! client goes first while a JS runtime exists, and android_vr is the
//! fallback when it does not. The chain is one constant — when YouTube
//! moves, the fix is a constant change, not a rewrite.
//!
//! Direct download, not extract-only: yt-dlp downloads the video
//! itself. Extract-only would hand the engine signed googlevideo URLs
//! that expire in 60–180 s and force the engine to re-implement
//! fragment downloading, which duplicates the media engine.

use anyhow::{anyhow, Context, Result};
use crate::download::{
    download_url_resumable_with_connections, partial_download_metadata_path,
    partial_download_path, DownloadControl, DownloadOutcome, DownloadProgress,
    GlobalRateLimiter, DEFAULT_RESUMABLE_CONNECTIONS,
};
use crate::session::SessionHeaders;
use crate::video::{SubtitleVariant, VideoVariant};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command as TokioCommand;
use tokio::sync::{mpsc, watch};

/// Pinned yt-dlp release. Never float to "latest" at build time — a
/// release must be reproducible. The pin is a compile-time const: the
/// updater (check_ytdlp_update) does NOT move it. It downloads the
/// latest release itself and verifies it against that release's
/// published SHA2-256SUMS before installing, the same way the Deno
/// updater verifies against the published .sha256sum; the installed
/// hash is then recorded in the sidecar (see verify_tool_on_disk).
/// The pin moves the download URL and the expected hash of a FRESH
/// download; after an update, the on-disk version (from
/// `yt-dlp --version`) and the sidecar are authoritative, not this
/// const.
pub const YTDLP_VERSION: &str = "2026.10.26";
/// SHA256 of yt-dlp.exe 2026.10.26 (Windows x64 standalone), from the
/// release's published SHA2-256SUMS — verified live 2026-11-17.
/// The Linux/macOS assets are different bytes with different hashes;
/// their pins are the `YTDLP_LINUX_SHA256` / `YTDLP_MACOS_SHA256`
/// consts below — see `YtDlpTool::pinned_sha256`.
pub const YTDLP_EXE_SHA256: &str =
    "f5389d3698ecde4ef06f4e6b1ce0294fe9ac1396228c8990b8d3416d6d177a7d";
/// SHA256 of yt-dlp_linux 2026.10.26, from the release's published
/// SHA2-256SUMS — verified live 2026-11-19: the asset was downloaded
/// from the release and hashed, and the hash matches the sums file.
pub const YTDLP_LINUX_SHA256: &str =
    "767ba9dce7052aa196f8b12652f433d76de128ba168966fa84b6394d5e6c6795";
/// SHA256 of yt-dlp_macos 2026.10.26, same source and verification
/// as the Linux pin (asset downloaded and hashed 2026-11-19).
pub const YTDLP_MACOS_SHA256: &str =
    "0f922c15ccc0b83eefa1c8bc9104e434318c4bf16e408e1ee93b7745a6efe0aa";
/// Pinned Deno release (the JS runtime yt-dlp uses for YouTube's
/// signature deciphering since 2025.11.12).
pub const DENO_VERSION: &str = "2.9.8";
/// SHA256 of deno-x86_64-pc-windows-msvc.zip v2.9.8, from the release's
/// published .sha256sum file (PowerShell Get-FileHash format) —
/// verified live 2026-11-17. The Linux/macOS zips are different bytes
/// with different hashes; their pins are the `DENO_ZIP_*` consts
/// below — see `YtDlpTool::pinned_sha256`.
pub const DENO_ZIP_SHA256: &str =
    "cba84b26e0df5ae7f74fc66b86a95b866872a86292ebd84fa1e959927edd93bf";
/// SHA256 of deno-x86_64-unknown-linux-gnu.zip v2.9.8, from the
/// release's published .sha256sum file — verified live 2026-11-19:
/// the asset was downloaded from the release and hashed, and the
/// hash matches the .sha256sum file.
pub const DENO_ZIP_LINUX_SHA256: &str =
    "e890975bc2549807bbcc0b584ffafda72cc7c93349dd99c80483dd784f6c4609";
/// SHA256 of deno-aarch64-apple-darwin.zip v2.9.8, same source and
/// verification as the Linux pin (asset downloaded and hashed
/// 2026-11-19).
pub const DENO_ZIP_MACOS_AARCH64_SHA256: &str =
    "9f0bf660393da2eaff044cdc7444cb08c73f235849b61d224d825a194ce7c98e";
/// SHA256 of deno-x86_64-apple-darwin.zip v2.9.8, same source and
/// verification as the Linux pin (asset downloaded and hashed
/// 2026-11-19).
pub const DENO_ZIP_MACOS_X86_64_SHA256: &str =
    "4b2f5edd2639b7470f034238b321d7002d8dfb4726d8558f52c17afac370eb2c";
/// Player-client fallback chain, best quality first. See the module
/// docs for the live measurement behind this order.
pub const PLAYER_CLIENT_CHAIN: &str = "default,android_vr,tv,ios,web_safari";

/// Per-OS download URLs. yt-dlp ships one
/// standalone binary per OS (`yt-dlp.exe`, `yt-dlp_linux`,
/// `yt-dlp_macos`); Deno ships one zip per OS+arch.
const YTDLP_DOWNLOAD_URL_WINDOWS: &str =
    "https://github.com/yt-dlp/yt-dlp/releases/download/2026.10.26/yt-dlp.exe";
const YTDLP_DOWNLOAD_URL_LINUX: &str =
    "https://github.com/yt-dlp/yt-dlp/releases/download/2026.10.26/yt-dlp_linux";
const YTDLP_DOWNLOAD_URL_MACOS: &str =
    "https://github.com/yt-dlp/yt-dlp/releases/download/2026.10.26/yt-dlp_macos";
const DENO_DOWNLOAD_URL_WINDOWS: &str =
    "https://github.com/denoland/deno/releases/download/v2.9.8/deno-x86_64-pc-windows-msvc.zip";
const DENO_DOWNLOAD_URL_LINUX: &str =
    "https://github.com/denoland/deno/releases/download/v2.9.8/deno-x86_64-unknown-linux-gnu.zip";
const DENO_DOWNLOAD_URL_MACOS_AARCH64: &str =
    "https://github.com/denoland/deno/releases/download/v2.9.8/deno-aarch64-apple-darwin.zip";
const DENO_DOWNLOAD_URL_MACOS_X86_64: &str =
    "https://github.com/denoland/deno/releases/download/v2.9.8/deno-x86_64-apple-darwin.zip";
/// Approximate download sizes (bytes) shown with the consent UI so
/// the user knows what the tap fetches. Exact sizes come from the
/// download itself; these are the published release sizes.
pub const YTDLP_EXE_SIZE_BYTES: u64 = 23_575_744;
pub const DENO_ZIP_SIZE_BYTES: u64 = 42_917_472;

/// One of the two on-demand tools. Internal ids only — the UI renders
/// the plain display name ("yt-dlp" / "Deno") wherever it talks about
/// a download, the name is shown on both the
/// consent step and the progress step, never a generic label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum YtDlpTool {
    YtDlp,
    Deno,
}

impl YtDlpTool {
    /// Wire id, used in ThunderLink / Tauri payloads.
    pub fn id(self) -> &'static str {
        match self {
            YtDlpTool::YtDlp => "ytdlp",
            YtDlpTool::Deno => "deno",
        }
    }
    /// Plain name shown in the UI.
    pub fn display_name(self) -> &'static str {
        match self {
            YtDlpTool::YtDlp => "yt-dlp",
            YtDlpTool::Deno => "Deno",
        }
    }
    /// On-disk file name for this platform: the `.exe`
    /// suffix is Windows-only — Linux/macOS ship plain `yt-dlp`
    /// and `deno` binaries.
    pub fn file_name(self) -> &'static str {
        match self {
            YtDlpTool::YtDlp => {
                if cfg!(target_os = "windows") {
                    "yt-dlp.exe"
                } else {
                    "yt-dlp"
                }
            }
            YtDlpTool::Deno => {
                if cfg!(target_os = "windows") {
                    "deno.exe"
                } else {
                    "deno"
                }
            }
        }
    }
    /// Download URL for this platform's release asset.
    pub fn download_url(self) -> &'static str {
        match self {
            YtDlpTool::YtDlp => {
                if cfg!(target_os = "windows") {
                    YTDLP_DOWNLOAD_URL_WINDOWS
                } else if cfg!(target_os = "macos") {
                    YTDLP_DOWNLOAD_URL_MACOS
                } else {
                    YTDLP_DOWNLOAD_URL_LINUX
                }
            }
            YtDlpTool::Deno => {
                if cfg!(target_os = "windows") {
                    DENO_DOWNLOAD_URL_WINDOWS
                } else if cfg!(target_os = "macos") {
                    if cfg!(target_arch = "aarch64") {
                        DENO_DOWNLOAD_URL_MACOS_AARCH64
                    } else {
                        DENO_DOWNLOAD_URL_MACOS_X86_64
                    }
                } else {
                    DENO_DOWNLOAD_URL_LINUX
                }
            }
        }
    }
    /// The pinned SHA256 for this platform's download. Every
    /// platform has a pin now: the Windows pins were verified live
    /// 2026-11-17 and the Linux/macOS pins 2026-11-19 (each asset
    /// downloaded from its GitHub Release and hashed — the hashes
    /// match the releases' published .sha256sum files). A first
    /// install is therefore verified against the release hash on
    /// every platform, never trusted on first use. Deno's pin is
    /// the ZIP's hash, never the extracted exe's, so an installed
    /// Deno verifies against the sidecar recorded when the verified
    /// zip was unpacked; a Deno file with no sidecar is unverified
    /// and refused (see `read_expected_tool_hash`). A platform pin
    /// must never be
    /// "borrowed" for another platform's asset: the bytes differ,
    /// so the check would fail every download on that platform.
    /// `None` is only the fallback for a future platform with no
    /// pin recorded yet — today it is unreachable.
    pub fn pinned_sha256(self) -> Option<&'static str> {
        Some(match self {
            YtDlpTool::YtDlp => {
                if cfg!(target_os = "windows") {
                    YTDLP_EXE_SHA256
                } else if cfg!(target_os = "macos") {
                    YTDLP_MACOS_SHA256
                } else {
                    YTDLP_LINUX_SHA256
                }
            }
            YtDlpTool::Deno => {
                if cfg!(target_os = "windows") {
                    DENO_ZIP_SHA256
                } else if cfg!(target_os = "macos") {
                    if cfg!(target_arch = "aarch64") {
                        DENO_ZIP_MACOS_AARCH64_SHA256
                    } else {
                        DENO_ZIP_MACOS_X86_64_SHA256
                    }
                } else {
                    DENO_ZIP_LINUX_SHA256
                }
            }
        })
    }
    pub fn approx_size_bytes(self) -> u64 {
        match self {
            YtDlpTool::YtDlp => YTDLP_EXE_SIZE_BYTES,
            YtDlpTool::Deno => DENO_ZIP_SIZE_BYTES,
        }
    }
    pub fn from_id(id: &str) -> Option<Self> {
        match id {
            "ytdlp" | "yt-dlp" => Some(YtDlpTool::YtDlp),
            "deno" => Some(YtDlpTool::Deno),
            _ => None,
        }
    }
}

/// Returned when a tool is needed but not on disk. The caller turns
/// this into the consent UI (named tool + direct download button) —
/// it is not a plain failure, so it is a typed error, not a string.
#[derive(Debug)]
pub struct ToolsMissing {
    pub tools: Vec<YtDlpTool>,
}

impl std::fmt::Display for ToolsMissing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.tools.iter().map(|tool| tool.display_name()).collect();
        write!(f, "Missing download helper: {}", names.join(", "))
    }
}

impl std::error::Error for ToolsMissing {}

/// Where on-demand tools live: `%LOCALAPPDATA%\ThunderLoad\tools` on
/// Windows, `~/.local/share/ThunderLoad/tools` elsewhere. Only a
/// tool ThunderLoad downloaded and verified, or the exact pinned
/// yt-dlp, is picked up from here: anything else in the folder is
/// unverified and never executed, so a swapped or planted binary
/// cannot run through an inspect or download.
/// `THUNDERLOAD_TOOLS_DIR` overrides the location (tests use it).
pub fn tools_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("THUNDERLOAD_TOOLS_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir);
        }
    }
    #[cfg(target_os = "windows")]
    {
        if let Ok(local) = std::env::var("LOCALAPPDATA") {
            if !local.trim().is_empty() {
                return PathBuf::from(local).join("ThunderLoad").join("tools");
            }
        }
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join(".local").join("share").join("ThunderLoad").join("tools")
}

pub fn tool_path(tool: YtDlpTool) -> PathBuf {
    tools_dir().join(tool.file_name())
}

pub fn tool_present(tool: YtDlpTool) -> bool {
    tool_path(tool).is_file()
}

/// Status of one tool, for Settings / the consent UI. `version` is
/// the tool's own reported version when it runs, else None. `verified`
/// says the file on disk matches its expected SHA256 (pinned hash, or
/// the hash recorded when it was downloaded / updated) — a present but
/// unverified tool is never executed.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolStatus {
    pub tool: YtDlpTool,
    pub present: bool,
    pub verified: bool,
    pub version: Option<String>,
    pub path: String,
}

pub async fn tool_status(tool: YtDlpTool) -> ToolStatus {
    let present = tool_present(tool);
    let verified = if present {
        verify_tool_on_disk(tool).await.is_ok()
    } else {
        false
    };
    let version = if present && verified {
        // Already verified above: run --version without hashing the
        // binary a second time.
        run_tool_version(tool).await.as_deref().map(version_label)
    } else {
        None
    };
    ToolStatus {
        tool,
        present,
        verified,
        version,
        path: tool_path(tool).to_string_lossy().to_string(),
    }
}

fn hidden_tokio_command<S: AsRef<std::ffi::OsStr>>(program: S) -> TokioCommand {
    #[cfg(target_os = "windows")]
    let std_command = {
        use std::os::windows::process::CommandExt;
        let mut std_command = std::process::Command::new(program);
        std_command.creation_flags(0x08000000); // CREATE_NO_WINDOW
        std_command
    };
    #[cfg(unix)]
    let std_command = {
        use std::os::unix::process::CommandExt;
        let mut std_command = std::process::Command::new(program);
        std_command.process_group(0);
        std_command
    };
    #[cfg(not(any(target_os = "windows", unix)))]
    let std_command = std::process::Command::new(program);
    let mut command = TokioCommand::from(std_command);
    command.stdin(std::process::Stdio::null());
    command.kill_on_drop(true);
    command
}

async fn rename_tool_with_retry(from: &Path, to: &Path) -> std::io::Result<()> {
    let mut last_err = None;
    for attempt in 0..8u64 {
        match tokio::fs::rename(from, to).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                // Windows rename fails when the destination exists, so
                // the old binary is removed only after a rename has
                // actually failed for that reason — never up front.
                // A rename that keeps failing for any other reason
                // (locked file, missing source) leaves the old tool
                // in place instead of deleting it. Unix rename(2)
                // replaces atomically and never needs the delete.
                // ERROR_FILE_EXISTS (80) / ERROR_ALREADY_EXISTS (183)
                // are checked by raw code as well as kind, so the
                // gate does not depend on the kind mapping.
                #[cfg(target_os = "windows")]
                if err.kind() == std::io::ErrorKind::AlreadyExists
                    || matches!(err.raw_os_error(), Some(80) | Some(183))
                {
                    let _ = tokio::fs::remove_file(to).await;
                }
                last_err = Some(err);
                tokio::time::sleep(std::time::Duration::from_millis(50 * (attempt + 1))).await;
            }
        }
    }
    Err(last_err.unwrap_or_else(|| std::io::Error::new(std::io::ErrorKind::Other, "rename failed")))
}

/// Run `<tool> --version` and return its output. Callers must have
/// verified the tool first (`verify_tool_on_disk`): a binary swapped
/// in after install must not run, even for --version. Times out: a
/// hung tool must not hang the caller (Settings, the update check)
/// forever. Kept separate from verification so `tool_status` hashes
/// the binary once, not twice.
async fn run_tool_version(tool: YtDlpTool) -> Option<String> {
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        hidden_tokio_command(tool_path(tool)).arg("--version").output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    // Deno prints several lines (deno, v8, typescript); only the
    // first names the tool version.
    let text = String::from_utf8_lossy(&output.stdout);
    let first = text.lines().next().unwrap_or("").trim().to_string();
    if first.is_empty() {
        None
    } else {
        Some(first)
    }
}

/// The dotted version inside a `--version` line: yt-dlp prints just
/// "2026.10.26", Deno prints "deno 2.9.8 (stable, ...)". None when no
/// token looks like a version, so callers never compare garbage.
fn parse_dotted_version(text: &str) -> Option<Vec<u64>> {
    text.split_whitespace().find_map(|token| {
        let token = token.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '.');
        let token = token.strip_prefix('v').unwrap_or(token);
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() < 2 || parts.iter().any(|part| part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit())) {
            return None;
        }
        parts.iter().map(|part| part.parse::<u64>().ok()).collect()
    })
}

/// Display form of a `--version` line: the bare version when one
/// parses ("2.9.8"), else the line itself.
fn version_label(text: &str) -> String {
    match parse_dotted_version(text) {
        Some(parts) => parts.iter().map(u64::to_string).collect::<Vec<_>>().join("."),
        None => text.trim().to_string(),
    }
}

/// Order two dotted versions, padding the shorter with zeros.
fn compare_versions(left: &[u64], right: &[u64]) -> std::cmp::Ordering {
    for index in 0..left.len().max(right.len()) {
        let order = left.get(index).copied().unwrap_or(0).cmp(&right.get(index).copied().unwrap_or(0));
        if order != std::cmp::Ordering::Equal {
            return order;
        }
    }
    std::cmp::Ordering::Equal
}

/// One progress event while a tool downloads. The UI renders the
/// tool's plain name with these numbers ("yt-dlp download ho raha
/// hai — 45% — 1.2 MB/s · 12 s bacha"); the event itself carries the
/// wire id. Speed and ETA come from the engine (see
/// `ToolSpeedTracker`): the desktop used to show a bare percent,
/// which reads as "stuck" on a slow connection.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDownloadProgress {
    pub tool: YtDlpTool,
    pub downloaded: u64,
    pub total: Option<u64>,
    pub percent: Option<f64>,
    /// Average bytes per second since the download started. None
    /// for the first 100 ms — one chunk in one millisecond would
    /// otherwise read as gigabytes per second.
    pub speed_bps: Option<u64>,
    /// Whole seconds left at the current average speed. None when
    /// the total is unknown or the speed is not known yet; 0 when
    /// the download is complete.
    pub eta_secs: Option<u64>,
}

/// Speed + ETA for a tool download, from the AVERAGE rate since the
/// download started — not an instantaneous sample. The average is
/// one steady number the user can sanity-check against the bytes
/// moved, instead of a figure that jumps with every chunk. It is a
/// plain struct over explicit instants (`update_at`) so tests can
/// drive it without sleeping.
struct ToolSpeedTracker {
    started_at: std::time::Instant,
}

impl ToolSpeedTracker {
    fn new() -> Self {
        Self {
            started_at: std::time::Instant::now(),
        }
    }

    /// Speed + ETA for a progress event at this moment.
    fn update(&self, downloaded: u64, total: Option<u64>) -> (Option<u64>, Option<u64>) {
        self.update_at(downloaded, total, std::time::Instant::now())
    }

    fn update_at(
        &self,
        downloaded: u64,
        total: Option<u64>,
        now: std::time::Instant,
    ) -> (Option<u64>, Option<u64>) {
        let elapsed = now.duration_since(self.started_at);
        if elapsed < std::time::Duration::from_millis(100) || downloaded == 0 {
            return (None, None);
        }
        let speed = downloaded as f64 / elapsed.as_secs_f64();
        if speed <= 0.0 {
            return (None, None);
        }
        let speed_bps = Some(speed as u64);
        let eta_secs = match total {
            Some(total) if total <= downloaded => Some(0),
            Some(total) => Some(((total - downloaded) as f64 / speed).ceil() as u64),
            None => None,
        };
        (speed_bps, eta_secs)
    }
}

/// Check a downloaded tool file against the SHA256 it must match
/// before it is installed: the compile-time pin for a first install,
/// the checksum published with the release for an update. A mismatch
/// refuses the file outright: the temp file is discarded by the
/// caller, nothing is installed, and any tool already in place is
/// untouched. `None` is only the fallback for a future platform
/// with no pin recorded yet: there the digest is accepted and
/// recorded in the sidecar at install time, so later launches
/// still verify the file. Trust on first use, not trust forever.
fn verify_tool_digest(tool: YtDlpTool, digest: &str, expected: Option<&str>) -> Result<()> {
    if let Some(expected) = expected {
        if digest != expected.to_ascii_lowercase() {
            return Err(anyhow!(
                "The {} download failed verification (SHA256 mismatch) — the file was discarded, nothing was installed",
                tool.display_name()
            ));
        }
    }
    Ok(())
}

/// On-disk trust: the tools live in a user-writable
/// folder, so a hash checked once at download time is not enough — a
/// binary swapped in afterwards would run unchecked, and a
/// user-dropped manual file was trusted on sight. Every launch
/// re-hashes the file before it is executed (cheap: ~50 ms for the
/// 23 MB yt-dlp, ~200 ms for the 100 MB Deno) and compares it with
/// the expected hash:
/// - a `.sha256` sidecar next to the tool (written when a verified
///   download or update is installed), if one exists;
/// - else the pinned hash for yt-dlp (recorded for every platform —
///   a yt-dlp file with no sidecar is checked against the pin);
/// - Deno has no pinned hash for the extracted exe (the pin is the
///   ZIP's hash), so a Deno file with no sidecar has no expected
///   hash and is refused. Recording whatever hash happens to be on
///   disk would verify the file against itself, so there is no
///   trust on first use: the copy is replaced by a verified
///   download from Settings instead.
fn tool_hash_sidecar_path(tool: YtDlpTool) -> PathBuf {
    tools_dir().join(format!(".{}.sha256", tool.file_name()))
}

fn read_expected_tool_hash(tool: YtDlpTool) -> Option<String> {
    if let Ok(text) = std::fs::read_to_string(tool_hash_sidecar_path(tool)) {
        let hash = text.trim().to_ascii_lowercase();
        if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Some(hash);
        }
    }
    match tool {
        YtDlpTool::YtDlp => tool.pinned_sha256().map(str::to_string),
        YtDlpTool::Deno => None,
    }
}

fn write_tool_hash_sidecar(tool: YtDlpTool, hash: &str) -> Result<()> {
    let path = tool_hash_sidecar_path(tool);
    std::fs::write(&path, hash)
        .with_context(|| format!("Could not write tool hash sidecar at {}", path.display()))
}

/// Stream-hash a file at an arbitrary path without loading it whole
/// into memory. The buffer is boxed on purpose: a 64 KiB inline
/// buffer lives in this async fn's state machine, and Tauri's IPC
/// layers copy that future by value several times on the way to
/// tokio::spawn. On Windows the main thread stack is 1 MiB; an inline
/// buffer here made the spawned future ~396 KiB and overflowed it
/// (STATUS_STACK_OVERFLOW opening Settings). A heap buffer keeps the
/// future small with the same 64 KiB read chunks.
async fn hash_file(path: &Path) -> Result<String> {
    use tokio::io::AsyncReadExt;
    let mut file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("Cannot read {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = Box::new([0u8; 65536]);
    loop {
        let n = file
            .read(&mut buf[..])
            .await
            .with_context(|| format!("Cannot read {}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Stream-hash a tool file without loading it whole into memory.
async fn hash_tool_file(tool: YtDlpTool) -> Result<String> {
    hash_file(&tool_path(tool)).await
}

/// Verify the tool on disk before it is executed. Missing → the typed
/// ToolsMissing error (the caller shows the consent UI). Present but
/// hash-mismatched → a plain error naming the tool and telling the
/// user to re-download it from Settings.
async fn verify_tool_on_disk(tool: YtDlpTool) -> Result<()> {
    if !tool_present(tool) {
        return Err(anyhow::Error::new(ToolsMissing { tools: vec![tool] }));
    }
    let hash = hash_tool_file(tool).await?;
    match read_expected_tool_hash(tool) {
        Some(expected) if hash == expected => Ok(()),
        Some(_) => Err(anyhow!(
            "The {} in your tools folder failed verification (SHA256 mismatch) — it may have been replaced. Re-download it from Settings.",
            tool.display_name()
        )),
        None => Err(anyhow!(
            "The {} in your tools folder could not be verified (no recorded SHA256), so it was not run. Re-download it from Settings.",
            tool.display_name()
        )),
    }
}

/// Verify a tool before a caller commits to work that needs it.
/// The link download-start path runs this first, so a tool that
/// vanished after the inspect fails the start call itself with
/// the typed ToolsMissing error the consent UI reads, instead of
/// failing inside the spawned download task where only a plain
/// label survives. The download itself verifies again before
/// executing, so this never replaces that check.
pub async fn verify_tool(tool: YtDlpTool) -> Result<()> {
    verify_tool_on_disk(tool).await
}

/// One in-process lock per tool, taken by `download_tool` for the
/// whole download+install. Two callers in one process can ask for
/// the same tool at once, the desktop Settings command and a
/// browser ensure-tool request, and without it both would
/// download into the same temp file. This stops same-process
/// double-runs; it does NOT stop two processes, which is why the
/// temp file is also unique per attempt below.
static TOOL_DOWNLOAD_LOCKS: std::sync::OnceLock<[tokio::sync::Mutex<()>; 2]> =
    std::sync::OnceLock::new();

fn tool_download_lock(tool: YtDlpTool) -> &'static tokio::sync::Mutex<()> {
    let locks = TOOL_DOWNLOAD_LOCKS
        .get_or_init(|| [tokio::sync::Mutex::new(()), tokio::sync::Mutex::new(())]);
    &locks[tool as usize]
}

/// Counter for unique per-attempt names: a PID alone is not enough
/// (one process can start two attempts), a counter alone is not
/// enough (two processes share nothing) — together they are unique.
static TOOL_TEMP_COUNTER: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// "pid-counter": unique per attempt in this process, and per
/// process across the machine — the two halves of every per-attempt
/// temp name (download temp file, Deno extract scratch dir).
fn attempt_suffix() -> String {
    let attempt = TOOL_TEMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{}-{}", std::process::id(), attempt)
}

/// A temp path no other attempt can share. The old fixed name
/// (`.deno.exe-download.tmp`) was the race: two overlapping Deno
/// downloads, desktop Settings and a browser ensure-tool
/// request, both `File::create` (truncate) the same
/// file, so the bytes on disk interleave while each caller's
/// in-memory hash still passes. Expand-Archive then reads the
/// corrupt on-disk zip and fails with "Could not unpack the Deno
/// download", even though the download itself was fine.
///
/// The extension is per tool, not cosmetic: Deno's temp MUST end
/// in `.zip` because Windows unpacks it with PowerShell
/// `Expand-Archive`, which only accepts `.zip` files — a `.tmp`
/// temp fails with "NotSupportedArchiveFileExtension" no matter
/// how good the bytes are. yt-dlp is an exe, never unpacked, so
/// its temp keeps the plain `.tmp` suffix.
fn unique_tool_temp_path(dir: &Path, tool: YtDlpTool) -> PathBuf {
    let extension = if tool == YtDlpTool::Deno { "zip" } else { "tmp" };
    dir.join(format!(
        ".{}-download-{}.{}",
        tool.file_name(),
        attempt_suffix(),
        extension
    ))
}

/// Fetch one tool's release file into `temp` with the engine's
/// multi-connection segmented downloader — the same path normal
/// downloads use — instead of a single sequential GET. A 22–41 MB
/// tool file over one connection crawls on a slow link and the UI
/// showed only a percent, so the download read as "stuck"; segmented
/// downloads use 8 connections and the progress events below carry
/// speed + ETA, so it reads as a download again.
///
/// Fallback: `download_url_resumable_with_connections` itself falls
/// back to its sequential checkpointed path when the server does not
/// support byte ranges (or the object is under 2 MiB) — the caller
/// does not choose. GitHub releases (the download source) support
/// ranges, so the segmented path is the normal case.
///
/// The transfer runs in a spawned task so its future lives on the
/// heap: awaiting the resumable downloader inline would inline its
/// state machine into this future, which Tauri copies by value on
/// the way to spawn — the same shape that overflowed the Windows
/// main-thread stack in the Settings crash (PR #47). Progress is
/// drained here and translated to `ToolDownloadProgress` events;
/// the channel closes when the transfer returns, which is also how
/// this function knows the transfer is done.
///
/// The caller hashes `temp` and installs it afterwards; this
/// function only fetches. While the transfer runs, a half-fetched
/// `temp` keeps its `.part` + `.meta.json` checkpoint; on any error
/// the caller (`download_tool`) deletes the temp and the checkpoint
/// with it — temp names are unique per attempt, so a retry gets a
/// fresh path and could never resume the old checkpoint anyway.
async fn download_tool_file(
    tool: YtDlpTool,
    url: &str,
    temp: &Path,
    progress_tx: Option<mpsc::UnboundedSender<ToolDownloadProgress>>,
) -> Result<()> {
    // No cancel path exists for tool downloads (the button tap is
    // the consent and the transfer is one-shot), so the control
    // channel stays Running for the whole transfer. The sender is
    // kept alive until the task returns: dropping it mid-transfer
    // would read as a host disconnect, not a cancel.
    let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
    // A fresh limiter, not the jobs' shared one: the user's speed
    // limit is for downloads, and a one-time ~63 MB tools fetch
    // must not be throttled by it — fast tools are the point.
    let rate_limiter = Arc::new(GlobalRateLimiter::new());
    let (engine_tx, mut engine_rx) = mpsc::unbounded_channel::<DownloadProgress>();
    let url = url.to_string();
    let temp_path = temp.to_path_buf();
    let fetch = tokio::spawn(async move {
        download_url_resumable_with_connections(
            &url,
            &temp_path,
            None,
            DEFAULT_RESUMABLE_CONNECTIONS,
            control_rx,
            rate_limiter,
            engine_tx,
        )
        .await
    });
    let tracker = ToolSpeedTracker::new();
    while let Some(event) = engine_rx.recv().await {
        if let Some(tx) = &progress_tx {
            let (speed_bps, eta_secs) = tracker.update(event.downloaded, event.total);
            let _ = tx.send(ToolDownloadProgress {
                tool,
                downloaded: event.downloaded,
                total: event.total,
                percent: event.percent,
                speed_bps,
                eta_secs,
            });
        }
    }
    drop(control_tx);
    let outcome = fetch
        .await
        .context("Tool download task failed")?
        .with_context(|| format!("Could not download {}", tool.display_name()))?;
    match outcome {
        DownloadOutcome::Completed => Ok(()),
        DownloadOutcome::Paused => Err(anyhow!(
            "The {} download was paused",
            tool.display_name()
        )),
        DownloadOutcome::Cancelled => Err(anyhow!(
            "The {} download was cancelled",
            tool.display_name()
        )),
    }
}

/// Remove a tool download's scratch files: the temp file plus the
/// resumable downloader's `.part` + `.meta.json` checkpoint next to
/// it. Runs on ANY `download_tool` failure after the temp is
/// created — download failure, hash failure, verification failure,
/// install failure — so a failed attempt leaves nothing behind.
/// (A corrupt checkpoint must not be resumed into the same corrupt
/// bytes on the next attempt, and with unique per-attempt temp
/// names a retry starts fresh regardless.)
fn remove_tool_download_scratch(temp: &Path) {
    let _ = std::fs::remove_file(temp);
    let _ = std::fs::remove_file(partial_download_path(temp));
    let _ = std::fs::remove_file(partial_download_metadata_path(temp));
}

/// Swap a staged, verified binary into place, keeping the old one
/// as a backup until the caller has checked the new install (hash
/// sidecar, verification, reported version). The old file is renamed
/// aside, never deleted first: a failed swap or a failed check puts
/// it back, and renaming a running binary is allowed on Windows
/// where deleting or overwriting it is not, so an update during a
/// download does not corrupt the copy that download is using.
/// Returns the backup path when there was an old install.
async fn swap_tool_into_place(tool: YtDlpTool, staged: &Path) -> Result<Option<PathBuf>> {
    let target = tool_path(tool);
    if !target.is_file() {
        rename_tool_with_retry(staged, &target)
            .await
            .with_context(|| format!("Cannot install {}", target.display()))?;
        return Ok(None);
    }
    let backup = tools_dir().join(format!(".{}-backup-{}", tool.file_name(), attempt_suffix()));
    tokio::fs::rename(&target, &backup).await.map_err(|error| {
        anyhow!(
            "Could not replace {}: {error}. A download using it may still be running; close it and try again. The installed copy was not changed.",
            target.display()
        )
    })?;
    match rename_tool_with_retry(staged, &target).await {
        Ok(()) => Ok(Some(backup)),
        Err(error) => {
            let _ = tokio::fs::rename(&backup, &target).await;
            Err(error).with_context(|| {
                format!("Cannot install {}; the previous copy was put back", target.display())
            })
        }
    }
}

/// Put the backup back after a post-swap check failed, restoring the
/// hash sidecar that belonged to it.
async fn restore_tool_backup(tool: YtDlpTool, backup: Option<PathBuf>, old_sidecar: Option<String>) {
    let target = tool_path(tool);
    let _ = tokio::fs::remove_file(&target).await;
    if let Some(backup) = backup {
        let _ = tokio::fs::rename(&backup, &target).await;
    }
    match old_sidecar {
        Some(text) => {
            let _ = std::fs::write(tool_hash_sidecar_path(tool), text);
        }
        None => {
            let _ = tokio::fs::remove_file(tool_hash_sidecar_path(tool)).await;
        }
    }
}

/// Finish an install whose staged binary is already verified:
/// swap it in, record its hash, re-verify from disk, and confirm
/// the version it reports when the caller knows which release it
/// fetched. Any failure after the swap restores the previous copy,
/// so a bad update never leaves a broken tool behind. Returns the
/// installed version label when the tool reports one.
async fn finish_tool_install(
    tool: YtDlpTool,
    staged: &Path,
    expected_version: Option<&[u64]>,
) -> Result<Option<String>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(staged, std::fs::Permissions::from_mode(0o755))
            .with_context(|| format!("Could not make {} executable", staged.display()))?;
    }
    let staged_hash = hash_file(staged).await?;
    let old_sidecar = std::fs::read_to_string(tool_hash_sidecar_path(tool)).ok();
    let backup = swap_tool_into_place(tool, staged).await?;
    let check: Result<Option<String>> = async {
        write_tool_hash_sidecar(tool, &staged_hash)?;
        verify_tool_on_disk(tool).await?;
        let reported = run_tool_version(tool).await;
        if let Some(expected) = expected_version {
            let matches = reported
                .as_deref()
                .and_then(parse_dotted_version)
                .is_some_and(|parts| compare_versions(&parts, expected) == std::cmp::Ordering::Equal);
            if !matches {
                return Err(anyhow!(
                    "The downloaded {} reports version {}, not the release that was fetched",
                    tool.display_name(),
                    reported.as_deref().map(version_label).unwrap_or_else(|| "unknown".to_string())
                ));
            }
        }
        Ok(reported.as_deref().map(version_label))
    }
    .await;
    match check {
        Ok(version) => {
            if let Some(backup) = backup {
                // Best effort: a still-running old binary cannot be
                // deleted on Windows. The hidden leftover is inert
                // and the next install sweeps it.
                let _ = tokio::fs::remove_file(backup).await;
            }
            Ok(version)
        }
        Err(error) => {
            restore_tool_backup(tool, backup, old_sidecar).await;
            Err(error.context(format!(
                "The new {} was not kept; the previous copy was restored",
                tool.display_name()
            )))
        }
    }
}

/// Remove backup leftovers from earlier installs whose old binary
/// was still running when the update finished. Best effort only.
fn sweep_tool_backups(tool: YtDlpTool) {
    let prefix = format!(".{}-backup-", tool.file_name());
    if let Ok(entries) = std::fs::read_dir(tools_dir()) {
        for entry in entries.flatten() {
            if entry.file_name().to_string_lossy().starts_with(&prefix) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

/// Download one tool release file, verify it against
/// `expected_sha256` (the compile-time pin for a first install, the
/// checksum published with the release for an update), and install
/// it. The caller holds the tool's download lock. Nothing already
/// installed is touched until the new file is downloaded and
/// verified, so an offline or partial download leaves the current
/// tool exactly as it was. Returns the installed version label.
async fn install_tool_from(
    tool: YtDlpTool,
    url: &str,
    expected_sha256: Option<&str>,
    expected_version: Option<&[u64]>,
    progress_tx: Option<mpsc::UnboundedSender<ToolDownloadProgress>>,
) -> Result<Option<String>> {
    let dir = tools_dir();
    tokio::fs::create_dir_all(&dir)
        .await
        .with_context(|| format!("Cannot create {}", dir.display()))?;
    sweep_tool_backups(tool);
    let temp = unique_tool_temp_path(&dir, tool);
    let result: Result<Option<String>> = async {
        download_tool_file(tool, url, &temp, progress_tx).await?;
        let digest = hash_file(&temp).await?;
        verify_tool_digest(tool, &digest, expected_sha256)?;
        match tool {
            YtDlpTool::YtDlp => finish_tool_install(tool, &temp, expected_version).await,
            YtDlpTool::Deno => {
                let scratch = extract_deno_to_scratch(&temp, &dir).await?;
                let staged = scratch.join(YtDlpTool::Deno.file_name());
                let installed = finish_tool_install(tool, &staged, expected_version).await;
                let _ = tokio::fs::remove_dir_all(&scratch).await;
                installed
            }
        }
    }
    .await;
    // Success or failure, the temp and its checkpoint go: on success
    // the binary was renamed out of it (yt-dlp) or unpacked from it
    // (Deno), on failure nothing may be resumed from corrupt bytes.
    remove_tool_download_scratch(&temp);
    result
}

/// What an ensure call actually did, so the UI can say "downloaded"
/// only when bytes were fetched and "already installed" when the
/// present, verified tool was left alone.
#[derive(Debug, Clone)]
pub struct ToolEnsureResult {
    pub path: PathBuf,
    pub downloaded: bool,
    pub version: Option<String>,
}

impl ToolEnsureResult {
    pub fn message(&self, tool: YtDlpTool) -> String {
        let version = self
            .version
            .as_deref()
            .map(|version| format!(" ({version})"))
            .unwrap_or_default();
        if self.downloaded {
            format!("{} downloaded and verified{version}.", tool.display_name())
        } else {
            format!(
                "{} is already installed{version}. Nothing was downloaded.",
                tool.display_name()
            )
        }
    }
}

/// Ensure a tool is on disk, downloading the pinned release first
/// when the caller already has consent (the progress channel is
/// `Some` only after the user tapped the download button). A present
/// tool that verifies is reported as already installed and is not
/// fetched again; a present tool that fails verification is replaced
/// only after the fresh download verifies, so a failed fetch never
/// deletes the copy that was there.
pub async fn ensure_tool_report(
    tool: YtDlpTool,
    progress_tx: Option<mpsc::UnboundedSender<ToolDownloadProgress>>,
) -> Result<ToolEnsureResult> {
    let _download_guard = tool_download_lock(tool).lock().await;
    if tool_present(tool) && verify_tool_on_disk(tool).await.is_ok() {
        return Ok(ToolEnsureResult {
            path: tool_path(tool),
            downloaded: false,
            version: run_tool_version(tool).await.as_deref().map(version_label),
        });
    }
    let version = install_tool_from(
        tool,
        tool.download_url(),
        tool.pinned_sha256(),
        None,
        progress_tx,
    )
    .await?;
    Ok(ToolEnsureResult {
        path: tool_path(tool),
        downloaded: true,
        version,
    })
}

pub async fn ensure_tool(
    tool: YtDlpTool,
    progress_tx: Option<mpsc::UnboundedSender<ToolDownloadProgress>>,
) -> Result<PathBuf> {
    Ok(ensure_tool_report(tool, progress_tx).await?.path)
}

/// Download one tool (yt-dlp or Deno) and install it into the tools
/// dir, unless a verified copy is already there. Kept for callers
/// that only need the path; `ensure_tool_report` says which of the
/// two happened.
pub async fn download_tool(
    tool: YtDlpTool,
    progress_tx: Option<mpsc::UnboundedSender<ToolDownloadProgress>>,
) -> Result<PathBuf> {
    ensure_tool(tool, progress_tx).await
}

/// Escape one value for a PowerShell single-quoted string: a literal
/// `'` is doubled (`''`). Without this, a tools-dir path containing
/// an apostrophe (e.g. `O'Brien`) breaks the Expand-Archive command.
/// Windows-only, like its only caller: without the gate the Linux
/// build warns that the function is never used.
#[cfg(target_os = "windows")]
fn powershell_quote(value: &str) -> String {
    value.replace('\'', "''")
}

/// Extract a verified Deno zip into a fresh scratch directory and
/// return it. Each attempt extracts into its own directory: two
/// attempts unpacking straight into the tools dir would race on the
/// same `deno.exe`, one overwriting a file the other is still
/// writing. The caller moves the one finished binary into place
/// and removes the scratch directory.
async fn extract_deno_to_scratch(zip: &Path, dir: &Path) -> Result<PathBuf> {
    let scratch = dir.join(format!(".deno-extract-{}", attempt_suffix()));
    let extracted = async {
        tokio::fs::create_dir_all(&scratch)
            .await
            .with_context(|| format!("Cannot create {}", scratch.display()))?;
        extract_deno_zip(zip, &scratch).await?;
        if !scratch.join(YtDlpTool::Deno.file_name()).is_file() {
            return Err(anyhow!(
                "The Deno download unpacked but {} was not found in it",
                YtDlpTool::Deno.file_name()
            ));
        }
        Ok(scratch.clone())
    }
    .await;
    if extracted.is_err() {
        let _ = tokio::fs::remove_dir_all(&scratch).await;
    }
    extracted
}

/// Install a verified Deno zip. The installed copy stays in place
/// until the new binary is unpacked and ready to swap in, so a
/// failed unpack leaves the working Deno untouched. On failure the
/// temp zip is deleted here; on success the caller deletes it.
/// Test-only: production installs go through `install_tool_from`,
/// which also records the hash and checks the reported version
/// before the backup is dropped.
#[cfg(test)]
async fn install_deno_zip(zip: &Path, dir: &Path) -> Result<()> {
    let scratch = match extract_deno_to_scratch(zip, dir).await {
        Ok(scratch) => scratch,
        Err(error) => {
            let _ = tokio::fs::remove_file(zip).await;
            return Err(error);
        }
    };
    let staged = scratch.join(YtDlpTool::Deno.file_name());
    let swapped = swap_tool_into_place(YtDlpTool::Deno, &staged).await;
    let _ = tokio::fs::remove_dir_all(&scratch).await;
    match swapped {
        Ok(backup) => {
            if let Some(backup) = backup {
                let _ = tokio::fs::remove_file(backup).await;
            }
            Ok(())
        }
        Err(error) => {
            let _ = tokio::fs::remove_file(zip).await;
            Err(error)
        }
    }
}

/// The extractor's stderr, for the failure message: `": <stderr>"`,
/// or empty when the extractor said nothing. Truncated — a wall of
/// PowerShell text would bury the message in the Settings UI.
fn unpack_error_detail(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let text = text.trim();
    if text.is_empty() {
        return String::new();
    }
    let text: String = text.chars().take(500).collect();
    format!(": {text}")
}

/// Extract the verified Deno zip into `dir`. Windows uses
/// PowerShell's Expand-Archive (always present); elsewhere `unzip`
/// is used. The zip holds the Deno binary at its top level
/// (`deno.exe` on Windows, `deno` elsewhere).
///
/// The extractor's stderr is captured and included in the failure:
/// the old `.status()` call threw it away, so every unpack failure
/// looked identical ("Could not unpack the Deno download") no matter
/// the cause — a corrupt zip, a locked file, a missing tool.
async fn extract_deno_zip(zip: &Path, dir: &Path) -> Result<()> {
    #[cfg(target_os = "windows")]
    {
        let ps_exe = std::env::var_os("SystemRoot")
            .map(PathBuf::from)
            .map(|root| root.join("System32").join("WindowsPowerShell").join("v1.0").join("powershell.exe"))
            .filter(|p| p.is_file())
            .unwrap_or_else(|| PathBuf::from("powershell.exe"));
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(120),
            hidden_tokio_command(&ps_exe)
                .args([
                    "-NoProfile",
                    "-NonInteractive",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-Command",
                    &format!(
                        "Expand-Archive -LiteralPath '{}' -DestinationPath '{}' -Force",
                        powershell_quote(&zip.display().to_string()),
                        powershell_quote(&dir.display().to_string())
                    ),
                ])
                .output(),
        )
        .await
        .map_err(|_| anyhow!("Unpacking the Deno download timed out after 120 seconds"))?
        .context("Could not unpack the Deno download")?;
        if !output.status.success() {
            let err_bytes = if output.stderr.is_empty() { &output.stdout } else { &output.stderr };
            return Err(anyhow!(
                "Could not unpack the Deno download{}",
                unpack_error_detail(err_bytes)
            ));
        }
        Ok(())
    }
    #[cfg(not(target_os = "windows"))]
    {
        let output = hidden_tokio_command("unzip")
            .args(["-o", "-j"])
            .arg(zip)
            .arg(YtDlpTool::Deno.file_name())
            .arg("-d")
            .arg(dir)
            .output()
            .await
            .context("Could not unpack the Deno download (unzip is required)")?;
        if !output.status.success() {
            return Err(anyhow!(
                "Could not unpack the Deno download{}",
                unpack_error_detail(&output.stderr)
            ));
        }
        Ok(())
    }
}

/// The Deno release asset for this platform, the same file the
/// pinned download URL names.
fn deno_asset_name() -> &'static str {
    if cfg!(target_os = "windows") {
        "deno-x86_64-pc-windows-msvc.zip"
    } else if cfg!(target_os = "macos") {
        if cfg!(target_arch = "aarch64") {
            "deno-aarch64-apple-darwin.zip"
        } else {
            "deno-x86_64-apple-darwin.zip"
        }
    } else {
        "deno-x86_64-unknown-linux-gnu.zip"
    }
}

/// Read the latest stable Deno release from the GitHub API reply:
/// a strict `vX.Y.Z` tag and both this platform's zip and its
/// published .sha256sum among the assets. Anything else is refused
/// before a byte is downloaded, and the download URLs are built
/// from the validated tag here, never taken from the reply.
fn parse_deno_latest_release(reply: &serde_json::Value) -> Result<(String, Vec<u64>)> {
    let tag = reply["tag_name"].as_str().unwrap_or_default();
    let version = tag.strip_prefix('v').unwrap_or_default();
    let parts: Vec<u64> = version
        .split('.')
        .map(|part| {
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                return Err(anyhow!("unexpected Deno release tag {tag:?}"));
            }
            part.parse::<u64>()
                .map_err(|_| anyhow!("unexpected Deno release tag {tag:?}"))
        })
        .collect::<Result<Vec<u64>>>()?;
    if parts.len() != 3 {
        return Err(anyhow!("unexpected Deno release tag {tag:?}"));
    }
    let asset = deno_asset_name();
    let names: Vec<&str> = reply["assets"]
        .as_array()
        .map(|assets| assets.iter().filter_map(|item| item["name"].as_str()).collect())
        .unwrap_or_default();
    if !names.contains(&asset) || !names.contains(&format!("{asset}.sha256sum").as_str()) {
        return Err(anyhow!(
            "The latest Deno release ({version}) has no {asset} with a published checksum for this platform"
        ));
    }
    Ok((version.to_string(), parts))
}

/// The one SHA256 in a published .sha256sum file. Deno publishes
/// PowerShell Get-FileHash output on Windows and a plain
/// "hash  filename" line elsewhere; both hold exactly one 64-hex
/// token. Zero or several different hashes means the file is not
/// what it claims to be, and the update stops.
fn parse_sha256sum(text: &str) -> Option<String> {
    let mut found: Option<String> = None;
    for token in text.split(|c: char| !c.is_ascii_hexdigit()) {
        if token.len() == 64 {
            let hash = token.to_ascii_lowercase();
            match &found {
                Some(existing) if *existing != hash => return None,
                _ => found = Some(hash),
            }
        }
    }
    found
}

/// The yt-dlp release asset for this platform, the same file the
/// pinned download URL names.
fn ytdlp_asset_name() -> &'static str {
    if cfg!(target_os = "windows") {
        "yt-dlp.exe"
    } else if cfg!(target_os = "macos") {
        "yt-dlp_macos"
    } else {
        "yt-dlp_linux"
    }
}

/// Read the latest yt-dlp release from the GitHub API reply: a
/// strict dotted-numeric tag (2026.10.26, with an optional fourth
/// hotfix part) and both this platform's binary and the release's
/// SHA2-256SUMS among the assets. Anything else is refused before
/// a byte is downloaded, and the download URLs are built from the
/// validated tag here, never taken from the reply.
fn parse_ytdlp_latest_release(reply: &serde_json::Value) -> Result<(String, Vec<u64>)> {
    let tag = reply["tag_name"].as_str().unwrap_or_default();
    let parts: Vec<u64> = tag
        .split('.')
        .map(|part| {
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                return Err(anyhow!("unexpected yt-dlp release tag {tag:?}"));
            }
            part.parse::<u64>()
                .map_err(|_| anyhow!("unexpected yt-dlp release tag {tag:?}"))
        })
        .collect::<Result<Vec<u64>>>()?;
    if !(3..=4).contains(&parts.len()) {
        return Err(anyhow!("unexpected yt-dlp release tag {tag:?}"));
    }
    let asset = ytdlp_asset_name();
    let names: Vec<&str> = reply["assets"]
        .as_array()
        .map(|assets| assets.iter().filter_map(|item| item["name"].as_str()).collect())
        .unwrap_or_default();
    if !names.contains(&asset) || !names.contains(&"SHA2-256SUMS") {
        return Err(anyhow!(
            "The latest yt-dlp release ({tag}) has no {asset} with published checksums for this platform"
        ));
    }
    Ok((tag.to_string(), parts))
}

/// The SHA256 recorded for one asset in a release SHA2-256SUMS
/// file: "<hash>  <filename>" lines, one per release file. The
/// asset must appear exactly once with a well-formed hash; a
/// missing, duplicated, or malformed line means the file is not
/// what it claims to be, and the update stops.
fn parse_ytdlp_sha256sums(text: &str, asset: &str) -> Option<String> {
    let mut found: Option<String> = None;
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let (Some(hash), Some(name), None) = (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if name.trim_start_matches('*') != asset {
            continue;
        }
        if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let hash = hash.to_ascii_lowercase();
        match &found {
            Some(existing) if *existing != hash => return None,
            Some(_) => return None,
            None => found = Some(hash),
        }
    }
    found
}

/// Fetch one small text file for the update check, with a size cap
/// so a wrong or hostile reply cannot stream forever.
async fn fetch_update_text(url: &str, cap: usize) -> Result<String> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .user_agent("ThunderLoad")
        .build()
        .context("Could not start the update check")?;
    let response = client
        .get(url)
        .header(reqwest::header::ACCEPT, "application/vnd.github+json")
        .send()
        .await
        .with_context(|| format!("Could not reach {url}"))?;
    if !response.status().is_success() {
        return Err(anyhow!("{url} answered {}", response.status()));
    }
    let bytes = response
        .bytes()
        .await
        .with_context(|| format!("Could not read {url}"))?;
    if bytes.len() > cap {
        return Err(anyhow!("{url} answered with more data than expected"));
    }
    String::from_utf8(bytes.to_vec()).with_context(|| format!("{url} did not answer with text"))
}

/// Update Deno to the latest stable release, or install it when it
/// is missing or fails verification. A first install stays on the
/// pinned release (`ensure_tool_report`); this is the explicit
/// update tap, the Deno counterpart of the yt-dlp updater: the latest
/// release is looked up, its zip is downloaded with progress and
/// verified against the .sha256sum published with that release
/// (the same checksum source the pins were taken from), and the
/// swap keeps the old binary until the new one verifies and
/// reports the fetched version. Already current, offline, a failed
/// or partial download, and a checksum mismatch all leave the
/// installed Deno untouched and say so. Returns the message for
/// the UI, which claims an update only when one happened.
pub async fn update_deno(
    progress_tx: Option<mpsc::UnboundedSender<ToolDownloadProgress>>,
) -> Result<String> {
    let _guard = tool_download_lock(YtDlpTool::Deno).lock().await;
    let present = tool_present(YtDlpTool::Deno);
    let verified = present && verify_tool_on_disk(YtDlpTool::Deno).await.is_ok();
    let installed = if verified {
        run_tool_version(YtDlpTool::Deno).await
    } else {
        None
    };
    let installed_parts = installed.as_deref().and_then(parse_dotted_version);
    if verified && installed_parts.is_none() {
        return Err(anyhow!(
            "The installed Deno version could not be read, so it was not replaced. Remove it from the tools folder and download Deno again."
        ));
    }
    let unchanged = if present {
        " The installed Deno was not changed."
    } else {
        ""
    };
    let reply = fetch_update_text(
        "https://api.github.com/repos/denoland/deno/releases/latest",
        1024 * 1024,
    )
    .await
    .map_err(|error| anyhow!("Could not check for Deno updates: {error}.{unchanged}"))?;
    let reply: serde_json::Value = serde_json::from_str(&reply)
        .map_err(|error| anyhow!("Could not check for Deno updates: {error}.{unchanged}"))?;
    let (latest, latest_parts) = parse_deno_latest_release(&reply)
        .map_err(|error| anyhow!("Could not check for Deno updates: {error}.{unchanged}"))?;
    if let Some(current) = &installed_parts {
        if compare_versions(current, &latest_parts) != std::cmp::Ordering::Less {
            return Ok(format!(
                "Deno is already up to date ({}). Nothing was downloaded.",
                version_label(installed.as_deref().unwrap_or_default())
            ));
        }
    }
    let asset = deno_asset_name();
    let base = format!("https://github.com/denoland/deno/releases/download/v{latest}");
    let checksum = fetch_update_text(&format!("{base}/{asset}.sha256sum"), 64 * 1024)
        .await
        .map_err(|error| anyhow!("Could not fetch the Deno {latest} checksum: {error}.{unchanged}"))?;
    let expected = parse_sha256sum(&checksum).ok_or_else(|| {
        anyhow!("The published checksum for Deno {latest} could not be read.{unchanged}")
    })?;
    install_tool_from(
        YtDlpTool::Deno,
        &format!("{base}/{asset}"),
        Some(&expected),
        Some(&latest_parts),
        progress_tx,
    )
    .await
    .map_err(|error| anyhow!("{error}{unchanged}"))?;
    Ok(if !present {
        format!("Deno {latest} downloaded and verified.")
    } else if !verified {
        format!("Deno {latest} downloaded and verified, replacing the copy that failed verification.")
    } else {
        format!(
            "Deno updated from {} to {latest} and verified.",
            version_label(installed.as_deref().unwrap_or_default())
        )
    })
}

/// Update yt-dlp to the latest release, or replace a copy that
/// fails verification. The pin does NOT move: it is a compile-time
/// const. What moves is the binary on disk, and only after the new
/// one verifies against an independent source: the latest release
/// is looked up, its SHA2-256SUMS is fetched, and the binary is
/// downloaded and checked against the hash published there before
/// the swap, exactly like the Deno updater. yt-dlp's own `-U` is
/// not used: it replaced the binary first and left nothing to
/// verify the result against but the hash of whatever landed.
/// Already current, offline, a failed or partial download, and a
/// checksum mismatch all leave the installed yt-dlp untouched and
/// say so. Returns the message for the UI, which claims an update
/// only when one happened.
pub async fn check_ytdlp_update() -> Result<String> {
    let _guard = tool_download_lock(YtDlpTool::YtDlp).lock().await;
    if !tool_present(YtDlpTool::YtDlp) {
        return Err(anyhow!("yt-dlp is not installed yet. Download it first."));
    }
    // Never execute an unverified copy, not even for --version: a
    // swapped binary is replaced by the verified download below
    // instead of being run to ask its version.
    let verified = verify_tool_on_disk(YtDlpTool::YtDlp).await.is_ok();
    let installed = if verified {
        run_tool_version(YtDlpTool::YtDlp).await
    } else {
        None
    };
    let installed_parts = installed.as_deref().and_then(parse_dotted_version);
    let unchanged = " The installed yt-dlp was not changed.";
    let reply = fetch_update_text(
        "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest",
        1024 * 1024,
    )
    .await
    .map_err(|error| anyhow!("Could not check for yt-dlp updates: {error}.{unchanged}"))?;
    let reply: serde_json::Value = serde_json::from_str(&reply)
        .map_err(|error| anyhow!("Could not check for yt-dlp updates: {error}.{unchanged}"))?;
    let (latest, latest_parts) = parse_ytdlp_latest_release(&reply)
        .map_err(|error| anyhow!("Could not check for yt-dlp updates: {error}.{unchanged}"))?;
    if let Some(current) = &installed_parts {
        if compare_versions(current, &latest_parts) != std::cmp::Ordering::Less {
            return Ok(format!(
                "yt-dlp is already up to date ({}). Nothing was downloaded.",
                version_label(installed.as_deref().unwrap_or_default())
            ));
        }
    }
    let asset = ytdlp_asset_name();
    let base = format!("https://github.com/yt-dlp/yt-dlp/releases/download/{latest}");
    let sums = fetch_update_text(&format!("{base}/SHA2-256SUMS"), 64 * 1024)
        .await
        .map_err(|error| anyhow!("Could not fetch the yt-dlp {latest} checksums: {error}.{unchanged}"))?;
    let expected = parse_ytdlp_sha256sums(&sums, asset).ok_or_else(|| {
        anyhow!("The published checksum for yt-dlp {latest} could not be read.{unchanged}")
    })?;
    install_tool_from(
        YtDlpTool::YtDlp,
        &format!("{base}/{asset}"),
        Some(&expected),
        Some(&latest_parts),
        None,
    )
    .await
    .map_err(|error| anyhow!("{error}{unchanged}"))?;
    Ok(if !verified {
        format!("yt-dlp {latest} downloaded and verified, replacing the copy that failed verification.")
    } else if let Some(before) = installed.as_deref().map(version_label) {
        format!("yt-dlp updated from {before} to {latest} and verified.")
    } else {
        format!("yt-dlp {latest} downloaded and verified.")
    })
}

/// The yt-dlp format selector for one panel variant: `video+audio`
/// for a combined pick, the single format id otherwise.
pub fn format_selector(variant: &VideoVariant) -> String {
    match (&variant.representation_id, &variant.audio_representation_id) {
        (Some(video), Some(audio)) if !audio.is_empty() => format!("{video}+{audio}"),
        (Some(video), _) => video.clone(),
        (None, _) => String::new(),
    }
}

/// The `-f` selector for one panel variant, with fallbacks: the
/// picked format first, then the same height, then anything. The
/// probe and the download run can land on different clients in the
/// player chain (`default,android_vr,tv,ios,web_safari`), the probe
/// sees 2160p as format 628, but a download run that falls back to
/// android_vr finds exactly one format (18, 360p muxed) and the
/// plain `628+251-drc` fails with "Requested format is not
/// available". Each `/`-separated alternative is tried in order, so
/// the run degrades instead of failing:
///
/// video+audio pick: `V+A / V+bestaudio / V /
/// bestvideo[height=H]+bestaudio / bestvideo+bestaudio / best`
/// muxed pick: `M / bestvideo[height=H]+bestaudio /
/// bestvideo+bestaudio / best`
/// audio-only pick: `A / bestaudio`
///
/// The same height is always preferred before any lower quality, and
/// the final `/best` is what saves the android_vr-only-18 case. An
/// audio-only pick never falls back to a video or muxed file, a
/// missing audio format fails loudly instead of handing the user a
/// video file for an audio pick. `format_selector` above stays
/// unchanged for callers that pass a plain selector.
pub fn fallback_format_selector(
    video_id: &str,
    audio_id: Option<&str>,
    height: Option<u32>,
    audio_only: bool,
) -> String {
    let video_id = video_id.trim();
    if video_id.is_empty() {
        return if audio_only {
            "bestaudio".to_string()
        } else {
            "best".to_string()
        };
    }
    if audio_only {
        return format!("{video_id}/bestaudio");
    }
    let same_height = height
        .filter(|height| *height > 0)
        .map(|height| format!("bestvideo[height={height}]+bestaudio"));
    let mut parts: Vec<String> = Vec::new();
    match audio_id.map(str::trim).filter(|audio| !audio.is_empty()) {
        Some(audio) => {
            parts.push(format!("{video_id}+{audio}"));
            parts.push(format!("{video_id}+bestaudio"));
            parts.push(video_id.to_string());
        }
        None => {
            parts.push(video_id.to_string());
        }
    }
    if let Some(same_height) = same_height {
        parts.push(same_height);
    }
    parts.push("bestvideo+bestaudio".to_string());
    parts.push("best".to_string());
    parts.join("/")
}

/// Format a byte count the way the UIs show it: 1024-based, one
/// decimal above bytes ("5.4 GB", "856.0 MB"), matching the desktop
/// `bytes()` helper and the extension's copy of it. Sub-1 KiB stays
/// in bytes.
pub fn format_size_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut unit = 0;
    let mut value = bytes as f64;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

fn is_youtube_url(url: &str) -> bool {
    url::Url::parse(url)
        .map(|parsed| {
            let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
            host == "youtube.com"
                || host.ends_with(".youtube.com")
                || host == "youtu.be"
                || host == "music.youtube.com"
        })
        .unwrap_or(false)
}

/// One inspected page: the title yt-dlp reports plus the mapped
/// variants the panel renders.
#[derive(Debug, Clone)]
pub struct YtDlpInspect {
    pub title: Option<String>,
    pub variants: Vec<VideoVariant>,
    /// True when this result came from the generic extractor fallback
    /// the page had no site-specific extractor, so yt-dlp
    /// read whatever generic formats the page itself exposes. The
    /// caller never lets a generic result overwrite a real inspect.
    pub generic: bool,
}

/// A Netscape-format cookies file for one run, deleted when the run
/// ends. Only ever written from the session handoff (the browser's
/// cookies for the page's own origin) and only ever passed to yt-dlp
/// for that same page.
struct TempCookiesFile {
    path: PathBuf,
}

impl TempCookiesFile {
    async fn write(session: &SessionHeaders, url: &str) -> Result<Option<Self>> {
        if !session.cookies_apply_to(url) {
            return Ok(None);
        }
        let cookies = match &session.cookies {
            Some(cookies) if !cookies.trim().is_empty() => cookies.clone(),
            _ => return Ok(None),
        };
        let Some(origin) = &session.origin else {
            return Ok(None);
        };
        let domain = url::Url::parse(origin)
            .ok()
            .and_then(|parsed| parsed.host_str().map(str::to_string))
            .unwrap_or_default();
        if domain.is_empty() {
            return Ok(None);
        }
        let secure = if url
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
        {
            "TRUE"
        } else {
            "FALSE"
        };
        let expiry = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() + 3600)
            .unwrap_or(0);
        let mut text = String::from("# Netscape HTTP Cookie File\n");
        for pair in cookies.split(';') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };
            // Cookie values never contain tabs/newlines (the extension
            // filters them on capture); skip anything suspicious
            // rather than writing a malformed file.
            if name.contains(['\t', '\n', '\r']) || value.contains(['\t', '\n', '\r']) {
                continue;
            }
            // The second field is "include subdomains": FALSE keeps
            // these cookies exact-origin, matching the session policy
            // that only ever sends them to the page's own origin.
            // TRUE used to widen them to every subdomain.
            text.push_str(&format!("{domain}\tFALSE\t/\t{secure}\t{expiry}\t{name}\t{value}\n"));
        }
        let path = std::env::temp_dir().join(format!(
            "thunderload-cookies-{}.txt",
            uuid::Uuid::new_v4()
        ));
        #[cfg(unix)]
        {
            let mut options = tokio::fs::OpenOptions::new();
            options.create_new(true).write(true).mode(0o600);
            let mut file = options
                .open(&path)
                .await
                .context("Could not write the temporary cookies file")?;
            file.write_all(text.as_bytes())
                .await
                .context("Could not write the temporary cookies file")?;
            file.flush()
                .await
                .context("Could not write the temporary cookies file")?;
        }
        #[cfg(not(unix))]
        {
            tokio::fs::write(&path, text)
                .await
                .context("Could not write the temporary cookies file")?;
        }
        Ok(Some(Self { path }))
    }
}

impl Drop for TempCookiesFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Find a helper binary on the inherited PATH, never in the tools
/// dir. The tools dir used to be prepended to the yt-dlp child's
/// PATH so Deno was found as the JS runtime, but that also exposed
/// every other file planted there (ffmpeg, node, bun) to yt-dlp's
/// helper lookups, unverified. Helpers are now named by explicit
/// path instead: the verified tools Deno, a system Deno or ffmpeg
/// from PATH outside the tools dir, or nothing. Relative PATH
/// entries are skipped, since they resolve against a working
/// directory this code does not control.
fn find_on_path_outside_tools(file_name: &str) -> Option<PathBuf> {
    let tools = tools_dir();
    let tools_canon = std::fs::canonicalize(&tools).ok();
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        if !dir.is_absolute() || dir == tools {
            continue;
        }
        if let (Some(canon), Some(tools_canon)) =
            (std::fs::canonicalize(&dir).ok(), &tools_canon)
        {
            if &canon == tools_canon {
                continue;
            }
        }
        let candidate = dir.join(file_name);
        if !candidate.is_file() {
            continue;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let executable = std::fs::metadata(&candidate)
                .map(|meta| meta.permissions().mode() & 0o111 != 0)
                .unwrap_or(false);
            if !executable {
                continue;
            }
        }
        // A symlink from a PATH dir into the tools dir is still a
        // tools-dir binary, with no verification behind it.
        if let (Some(canon), Some(tools_canon)) =
            (std::fs::canonicalize(&candidate).ok(), &tools_canon)
        {
            if canon.parent() == Some(tools_canon.as_path()) {
                continue;
            }
        }
        return Some(candidate);
    }
    None
}

/// The JS runtime yt-dlp may use for this run. A Deno in the tools
/// dir must verify against its recorded sidecar hash before the
/// run starts; a swapped or unrecorded copy refuses the whole
/// inspect or download instead of executing. With no tools Deno, a
/// system Deno on PATH outside the tools dir is used, as before.
/// None means yt-dlp runs with no JS runtime and falls back to
/// the player clients that need none.
async fn js_runtime_path() -> Result<Option<PathBuf>> {
    if tool_present(YtDlpTool::Deno) {
        verify_tool_on_disk(YtDlpTool::Deno).await?;
        return Ok(Some(tool_path(YtDlpTool::Deno)));
    }
    Ok(find_on_path_outside_tools(YtDlpTool::Deno.file_name()))
}

fn ffmpeg_file_name() -> &'static str {
    if cfg!(target_os = "windows") {
        "ffmpeg.exe"
    } else {
        "ffmpeg"
    }
}

/// The ffmpeg yt-dlp may use: the user's configured path, else a
/// system ffmpeg on PATH outside the tools dir. A planted ffmpeg
/// next to yt-dlp is never picked up.
fn ffmpeg_location() -> Option<PathBuf> {
    crate::video::configured_ffmpeg_path()
        .or_else(|| find_on_path_outside_tools(ffmpeg_file_name()))
}

/// Whether the ffmpeg at `location` runs. The location may name
/// the binary or its containing directory, the two forms
/// --ffmpeg-location accepts. None never runs anything: a bare
/// `ffmpeg` lookup would search PATH, which is exactly the lookup
/// the explicit location exists to replace.
async fn ffmpeg_runs(location: Option<&Path>) -> bool {
    let Some(location) = location else {
        return false;
    };
    let executable = if location.is_dir() {
        location.join(ffmpeg_file_name())
    } else {
        location.to_path_buf()
    };
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        hidden_tokio_command(executable).arg("-version").output(),
    )
    .await;
    matches!(output, Ok(Ok(output)) if output.status.success())
}

/// Pin every helper yt-dlp might execute to a path this code chose.
/// --ignore-config stops a yt-dlp.conf planted beside the binary
/// (the portable config location) from adding its own options,
/// --no-plugin-dirs stops planted plugins loading, the JS runtime
/// list is cleared and rebuilt with only the verified Deno, and
/// ffmpeg is named explicitly. With no ffmpeg, the location points
/// at a path that does not exist outside the tools dir, so yt-dlp
/// carries on without ffmpeg instead of finding a planted one
/// beside itself. The child PATH is inherited unchanged: the
/// tools dir is never added to it.
fn add_helper_args(
    command: &mut TokioCommand,
    deno: Option<&Path>,
    ffmpeg: Option<&Path>,
) {
    command.arg("--ignore-config").arg("--no-plugin-dirs");
    command.arg("--no-js-runtimes");
    if let Some(deno) = deno {
        command
            .arg("--js-runtimes")
            .arg(format!("deno:{}", deno.display()));
    }
    let missing_ffmpeg;
    let ffmpeg = match ffmpeg {
        Some(path) => path,
        None => {
            missing_ffmpeg = if cfg!(target_os = "windows") {
                PathBuf::from(r"C:\ThunderLoad-no-ffmpeg\ffmpeg.exe")
            } else {
                PathBuf::from("/nonexistent/thunderload-ffmpeg")
            };
            &missing_ffmpeg
        }
    };
    command.arg("--ffmpeg-location").arg(ffmpeg);
}

/// Inspect cap (default 60 s). Overridable for tests via
/// THUNDERLOAD_YTDLP_INSPECT_TIMEOUT_SECS — the production default
/// never changes; only the test suite shortens it.
fn inspect_timeout() -> std::time::Duration {
    std::env::var("THUNDERLOAD_YTDLP_INSPECT_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .map(std::time::Duration::from_secs)
        .unwrap_or_else(|| std::time::Duration::from_secs(60))
}

pub async fn inspect_page(
    url: &str,
    session: Option<&SessionHeaders>,
) -> Result<YtDlpInspect> {
    inspect_page_with(url, session, false).await
}

/// Inspect one YouTube/social page URL and map its formats onto the
/// panel's VideoVariant rows. Fails with ToolsMissing when yt-dlp is
/// not on disk yet (the caller shows the consent UI), and with a
/// plain-language failure label otherwise.
/// `force_generic` runs yt-dlp with `--force-generic-extractor`:
/// the fallback when sniffing and the normal inspect found nothing
/// usable for a page. The generic extractor reads whatever formats the
/// page itself exposes (direct media links, embedded players) — it
/// never overrides a real detector result, and the returned rows carry
/// `generic: true` so the caller can keep them separate from a real
/// inspect. Inspect cap (default 60 s). Overridable for tests via
/// THUNDERLOAD_YTDLP_INSPECT_TIMEOUT_SECS — the production default
/// never changes; only the test suite shortens it.
pub async fn inspect_page_with(
    url: &str,
    session: Option<&SessionHeaders>,
    force_generic: bool,
) -> Result<YtDlpInspect> {
    // The full public-URL validator, not a scheme-only check.
    crate::session::validate_public_http_url(url).context("Invalid page URL")?;
    // Verified before executing: missing → ToolsMissing (consent UI),
    // swapped → a plain refusal. Never run an unverified binary.
    // The Deno yt-dlp would invoke as its JS runtime is verified
    // the same way before the run can reach it.
    verify_tool_on_disk(YtDlpTool::YtDlp).await?;
    let deno = js_runtime_path().await?;
    let cookies = match session {
        Some(session) => TempCookiesFile::write(session, url).await?,
        None => None,
    };
    let mut command = hidden_tokio_command(tool_path(YtDlpTool::YtDlp));
    add_helper_args(&mut command, deno.as_deref(), ffmpeg_location().as_deref());
    command
        .arg("-j")
        .arg("--no-download")
        .arg("--no-playlist")
        .arg("--no-warnings");
    if force_generic {
        command.arg("--force-generic-extractor");
    }
    if is_youtube_url(url) {
        command.arg("--extractor-args");
        command.arg(format!("youtube:player-client={PLAYER_CLIENT_CHAIN}"));
    }
    if let Some(file) = &cookies {
        command.arg("--cookies").arg(file.path.as_os_str());
    }
    if let Some(session) = session {
        if let Some(referer) = &session.referer {
            command.arg("--referer").arg(referer);
        }
        if !is_youtube_url(url) {
            if let Some(user_agent) = &session.user_agent {
                command.arg("--user-agent").arg(user_agent);
            }
        }
    }
    command.arg("--").arg(url);
    command.stdout(std::process::Stdio::piped());
    command.stderr(std::process::Stdio::piped());
    let mut child = command.spawn().context("Could not run yt-dlp")?;
    // Inspect takes 2–10 s on a good connection; the timeout caps it
    // so a hung extractor cannot wedge the panel. A bare
    // tokio::time::timeout around command.output() would drop the
    // future WITHOUT killing the child — the orphan keeps running and
    // the next inspect spawns another. So the timeout kills the child
    // explicitly (the TempCookiesFile drops with the early return, as
    // on every other error path here). wait_with_output() cannot be
    // used for this: it takes ownership of the child, so there would
    // be nothing left to kill on timeout — stdout/stderr are drained
    // on their own tasks and the status is awaited with &mut child.
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let stdout_task = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        if let Some(mut out) = stdout {
            let _ = out.read_to_end(&mut buf).await;
        }
        buf
    });
    let stderr_task = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        if let Some(mut err) = stderr {
            let _ = err.read_to_end(&mut buf).await;
        }
        buf
    });
    let status = tokio::select! {
        status = child.wait() => status.context("Could not run yt-dlp")?,
        _ = tokio::time::sleep(inspect_timeout()) => {
            kill_process_tree(&mut child).await;
            let _ = child.wait().await;
            stdout_task.abort();
            stderr_task.abort();
            return Err(anyhow!(
                "Getting formats took too long — the site may be slow or blocking the request"
            ));
        }
    };
    let output = std::process::Output {
        status,
        stdout: stdout_task.await.unwrap_or_default(),
        stderr: stderr_task.await.unwrap_or_default(),
    };
    drop(cookies);
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(YtDlpFailure::from_stderr(&stderr).into());
    }
    let info: serde_json::Value = serde_json::from_slice(&output.stdout)
        .or_else(|_| {
            // Multi-video posts (e.g. carousels/galleries) emit NDJSON; parse the first valid JSON line.
            let text = String::from_utf8_lossy(&output.stdout);
            text.lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .find_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .ok_or_else(|| anyhow!("invalid json"))
        })
        .context("yt-dlp returned a response that could not be read")?;
    let title = info
        .get("title")
        .and_then(|value| value.as_str())
        .map(str::to_string);
    let variants = map_formats(&info).await;
    if variants.is_empty() {
        return Err(anyhow!(
            "No downloadable formats were found for this page."
        ));
    }
    Ok(YtDlpInspect { title, variants, generic: force_generic })
}

/// Subtitle tracks from a yt-dlp info dict's `subtitles` map
/// (language → [{url, ext, ...}]). One entry per language, first usable
/// entry only; the name is the language itself. Only direct-file
/// formats are kept (vtt/ttml/srt) — a subtitle playlist format would
/// need assembly the yt-dlp path does not do, so it is skipped, never
/// faked. Returns an empty list when the info dict carries none.
fn parse_ytdlp_subtitles(info: &serde_json::Value) -> Vec<SubtitleVariant> {
    let Some(languages) = info.get("subtitles").and_then(|value| value.as_object()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (language, entries) in languages {
        let Some(entries) = entries.as_array() else { continue; };
        for entry in entries {
            let Some(url) = entry.get("url").and_then(|value| value.as_str()) else { continue; };
            if url.is_empty() { continue; }
            let ext = entry.get("ext").and_then(|value| value.as_str()).unwrap_or("").to_ascii_lowercase();
            let format = match ext.as_str() {
                "vtt" | "ttml" | "srt" => ext,
                _ => continue,
            };
            out.push(SubtitleVariant {
                language: language.clone(),
                name: language.clone(),
                url: url.to_string(),
                format,
            });
            break;
        }
    }
    out
}

/// Map one yt-dlp `-j` info dict onto VideoVariant rows: one row per
/// quality (best format per height), one "Audio" row, muxed formats
/// as their own rows. Storyboards and URL-less entries are skipped.
/// A video+audio pick needs FFmpeg to merge; when FFmpeg is missing
/// the row is marked requires_ffmpeg (same pattern as video.rs:160)
/// so the UI says so before the download starts.
pub async fn map_formats(info: &serde_json::Value) -> Vec<VideoVariant> {
    let single_fallback;
    let formats: &[serde_json::Value] = match info.get("formats").and_then(|value| value.as_array()) {
        Some(formats) if !formats.is_empty() => formats.as_slice(),
        _ => {
            if info.get("url").and_then(|value| value.as_str()).is_some_and(|u| !u.is_empty()) {
                single_fallback = [info.clone()];
                &single_fallback
            } else {
                return Vec::new();
            }
        }
    };
    // Live info: yt-dlp reports it at the top level. Every
    // row from a live info dict is a live row — the UIs prefix "Live · ".
    let is_live = info.get("is_live").and_then(|value| value.as_bool()).unwrap_or(false);
    // Subtitles: yt-dlp's `subtitles` dict maps language →
    // [{url, ext, ...}]. One row per language, first usable entry only,
    // attached to every video variant. Formats the downloader cannot
    // serve (anything but a direct vtt/ttml/srt file) are skipped, never
    // faked.
    let subtitles = parse_ytdlp_subtitles(info);
    // Duration (seconds) for the size estimate: m3u8 rows carry no
    // filesize, so their size is bitrate x duration.
    let duration_secs = info.get("duration").and_then(|value| value.as_f64());
    #[derive(Clone)]
    struct Fmt {
        id: String,
        ext: String,
        height: u32,
        bandwidth: u64,
        fps: Option<f64>,
        vcodec: String,
        acodec: String,
        url: String,
        /// Exact size when the source reports one (`filesize`,
        /// else `filesize_approx`). m3u8 rows carry neither.
        filesize: Option<u64>,
    }
    let mut video_only: Vec<Fmt> = Vec::new();
    let mut audio_only: Vec<Fmt> = Vec::new();
    let mut muxed: Vec<Fmt> = Vec::new();
    for format in formats {
        let Some(url) = format.get("url").and_then(|value| value.as_str()) else {
            continue;
        };
        if url.is_empty() {
            continue;
        }
        // Storyboard thumbnails (mhtml) are not video.
        if format.get("protocol").and_then(|value| value.as_str()) == Some("mhtml") {
            continue;
        }
        let vcodec = format
            .get("vcodec")
            .and_then(|value| value.as_str())
            .unwrap_or("unknown")
            .to_string();
        let acodec = format
            .get("acodec")
            .and_then(|value| value.as_str())
            .unwrap_or("unknown")
            .to_string();
        if vcodec == "none" && acodec == "none" {
            continue;
        }
        let fmt = Fmt {
            id: format
                .get("format_id")
                .and_then(|value| value.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("best")
                .to_string(),
            ext: format
                .get("ext")
                .and_then(|value| value.as_str())
                .unwrap_or("mp4")
                .to_string(),
            height: format.get("height").and_then(|value| value.as_u64()).unwrap_or(0) as u32,
            bandwidth: format
                .get("tbr")
                .and_then(|value| value.as_f64())
                .map(|tbr| (tbr * 1000.0) as u64)
                .unwrap_or(0),
            // fps is what the format carries — shown only when present.
            fps: format.get("fps").and_then(|value| value.as_f64()),
            vcodec,
            acodec,
            url: url.to_string(),
            filesize: format
                .get("filesize")
                .and_then(|value| value.as_u64())
                .or_else(|| {
                    format
                        .get("filesize_approx")
                        .and_then(|value| value.as_u64())
                }),
        };
        if fmt.id.is_empty() {
            continue;
        }
        let has_video = fmt.vcodec != "none";
        let has_audio = fmt.acodec != "none";
        if has_video && !has_audio {
            video_only.push(fmt);
        } else if !has_video && has_audio {
            audio_only.push(fmt);
        } else {
            muxed.push(fmt);
        }
    }
    let ffmpeg_missing = !ffmpeg_runs(ffmpeg_location().as_deref()).await;
    // Size for one format: the real filesize when the source reports
    // one, else bitrate x duration (the m3u8 case, 628 has no
    // filesize, only tbr 43355.914 kbps x 1818 s). Returns the size
    // and whether it was estimated.
    fn fmt_size(fmt: &Fmt, duration_secs: Option<f64>) -> (Option<u64>, bool) {
        if let Some(size) = fmt.filesize {
            return (Some(size), false);
        }
        match (fmt.bandwidth, duration_secs) {
            (bandwidth, Some(duration)) if bandwidth > 0 && duration > 0.0 => {
                (Some((bandwidth as f64 * duration / 8.0) as u64), true)
            }
            _ => (None, false),
        }
    }
    // Combined size for a merged video+audio pick: the two parts add
    // up; the total counts as estimated when either part was.
    fn combined_size(
        video: &Fmt,
        audio: Option<&Fmt>,
        duration_secs: Option<f64>,
    ) -> (Option<u64>, bool) {
        let (video_size, video_estimated) = fmt_size(video, duration_secs);
        let (audio_size, audio_estimated) = audio
            .map(|audio| fmt_size(audio, duration_secs))
            .unwrap_or((None, false));
        match (video_size, audio_size) {
            (Some(video), Some(audio)) => (
                Some(video.saturating_add(audio)),
                video_estimated || audio_estimated,
            ),
            (Some(video), None) => (Some(video), video_estimated),
            (None, Some(audio)) => (Some(audio), audio_estimated),
            (None, None) => (None, false),
        }
    }
    let mut variants: Vec<VideoVariant> = Vec::new();
    // Best audio first: the top-bitrate audio-only format pairs with
    // every video-only format.
    audio_only.sort_by(|a, b| b.bandwidth.cmp(&a.bandwidth));
    let best_audio = audio_only.first().cloned();
    // One row per height: the highest-bitrate video-only format wins.
    // mp4 (avc1) is preferred over webm at equal bandwidth — it plays
    // everywhere without a codec surprise.
    video_only.sort_by(|a, b| {
        b.height
            .cmp(&a.height)
            .then(b.bandwidth.cmp(&a.bandwidth))
            .then((a.ext != "mp4").cmp(&(b.ext != "mp4")))
    });
    let mut seen_heights: std::collections::HashSet<u32> = std::collections::HashSet::new();
    for fmt in &video_only {
        if fmt.height == 0 || !seen_heights.insert(fmt.height) {
            continue;
        }
        let audio_id = best_audio.as_ref().map(|audio| audio.id.clone());
        let (size_bytes, size_estimated) = combined_size(fmt, best_audio.as_ref(), duration_secs);
        variants.push(VideoVariant {
            kind: "ytdlp".into(),
            quality: format!("{}p", fmt.height),
            width: None,
            height: Some(fmt.height),
            bandwidth: if fmt.bandwidth > 0 { Some(fmt.bandwidth) } else { None },
            fps: fmt.fps,
            // The panel never downloads this URL directly — the
            // download goes through yt-dlp with the format selector.
            // The URL is kept so the row still identifies the stream.
            url: fmt.url.clone(),
            downloadable: true,
            note: None,
            representation_id: Some(fmt.id.clone()),
            audio_representation_id: audio_id.clone(),
            audio_only: None,
            requires_ffmpeg: if ffmpeg_missing && best_audio.is_some() {
                Some(true)
            } else {
                None
            },
            is_live: if is_live { Some(true) } else { None },
            subtitles: if subtitles.is_empty() { None } else { Some(subtitles.clone()) },
            format_selector: Some(fallback_format_selector(
                &fmt.id,
                audio_id.as_deref(),
                Some(fmt.height),
                false,
            )),
            size_bytes,
            size_estimated: if size_estimated { Some(true) } else { None },
        });
    }
    for fmt in muxed {
        let (size_bytes, size_estimated) = fmt_size(&fmt, duration_secs);
        variants.push(VideoVariant {
            kind: "ytdlp".into(),
            quality: if fmt.height > 0 {
                format!("{}p", fmt.height)
            } else {
                "Stream".into()
            },
            width: None,
            height: if fmt.height > 0 { Some(fmt.height) } else { None },
            bandwidth: if fmt.bandwidth > 0 { Some(fmt.bandwidth) } else { None },
            fps: fmt.fps,
            url: fmt.url.clone(),
            downloadable: true,
            note: None,
            representation_id: Some(fmt.id.clone()),
            audio_representation_id: None,
            audio_only: None,
            requires_ffmpeg: None,
            is_live: if is_live { Some(true) } else { None },
            subtitles: if subtitles.is_empty() { None } else { Some(subtitles.clone()) },
            format_selector: Some(fallback_format_selector(
                &fmt.id,
                None,
                if fmt.height > 0 { Some(fmt.height) } else { None },
                false,
            )),
            size_bytes,
            size_estimated: if size_estimated { Some(true) } else { None },
        });
    }
    if let Some(audio) = best_audio {
        let (size_bytes, size_estimated) = fmt_size(&audio, duration_secs);
        variants.push(VideoVariant {
            kind: "ytdlp".into(),
            quality: "Audio".into(),
            width: None,
            height: None,
            bandwidth: if audio.bandwidth > 0 { Some(audio.bandwidth) } else { None },
            fps: audio.fps,
            url: audio.url.clone(),
            downloadable: true,
            note: None,
            representation_id: Some(audio.id.clone()),
            audio_representation_id: None,
            audio_only: Some(true),
            requires_ffmpeg: None,
            is_live: if is_live { Some(true) } else { None },
            subtitles: if subtitles.is_empty() { None } else { Some(subtitles.clone()) },
            format_selector: Some(fallback_format_selector(&audio.id, None, None, true)),
            size_bytes,
            size_estimated: if size_estimated { Some(true) } else { None },
        });
    }
    // Best quality first; the audio-only row sorts last (height 0).
    variants.sort_by(|a, b| {
        (b.height.unwrap_or(0))
            .cmp(&a.height.unwrap_or(0))
            .then(b.bandwidth.unwrap_or(0).cmp(&a.bandwidth.unwrap_or(0)))
    });
    variants
}

/// Plain-language failure labels (design §4 — part of the build, not
/// polish). A download manager that fails silently gets retried
/// forever; one that says why gets fixed once.
pub fn failure_label(stderr: &str) -> &'static str {
    let text = stderr.to_ascii_lowercase();
    if text.contains("sign in to confirm you're not a bot")
        || text.contains("sign in to confirm you are not a bot")
    {
        return "YouTube wants a login for this video. Open it in the browser while logged in, then try again.";
    }
    if text.contains("private video")
        || text.contains("video unavailable")
        || text.contains("this video is no longer available")
        || text.contains("http error 404")
        || text.contains("404: not found")
    {
        return "This video is removed, private, or region-blocked.";
    }
    if text.contains("no supported javascript runtime") || text.contains("no supported js runtime") {
        return "Deno is missing — download it from Settings, or YouTube stays on fewer formats.";
    }
    if text.contains("ffmpeg is not installed")
        || text.contains("ffmpeg not found")
        || text.contains("you have requested merging of multiple formats")
    {
        return "FFmpeg is required to merge this quality. Install FFmpeg in Settings or pick a lower format.";
    }
    if text.contains("http error 403") || text.contains("403: forbidden") {
        return "YouTube refused this request. Try again, or open the video in the browser first.";
    }
    if text.contains("unsupported url") {
        return "This page is not a supported video page.";
    }
    // DRM is anchored: "drm" alone is not enough (a URL or title can
    // mention it) — it must come with protected / not supported /
    // encrypted / not downloadable, which is how yt-dlp actually
    // reports a DRM-gated format.
    if text.contains("drm")
        && (text.contains("protected")
            || text.contains("not supported")
            || text.contains("encrypted")
            || text.contains("not downloadable"))
    {
        return "Protected — not downloadable.";
    }
    // Anchored on the actual failure phrases, not the bare word
    // "extractor": yt-dlp WARNING lines mention the extractor too
    // (e.g. a WARNING about the extractor on a page whose real
    // failure is an SSL error), and the bare match wrongly blamed
    // "YouTube changed" for those. "extracterror" covers tracebacks
    // naming the ExtractorError exception.
    if text.contains("unable to extract")
        || text.contains("failed to extract")
        || text.contains("extracterror")
        || text.contains("extractor error")
    {
        return "YouTube changed how this video works. Update yt-dlp from Settings and retry.";
    }
    "The download helper reported an error. Try again, or update it from Settings."
}

/// Cap for the raw detail carried with a yt-dlp failure: long enough
/// to name the cause (a TLS error, a DNS failure, HTTP 429), short
/// enough to render under the label.
pub const YTDLP_DETAIL_MAX_CHARS: usize = 500;

/// The one raw line of yt-dlp stderr that names the failure, for the
/// detail channel. yt-dlp stderr usually opens with WARNING lines,
/// so the last ERROR line wins; without one, the last non-empty line
/// does. Whitespace is collapsed to one line and the result is capped
/// at YTDLP_DETAIL_MAX_CHARS. Empty when stderr said nothing.
pub fn stderr_detail(stderr: &str) -> String {
    let lines: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let picked = lines
        .iter()
        .rev()
        .find(|line| line.to_ascii_lowercase().contains("error"))
        .or_else(|| lines.last());
    let Some(line) = picked else {
        return String::new();
    };
    let collapsed: String = line.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(YTDLP_DETAIL_MAX_CHARS).collect()
}

/// A yt-dlp failure carrying both the plain-language label (Display)
/// and the raw stderr detail. anyhow's Display shows only the
/// outermost context, so a bare anyhow!("{label}") dropped the
/// stderr entirely: TLS, DNS, HTTP 429/500, age-gate, geo-block and
/// cookie failures all collapsed to one generic line. The label is
/// unchanged (failure_label stays); the detail rides alongside it
/// and the host forwards it as a separate `detail` field.
pub struct YtDlpFailure {
    pub label: &'static str,
    pub detail: String,
}

impl YtDlpFailure {
    pub fn from_stderr(stderr: &str) -> Self {
        Self {
            label: failure_label(stderr),
            detail: stderr_detail(stderr),
        }
    }
}

impl std::fmt::Display for YtDlpFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label)
    }
}

impl std::fmt::Debug for YtDlpFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("YtDlpFailure")
            .field("label", &self.label)
            .field("detail", &self.detail)
            .finish()
    }
}

impl std::error::Error for YtDlpFailure {}

/// A progress line for a completed transfer smaller than this is
/// the m3u8 manifest fetch, not media: yt-dlp prints
/// `100.0%|780|780` for the playlist before the media lines start,
/// and that line must never set the job total (this once left
/// the Size column frozen at the manifest's 780 B). A real media
/// file under this size would lose its progress lines, the download
/// itself still completes and the finish path reports 100%, but no
/// media total this small has ever been seen in practice.
const MANIFEST_MAX_BYTES: u64 = 64 * 1024;

/// Cumulative yt-dlp progress across one download run.
///
/// yt-dlp prints one `[download]` line per format phase, plus a line
/// for the m3u8 manifest fetch, and its `total_bytes_estimate` for
/// HLS jumps around as it learns the playlist (521040 → 130260 →
/// 16731396 in one 40 s run), so the raw lines cannot be shown
/// as-is: the manifest line would set the job total to 780 bytes,
/// the total would shrink, and the percent would fall (1.4% →
/// 0.3%). The accumulator drops the manifest line, keeps the
/// largest total seen per phase (never shrinks), carries finished
/// phases forward as a base offset (a `video+audio` download prints
/// video progress first, then audio progress from zero), and
/// reports percent as downloaded / largest-total, clamped so it
/// never decreases within a phase. Single-format downloads pass
/// through unchanged apart from the total never shrinking.
///
/// Two shapes must not be confused. A genuine phase change is a
/// counter reset to near zero after the previous phase finished:
/// the finished phase contributes its ACTUAL bytes (the phase
/// high-water mark), never its largest total estimate. A small
/// backward step while the counter stays large is jitter in
/// yt-dlp's counter, not a new phase: it adds nothing to the base
/// and the high-water mark stands, so the reported downloaded
/// never falls. See `push` for the discriminator and the numbers
/// behind it.
#[derive(Debug, Default)]
pub struct YtDlpProgressAccumulator {
    /// Bytes of formats that finished before the current phase.
    base_downloaded: u64,
    /// Largest cumulative total seen so far (base + current phase
    /// max). Never shrinks.
    max_total: Option<u64>,
    /// Highest raw downloaded value seen in the current phase.
    /// yt-dlp's counter jitters backwards within a phase, so the
    /// last line is not the high-water mark; only the high-water
    /// mark is the phase's actual bytes.
    phase_high_downloaded: u64,
    /// Largest raw total seen in the current phase.
    phase_max_total: Option<u64>,
    /// Largest percent reported so far in the current phase. Never
    /// decreases within a phase; reset at a genuine phase change,
    /// so the combined percent may fall there: 100% of the video
    /// phase is not 100% of video+audio.
    max_percent: Option<f64>,
    /// True once some line in the current phase showed the phase
    /// essentially finished (raw percent >= 99, or downloaded
    /// within 1% of that line's own total). A phase is only ever
    /// declared finished on the strength of such a line, never on
    /// a single backward step.
    phase_completed: bool,
}

/// A backward step is a new format phase only when BOTH hold:
///
/// * the counter resets to near zero: the new value is at most 1%
///   of the phase high-water mark, or at most one small first
///   sample (2,048 bytes) outright, so a finished phase smaller
///   than ~100 KiB still turns over;
/// * the previous phase finished: some line in it showed >= 99%
///   complete (see `phase_completed`).
///
/// Grounded in the kept live logs (buf.log, q/2160p.log,
/// phase.log): jitter steps keep the counter at >= 97.2% of its
/// high-water mark (min ratio 0.9721 over 80 jitter drops) with
/// the phase at most 64.7% complete, while both genuine changes
/// reset to exactly 1,024 bytes (ratio <= 0.0001) after a 100.0%
/// line. The 1% / 2,048-byte bounds sit ~100x from the genuine
/// shape and ~97x from the jitter shape. Completion is judged
/// against the finishing line's OWN total, never the phase's
/// largest total estimate: in the 2160p run the estimate peaked
/// at 6,599,869,365 while the video actually finished at
/// 5,954,511,141 (90.2%), so a largest-total test would have
/// missed a genuine phase change.
const PHASE_RESET_RATIO_DENOM: u64 = 100;
const PHASE_RESET_MAX_BYTES: u64 = 2048;
const PHASE_COMPLETE_PERCENT: f64 = 99.0;

impl YtDlpProgressAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fold one parsed line into cumulative progress. Returns `None`
    /// for a line that carries no media progress (the manifest
    /// fetch); the caller sends nothing for it.
    pub fn push(&mut self, raw: DownloadProgress) -> Option<DownloadProgress> {
        // The manifest fetch: a completed transfer smaller than a
        // playlist could ever be media. It must not set the total,
        // the percent (it reports 100%), or the phase baseline.
        if let Some(total) = raw.total {
            if total < MANIFEST_MAX_BYTES && raw.downloaded >= total {
                return None;
            }
        }
        // A backward step is either a new phase or jitter in
        // yt-dlp's counter, and the two look nothing alike (see the
        // discriminator above the struct). Only a genuine phase
        // change moves bytes into the base, and it moves the
        // ACTUAL bytes the finished phase downloaded — the phase
        // high-water mark — never the largest total estimate, which
        // can overshoot the real size by gigabytes. A jitter step
        // is ignored outright: the high-water mark stands, so the
        // reported downloaded never falls, and the line's total
        // still feeds the phase max below. The percent basis resets
        // on a genuine change too: 100% of the video phase is not
        // 100% of the download, so the clamp must not carry it into
        // the audio phase (or the combined percent could never fall
        // below it). At a genuine change the combined percent
        // recomputes against the combined total, so it may fall
        // (100% -> 54.1% at a video->audio change is the correct
        // combined percent, not a bug); within a phase it never
        // decreases.
        if raw.downloaded < self.phase_high_downloaded {
            let reset = raw.downloaded <= self.phase_high_downloaded / PHASE_RESET_RATIO_DENOM
                || raw.downloaded <= PHASE_RESET_MAX_BYTES;
            if reset && self.phase_completed {
                self.base_downloaded = self
                    .base_downloaded
                    .saturating_add(self.phase_high_downloaded);
                self.phase_max_total = None;
                self.max_percent = None;
                self.phase_completed = false;
                self.phase_high_downloaded = raw.downloaded;
            }
        } else {
            self.phase_high_downloaded = raw.downloaded;
        }
        // A line shows its phase essentially finished when yt-dlp's
        // own percent reaches 99, or its downloaded count reaches
        // within 1% of the total on that same line. Judged per
        // line, not against the phase's largest estimate (which can
        // overshoot), and remembered for the phase, so a trailing
        // jitter line with a jumped estimate cannot hide the
        // 100% line that came just before it.
        if !self.phase_completed {
            let line_complete = raw
                .percent
                .map_or(false, |percent| percent >= PHASE_COMPLETE_PERCENT)
                || raw.total.map_or(false, |total| {
                    total > 0
                        && raw.downloaded >= total.saturating_sub(total / PHASE_RESET_RATIO_DENOM)
                });
            if line_complete {
                self.phase_completed = true;
            }
        }
        if let Some(total) = raw.total {
            self.phase_max_total = Some(self.phase_max_total.map_or(total, |max| max.max(total)));
        }
        // Reported downloaded is base plus the phase high-water
        // mark, never the jittered raw value: a backward jitter
        // step must not pull the reported number down.
        let downloaded = self
            .base_downloaded
            .saturating_add(self.phase_high_downloaded);
        let total = match (self.max_total, self.phase_max_total) {
            (prev, Some(phase_max)) => Some(
                prev.map_or(self.base_downloaded.saturating_add(phase_max), |prev| {
                    prev.max(self.base_downloaded.saturating_add(phase_max))
                }),
            ),
            (prev, None) => prev,
        };
        self.max_total = total;
        // Percent comes from downloaded / largest-total, never from
        // yt-dlp's own percent (it falls as the estimate grows), and
        // is clamped so it never decreases within a phase. Without
        // any total yet, yt-dlp's percent is the only signal there is.
        let percent = match total.filter(|total| *total > 0) {
            Some(total) => {
                let computed = (downloaded as f64 / total as f64 * 100.0).clamp(0.0, 100.0);
                let percent = self
                    .max_percent
                    .map_or(computed, |max| max.max(computed));
                self.max_percent = Some(percent);
                Some(percent)
            }
            None => {
                if let Some(percent) = raw.percent {
                    self.max_percent =
                        Some(self.max_percent.map_or(percent, |max| max.max(percent)));
                }
                self.max_percent
            }
        };
        Some(DownloadProgress {
            downloaded,
            total,
            percent,
            phase: raw.phase,
            segments_done: raw.segments_done,
            segments_total: raw.segments_total,
        })
    }
}

/// Parse one yt-dlp progress line. With `--progress-template` the
/// line is `download: 45.2%|123456|234567|1.23MiB/s|00:30`. Anything
/// else is ignored (never a crash) — yt-dlp's stdout format is not a
/// stable API, so an unparsable line only loses one progress sample.
pub fn parse_progress_line(line: &str) -> Option<DownloadProgress> {
    let body = line
        .trim()
        .strip_prefix("[download]")
        .map(str::trim)
        .unwrap_or(line.trim());
    let body = body.strip_prefix("download:").map(str::trim).unwrap_or(body);
    let parts: Vec<&str> = body.split('|').map(str::trim).collect();
    if parts.len() < 3 {
        return None;
    }
    // A missing percent (yt-dlp reports N/A or Unknown while it
    // sizes the download) is a real progress sample with no percent,
    // not a dropped line — the UI keeps the row's last percent for
    // a sample that carries none.
    let p0 = parts[0].trim();
    let percent: Option<f64> = if let Some(percent_text) = p0.strip_suffix('%') {
        let value: f64 = percent_text.trim().parse().ok()?;
        if !(0.0..=100.0).contains(&value) {
            return None;
        }
        Some(value)
    } else if p0.eq_ignore_ascii_case("N/A") || p0.eq_ignore_ascii_case("NA") || p0.eq_ignore_ascii_case("Unknown") {
        None
    } else {
        return None;
    };
    // Byte counts arrive as integers for https formats but as floats
    // for HLS estimates (`total_bytes_estimate` prints `521040.0`,
    // `5734557.333333333`), parsing them as u64 failed every HLS
    // line, so the total stayed at the manifest line's 780 bytes
    // forever. Parse as f64 and round.
    fn parse_bytes(text: &str) -> Option<u64> {
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        text.parse::<u64>()
            .ok()
            .or_else(|| text.parse::<f64>().ok().map(|value| value.round() as u64))
    }
    let downloaded: u64 = parse_bytes(parts[1])?;
    let total: Option<u64> = parse_bytes(parts[2]);
    Some(DownloadProgress {
        downloaded,
        total,
        percent,
        phase: "Downloading".into(),
        // yt-dlp reports bytes only, no segment counts.
        segments_done: None,
        segments_total: None,
    })
}

/// Kill a yt-dlp child and its whole process tree: yt-dlp spawns
/// ffmpeg for the merge, and killing only yt-dlp would orphan it
/// (locked .part files, zombie processes). Windows gets taskkill /T;
/// Unix gets the child kill (no extra dependency for a group kill).
async fn kill_process_tree(child: &mut tokio::process::Child) {
    let Some(pid) = child.id() else {
        let _ = child.kill().await;
        return;
    };
    #[cfg(target_os = "windows")]
    {
        let _ = hidden_tokio_command("taskkill")
            .args(["/T", "/F", "/PID"])
            .arg(pid.to_string())
            .output()
            .await;
        let _ = child.kill().await;
    }
    #[cfg(not(target_os = "windows"))]
    {
        let _ = TokioCommand::new("kill")
            .args(["-9", &format!("-{pid}")])
            .status()
            .await;
        let _ = child.kill().await;
    }
}

fn is_audio_only_selector(selector: &str) -> bool {
    if selector.contains('+') {
        return false;
    }
    let lower = selector.to_ascii_lowercase();
    let first = lower.split('/').next().unwrap_or(&lower).trim();
    let base = first.split('[').next().unwrap_or(first).trim();
    let numeric_head = base.split('-').next().unwrap_or(base);
    matches!(
        base,
        "bestaudio"
            | "bestaudio*"
            | "worstaudio"
            | "worstaudio*"
            | "ba"
            | "ba*"
            | "wa"
            | "wa*"
    ) || matches!(
        numeric_head,
        "139" | "140" | "141" | "233" | "234" | "249" | "250" | "251" | "256" | "258" | "327" | "328" | "599" | "600"
    ) || first.contains("vcodec=none")
        || base.starts_with("audio")
        || base.ends_with("-audio")
        || base.ends_with("_audio")
        || base.contains("audio_only")
        || base.contains("dash_audio")
}

/// Download one page URL with yt-dlp, directly (not extract-only).
/// Pause kills the process and keeps the .part files — re-running the
/// same command resumes natively. Cancel kills and deletes the
/// partials. The job store records the command (URL + format selector
/// + output path), so resume is a re-run, not a re-download.
///
/// The output template is `<stem>.%(ext)s`: yt-dlp picks the real
/// container (mp4 for merged video — forced with --merge-output-format
/// mp4 / --remux-video mp4 — m4a/opus/webm for audio-only). The
/// returned path is the file yt-dlp actually produced, or None while
/// the job is paused/cancelled.
#[allow(clippy::too_many_arguments)]
pub async fn download_page(
    url: &str,
    format_selector: &str,
    target: &Path,
    session: Option<&SessionHeaders>,
    mut control: watch::Receiver<DownloadControl>,
    progress_tx: mpsc::UnboundedSender<DownloadProgress>,
) -> Result<(DownloadOutcome, Option<PathBuf>)> {
    // The full public-URL validator, not a scheme-only check.
    crate::session::validate_public_http_url(url).context("Invalid page URL")?;
    let trimmed_selector = format_selector.trim();
    if trimmed_selector.is_empty() {
        return Err(anyhow!("No format was selected for this download"));
    }
    if trimmed_selector.starts_with('-')
        || format_selector.chars().any(|c| matches!(c, '\r' | '\n' | '\0'))
    {
        return Err(anyhow!("Invalid format selector"));
    }
    // The reserved target names the file (e.g. video.mp4); yt-dlp
    // writes <stem>.<real ext> next to it, so the caller never has
    // to guess the container up front.
    let stem = if target
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| MEDIA_EXTENSIONS.iter().any(|m| m.eq_ignore_ascii_case(e)))
    {
        target.with_extension("")
    } else {
        target.to_path_buf()
    };
    // A stop that landed before the task ran settles here, before
    // the tool check and the cookie file: pause keeps the .part
    // files for the resume, cancel deletes them, neither spawns.
    // The empty reserved target goes either way, the same cleanup
    // the spawn path below does: left behind, a cancelled job
    // leaves an empty file in the download folder and a paused
    // one shows a finished-looking name with nothing in it. A
    // non-empty target is never touched here.
    if *control.borrow() == DownloadControl::Cancelled {
        cleanup_partial(&stem).await;
        remove_empty_reserved_target(target).await;
        return Ok((DownloadOutcome::Cancelled, None));
    }
    if *control.borrow() == DownloadControl::Paused {
        remove_empty_reserved_target(target).await;
        return Ok((DownloadOutcome::Paused, None));
    }
    // Verified before executing: missing → ToolsMissing (consent UI),
    // swapped → a plain refusal. Never run an unverified binary.
    // The Deno yt-dlp would invoke as its JS runtime is verified
    // the same way before the run can reach it.
    verify_tool_on_disk(YtDlpTool::YtDlp).await?;
    let deno = js_runtime_path().await?;
    let ffmpeg = ffmpeg_location();
    let cookies = match session {
        Some(session) => TempCookiesFile::write(session, url).await?,
        None => None,
    };
    // The reservation creates an empty file: remove it before
    // spawning, or yt-dlp sees an existing file and skips the
    // download as "already downloaded".
    remove_empty_reserved_target(target).await;
    let escaped_stem = stem.to_string_lossy().replace('%', "%%");
    let outtmpl = format!("{escaped_stem}.%(ext)s");
    let mut command = hidden_tokio_command(tool_path(YtDlpTool::YtDlp));
    command
        .arg("-f")
        .arg(trimmed_selector)
        .arg("-o")
        .arg(&outtmpl)
        .arg("--newline")
        .arg("--progress-template")
        .arg("download:%(progress._percent_str)s|%(progress.downloaded_bytes)s|%(progress.total_bytes,progress.total_bytes_estimate)s|%(progress._speed_str)s|%(progress._eta_str)s")
        .arg("--no-playlist")
        .arg("--no-warnings")
        .arg("--retries")
        .arg("10")
        .arg("--fragment-retries")
        .arg("10")
        // HLS/DASH fragments download one at a time without this: a
        // 631 m3u8 run managed 2.0 MB in 30 s without the flag and
        // 5.13 MB with eight fragments in parallel. (A 628 run
        // managed ~26.5 MB in 30 s without the flag, so the gain
        // varies by format.) Honest limit: this parallelises
        // fragment downloads only, a single-file https format still
        // downloads on one stream, yt-dlp has no parallel option
        // for that.
        .arg("--concurrent-fragments")
        .arg("8");
    let has_ffmpeg = ffmpeg_runs(ffmpeg.as_deref()).await;
    if !is_audio_only_selector(trimmed_selector) && has_ffmpeg {
        command
            .arg("--merge-output-format")
            .arg("mp4");
        let target_is_mp4 = target.extension().and_then(|value| value.to_str())
            .is_some_and(|value| value.eq_ignore_ascii_case("mp4"));
        if target_is_mp4 {
            command.arg("--remux-video").arg("mp4");
        }
    }
    if is_youtube_url(url) {
        command.arg("--extractor-args");
        command.arg(format!("youtube:player-client={PLAYER_CLIENT_CHAIN}"));
    }
    if let Some(file) = &cookies {
        command.arg("--cookies").arg(file.path.as_os_str());
    }
    if let Some(session) = session {
        if let Some(referer) = &session.referer {
            command.arg("--referer").arg(referer);
        }
        if !is_youtube_url(url) {
            if let Some(user_agent) = &session.user_agent {
                command.arg("--user-agent").arg(user_agent);
            }
        }
    }
    add_helper_args(&mut command, deno.as_deref(), ffmpeg.as_deref());
    command.arg("--").arg(url);
    command.stdout(std::process::Stdio::piped());
    command.stderr(std::process::Stdio::piped());
    // A pause/cancel that arrived while the tool was being verified
    // or the cookies written must stop the spawn, not start a child
    // the loop below would only notice after its first line.
    if *control.borrow() == DownloadControl::Cancelled {
        cleanup_partial(&stem).await;
        return Ok((DownloadOutcome::Cancelled, None));
    }
    if *control.borrow() == DownloadControl::Paused {
        return Ok((DownloadOutcome::Paused, None));
    }
    let mut child = command
        .spawn()
        .context("Could not start yt-dlp")?;
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    // stderr is drained on its own task: a child blocked on a full
    // stderr pipe would hang forever, and its text is the failure
    // label when the run fails.
    let stderr_text = Arc::new(std::sync::Mutex::new(String::new()));
    let mut stderr_task = {
        let stderr_text = Arc::clone(&stderr_text);
        tokio::spawn(async move {
            if let Some(stderr) = stderr {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) => break,
                        Ok(_) => {
                            if let Ok(mut text) = stderr_text.lock() {
                                text.push_str(&line);
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
        })
    };
    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<String>();
    let stdout_task = tokio::spawn(async move {
        if let Some(stdout) = stdout {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) => {
                        if line_tx.send(line.trim_end().to_string()).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    });
    let mut last_progress: Option<DownloadProgress> = None;
    // Cumulative progress for this run: the raw yt-dlp lines reset
    // per format phase and carry a jumping total estimate, so the
    // accumulator (manifest line dropped, total monotonic, percent
    // computed, never decreasing within a phase) is what the UI sees.
    let mut progress_accum = YtDlpProgressAccumulator::new();
    // Pause and Cancel are latched: a control change observed while
    // the child is still running kills the process tree immediately
    // (no waiting for the current fragment — that wait is the old
    // Pause/Cancel hang).
    let outcome: Result<(DownloadOutcome, Option<PathBuf>)> = loop {
        tokio::select! {
            line = line_rx.recv() => {
                match line {
                    Some(line) => {
                        if let Some(progress) = parse_progress_line(&line)
                            .and_then(|progress| progress_accum.push(progress))
                        {
                            last_progress = Some(progress.clone());
                            let _ = progress_tx.send(progress);
                        }
                    }
                    None => {
                        // stdout closed; the child is finishing.
                        match child.try_wait() {
                            Ok(Some(status)) => {
                                break finish_download(status, target, &stem, &stderr_text, &mut stderr_task, last_progress.clone()).await;
                            }
                            Ok(None) => {
                                // stdout closed but the child lives on
                                // (still writing stderr): wait for it,
                                // staying responsive to Pause/Cancel —
                                // a bare child.wait() here would ignore
                                // a pause until the child exits on its
                                // own, in a narrower window.
                                let waited = loop {
                                    tokio::select! {
                                        result = child.wait() => {
                                            break match result {
                                                Ok(status) => finish_download(status, target, &stem, &stderr_text, &mut stderr_task, last_progress.clone()).await,
                                                Err(error) => Err(anyhow!(error)),
                                            };
                                        }
                                        _ = control.changed() => {
                                            // Copy the value out first:
                                            // watch::Ref is !Send and
                                            // must not live across the
                                            // kill await below.
                                            let control_now = *control.borrow();
                                            match control_now {
                                                DownloadControl::Paused => {
                                                    kill_process_tree(&mut child).await;
                                                    let _ = child.wait().await;
                                                    break Ok((DownloadOutcome::Paused, None));
                                                }
                                                DownloadControl::Cancelled => {
                                                    kill_process_tree(&mut child).await;
                                                    let _ = child.wait().await;
                                                    cleanup_partial(&stem).await;
                                                    break Ok((DownloadOutcome::Cancelled, None));
                                                }
                                                DownloadControl::Running => {}
                                            }
                                        }
                                    }
                                };
                                break waited;
                            }
                            Err(error) => break Err(anyhow!(error)),
                        }
                    }
                }
            }
            // The child's exit is its own wakeup. Without this arm
            // the loop only wakes on a stdout line or a control
            // change: if the child exits while an orphan (e.g.
            // ffmpeg outliving yt-dlp) holds stdout open, no line
            // ever arrives and the exit stays hidden until the
            // orphan dies — the loop would sit here for the
            // orphan's whole lifetime even though the download is
            // already done. The drain abort below runs only after
            // the loop breaks, so it cannot help here either.
            result = child.wait() => {
                break match result {
                    Ok(status) => finish_download(status, target, &stem, &stderr_text, &mut stderr_task, last_progress.clone()).await,
                    Err(error) => Err(anyhow!(error)),
                };
            }
            _ = control.changed() => {
                // Copy the value out first: watch::Ref is !Send and
                // must not live across the kill await below.
                let control_now = *control.borrow();
                match control_now {
                    DownloadControl::Paused => {
                        kill_process_tree(&mut child).await;
                        let _ = child.wait().await;
                        break Ok((DownloadOutcome::Paused, None));
                    }
                    DownloadControl::Cancelled => {
                        kill_process_tree(&mut child).await;
                        let _ = child.wait().await;
                        cleanup_partial(&stem).await;
                        break Ok((DownloadOutcome::Cancelled, None));
                    }
                    DownloadControl::Running => {}
                }
            }
        }
    };
    // The drain tasks must not hold up the return. An orphaned child
    // (e.g. ffmpeg outliving a killed yt-dlp) can keep a pipe's write
    // end open long after the direct child is gone, so awaiting the
    // drains would delay Pause/Cancel by the orphan's lifetime.
    // The outcome no longer needs
    // anything from them: finish_download already read the stderr
    // text it needed, and no stdout line after the break matters.
    // Abort instead of awaiting; the pipes close with the tasks.
    stdout_task.abort();
    stderr_task.abort();
    drop(cookies);
    outcome
}

async fn finish_download(
    status: std::process::ExitStatus,
    target: &Path,
    stem: &Path,
    stderr_text: &Arc<std::sync::Mutex<String>>,
    stderr_task: &mut tokio::task::JoinHandle<()>,
    last_progress: Option<DownloadProgress>,
) -> Result<(DownloadOutcome, Option<PathBuf>)> {
    if status.success() {
        // The reserved target first (video picks land on it via the
        // mp4 merge); otherwise the one file yt-dlp produced for
        // this stem (audio-only picks keep their own container).
        if target.is_file() {
            return Ok((DownloadOutcome::Completed, Some(target.to_path_buf())));
        }
        if let Some(produced) = produced_file_for_stem(stem).await {
            return Ok((DownloadOutcome::Completed, Some(produced)));
        }
        return Err(anyhow!(
            "yt-dlp finished but the expected file was not created{}",
            last_progress
                .and_then(|progress| progress.percent)
                .map(|percent| format!(" (last progress {percent:.0}%)"))
                .unwrap_or_default()
        ));
    }
    let _ = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        stderr_task,
    )
    .await;
    // The 500 ms drain cap can truncate the stderr (see the note
    // above): a truncated-but-present detail is acceptable, the
    // label is what the user acts on and the detail only names the
    // cause. The drain is never unbounded: an orphaned child holding
    // the pipe open must not wedge the return.
    let stderr = stderr_text
        .lock()
        .map(|text| text.clone())
        .unwrap_or_default();
    Err(YtDlpFailure::from_stderr(&stderr).into())
}

/// Media containers yt-dlp can produce for a download. Sibling files
/// that share the stem but are not media (`.vtt` subtitles, `.jpg`
/// thumbnails, `.info.json`) must never shadow the finished file.
const MEDIA_EXTENSIONS: [&str; 13] = [
    "mp4", "webm", "mkv", "mov", "m4v", "ts", "m4a", "mp3", "opus", "ogg", "wav", "flac", "aac",
];

/// The single finished file for a stem: files in the same directory
/// whose stem matches, excluding .part files. The caller reserved a
/// unique name, so there is at most one.
async fn produced_file_for_stem(stem: &Path) -> Option<PathBuf> {
    let parent = match stem.parent()? {
        p if p.as_os_str().is_empty() => Path::new("."),
        p => p,
    };
    let wanted = stem.file_name()?.to_str()?;
    let mut found: Vec<PathBuf> = Vec::new();
    let mut entries = tokio::fs::read_dir(parent).await.ok()?;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.ends_with(".part")
            || name.contains(".part.")
            || name.ends_with(".ytdl")
            || name.contains(".temp.")
        {
            continue;
        }
        // Only media files count: a sibling `stem.vtt` or `stem.jpg`
        // used to make `found.len() > 1` and return None for a
        // download that had actually finished.
        let Some(extension) = Path::new(&name).extension().and_then(|value| value.to_str()) else {
            continue;
        };
        if !MEDIA_EXTENSIONS.iter().any(|media| media.eq_ignore_ascii_case(extension)) {
            continue;
        }
        if let Some(file_stem) = Path::new(&name).file_stem().and_then(|s| s.to_str()) {
            #[cfg(target_os = "windows")]
            let matched = file_stem.eq_ignore_ascii_case(wanted);
            #[cfg(not(target_os = "windows"))]
            let matched = file_stem == wanted;
            if matched {
                found.push(entry.path());
            }
        }
    }
    // Prefer the container yt-dlp most commonly produces, so two media
    // files sharing a stem (e.g. an .mp4 next to a leftover .webm)
    // still resolve instead of failing the finished download.
    found.sort_by_key(|path| {
        path.extension()
            .and_then(|value| value.to_str())
            .and_then(|value| MEDIA_EXTENSIONS.iter().position(|media| media.eq_ignore_ascii_case(value)))
            .unwrap_or(usize::MAX)
    });
    found.into_iter().next()
}

/// Removes the reserved target when it is still the empty file
/// the reservation created. A target with bytes in it is a real
/// file and is never deleted here.
async fn remove_empty_reserved_target(target: &Path) {
    if let Ok(metadata) = tokio::fs::metadata(target).await {
        if metadata.len() == 0 {
            let _ = tokio::fs::remove_file(target).await;
        }
    }
}

async fn cleanup_partial(stem: &Path) {
    // yt-dlp's .part / .ytdl / .temp. files sit next to the stem;
    // only remove yt-dlp's own partial artifacts so unrelated files
    // sharing the same stem (e.g. video.pdf, video.jpg) are never touched.
    if let Some(parent) = stem.parent() {
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Some(wanted) = stem.file_name().and_then(|name| name.to_str()) {
            let prefix = format!("{wanted}.");
            if let Ok(mut entries) = tokio::fs::read_dir(parent).await {
                while let Ok(Some(entry)) = entries.next_entry().await {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.starts_with(&prefix)
                        && (name.ends_with(".part")
                            || name.contains(".part-Frag")
                            || name.ends_with(".ytdl")
                            || name.contains(".temp."))
                    {
                        let _ = tokio::fs::remove_file(entry.path()).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_info() -> serde_json::Value {
        json!({
            "title": "Test video",
            "formats": [
                {"format_id": "sb1", "ext": "mhtml", "protocol": "mhtml", "vcodec": "none", "acodec": "none", "url": "https://example.com/sb"},
                {"format_id": "137", "ext": "mp4", "height": 1080, "tbr": 4500.0, "vcodec": "avc1.640028", "acodec": "none", "url": "https://example.com/v1080"},
                {"format_id": "248", "ext": "webm", "height": 1080, "tbr": 5000.0, "vcodec": "vp9", "acodec": "none", "url": "https://example.com/v1080vp9"},
                {"format_id": "136", "ext": "mp4", "height": 720, "tbr": 2500.0, "vcodec": "avc1.4d401f", "acodec": "none", "url": "https://example.com/v720"},
                {"format_id": "18", "ext": "mp4", "height": 360, "tbr": 700.0, "vcodec": "avc1.42001E", "acodec": "mp4a.40.2", "url": "https://example.com/mux360"},
                {"format_id": "140", "ext": "m4a", "tbr": 128.0, "vcodec": "none", "acodec": "mp4a.40.2", "url": "https://example.com/a140"},
                {"format_id": "251", "ext": "webm", "tbr": 160.0, "vcodec": "none", "acodec": "opus", "url": "https://example.com/a251"},
                {"format_id": "999", "ext": "mp4", "height": 480, "vcodec": "avc1.4d401e", "acodec": "none"}
            ]
        })
    }

    #[tokio::test]
    async fn map_formats_keeps_one_row_per_quality_with_best_audio() {
        let variants = map_formats(&sample_info()).await;
        // 1080p (best of 137/248 — highest tbr wins), 720p, muxed
        // 360p, one Audio row. Storyboard + URL-less entries skipped.
        let qualities: Vec<String> = variants.iter().map(|v| v.quality.clone()).collect();
        assert_eq!(qualities, vec!["1080p", "720p", "360p", "Audio"]);
        let top = &variants[0];
        assert_eq!(top.kind, "ytdlp");
        assert_eq!(top.representation_id.as_deref(), Some("248"));
        assert_eq!(top.audio_representation_id.as_deref(), Some("251"));
        assert_eq!(top.height, Some(1080));
        let audio = variants.iter().find(|v| v.quality == "Audio").unwrap();
        assert_eq!(audio.audio_only, Some(true));
        assert_eq!(audio.representation_id.as_deref(), Some("251"));
        let muxed = variants.iter().find(|v| v.quality == "360p").unwrap();
        assert_eq!(muxed.representation_id.as_deref(), Some("18"));
        assert!(muxed.audio_representation_id.is_none());
    }

    #[tokio::test]
    async fn map_formats_empty_without_formats() {
        assert!(map_formats(&json!({"title": "x"})).await.is_empty());
        assert!(map_formats(&json!({"formats": []})).await.is_empty());
    }

    #[test]
    fn format_selector_combines_video_and_audio() {
        let variant = VideoVariant {
            kind: "ytdlp".into(),
            quality: "1080p".into(),
            width: None,
            height: Some(1080),
            bandwidth: None,
            fps: None,
            url: "https://example.com/v".into(),
            downloadable: true,
            note: None,
            representation_id: Some("137".into()),
            audio_representation_id: Some("140".into()),
            audio_only: None,
            requires_ffmpeg: None,
            is_live: None,
            subtitles: None,
            format_selector: None,
            size_bytes: None,
            size_estimated: None,
        };
        assert_eq!(format_selector(&variant), "137+140");
        let muxed = VideoVariant {
            representation_id: Some("18".into()),
            audio_representation_id: None,
            ..variant.clone()
        };
        assert_eq!(format_selector(&muxed), "18");
    }

    #[test]
    fn fallback_format_selector_prefers_same_height_then_best() {
        // Video+audio pick: exact pair, same video with any audio,
        // video alone, same height with any audio, any video with
        // any audio, then best. The tail is what saves the
        // android_vr-only-18 case (628 gone, best is 18).
        assert_eq!(
            fallback_format_selector("628", Some("251-drc"), Some(2160), false),
            "628+251-drc/628+bestaudio/628/bestvideo[height=2160]+bestaudio/bestvideo+bestaudio/best"
        );
        // Muxed pick: the id, then same height, then anything.
        assert_eq!(
            fallback_format_selector("18", None, Some(360), false),
            "18/bestvideo[height=360]+bestaudio/bestvideo+bestaudio/best"
        );
        // No height to prefer: the height step drops out.
        assert_eq!(
            fallback_format_selector("137", Some("140"), None, false),
            "137+140/137+bestaudio/137/bestvideo+bestaudio/best"
        );
        // Audio-only never falls back to a video or muxed file.
        let audio_chain = fallback_format_selector("251-drc", None, None, true);
        assert_eq!(audio_chain, "251-drc/bestaudio");
        let audio_parts: Vec<&str> = audio_chain.split('/').collect();
        assert!(!audio_parts
            .iter()
            .any(|part| *part == "best" || part.starts_with("bestvideo")));
    }

    #[test]
    fn format_size_bytes_thresholds() {
        assert_eq!(format_size_bytes(0), "0 B");
        assert_eq!(format_size_bytes(512), "512 B");
        assert_eq!(format_size_bytes(1023), "1023 B");
        assert_eq!(format_size_bytes(1024), "1.0 KB");
        assert_eq!(format_size_bytes(1536), "1.5 KB");
        assert_eq!(format_size_bytes(29_923_535), "28.5 MB");
        assert_eq!(format_size_bytes(105_327_346), "100.4 MB");
        assert_eq!(format_size_bytes(5_838_129_144), "5.4 GB");
        assert_eq!(format_size_bytes(9_882_554_991), "9.2 GB");
    }

    // The recorded probe for xeXV1KoX034 (duration 1818 s): 628 is
    // the m3u8 2160p row (tbr 43355.914, no filesize), 701 the https
    // 2160p row (filesize 5838129144), 251-drc the top audio
    // (filesize 29923535), 18 the muxed 360p row (filesize_approx
    // 105327346).
    #[tokio::test]
    async fn map_formats_sizes_from_recorded_probe() {
        let info = json!({
            "title": "World's Most Beautiful 4K Video - Dolby Vision 4K 60 FPS HDR",
            "duration": 1818,
            "formats": [
                {"format_id": "628", "ext": "mp4", "height": 2160, "fps": 60.0, "tbr": 43355.914, "vcodec": "vp09.00.51.08", "acodec": "none", "url": "https://example.com/v628"},
                {"format_id": "701", "ext": "mp4", "height": 2160, "fps": 60, "tbr": 25696.485, "filesize": 5838129144u64, "vcodec": "av01.0.13M.10.0.110.09.16.09.0", "acodec": "none", "url": "https://example.com/v701"},
                {"format_id": "251-drc", "ext": "webm", "tbr": 131.705, "filesize": 29923535, "vcodec": "none", "acodec": "opus", "url": "https://example.com/a251"},
                {"format_id": "140", "ext": "m4a", "tbr": 129.474, "filesize": 29417256, "vcodec": "none", "acodec": "mp4a.40.2", "url": "https://example.com/a140"},
                {"format_id": "18", "ext": "mp4", "height": 360, "fps": 30, "tbr": 463.58, "filesize_approx": 105327346, "vcodec": "avc1.42001E", "acodec": "mp4a.40.2", "url": "https://example.com/v18"}
            ]
        });
        let variants = map_formats(&info).await;
        let qualities: Vec<String> = variants.iter().map(|v| v.quality.clone()).collect();
        assert_eq!(qualities, vec!["2160p", "360p", "Audio"]);
        let top = &variants[0];
        assert_eq!(top.representation_id.as_deref(), Some("628"));
        assert_eq!(top.audio_representation_id.as_deref(), Some("251-drc"));
        // (43355.914 + 131.705) kbps x 1818 s / 8 ≈ 9.9 GB: the video
        // part is estimated from tbr, the audio part is real.
        let size = top.size_bytes.expect("2160p row must carry a size");
        assert!(
            (9_880_000_000..=9_885_000_000).contains(&size),
            "2160p size wrong: {size}"
        );
        assert_eq!(top.size_estimated, Some(true));
        assert_eq!(
            top.format_selector.as_deref(),
            Some("628+251-drc/628+bestaudio/628/bestvideo[height=2160]+bestaudio/bestvideo+bestaudio/best")
        );
        // The estimate for the higher-bitrate 628 row is larger than
        // 701's real filesize, correct, not a bug: 628 is the
        // higher-bitrate m3u8 variant.
        assert!(size > 5_838_129_144, "estimate must exceed 701's real size");
        let muxed = variants.iter().find(|v| v.quality == "360p").unwrap();
        assert_eq!(muxed.size_bytes, Some(105_327_346));
        assert_eq!(muxed.size_estimated, None);
        assert_eq!(
            muxed.format_selector.as_deref(),
            Some("18/bestvideo[height=360]+bestaudio/bestvideo+bestaudio/best")
        );
        let audio = variants.iter().find(|v| v.quality == "Audio").unwrap();
        assert_eq!(audio.size_bytes, Some(29_923_535));
        assert_eq!(audio.size_estimated, None);
        assert_eq!(audio.format_selector.as_deref(), Some("251-drc/bestaudio"));
    }

    #[tokio::test]
    async fn map_formats_size_without_duration_or_filesize_is_absent() {
        let info = json!({
            "formats": [
                {"format_id": "628", "ext": "mp4", "height": 2160, "tbr": 43355.914, "vcodec": "vp09", "acodec": "none", "url": "https://example.com/v628"}
            ]
        });
        let variants = map_formats(&info).await;
        assert_eq!(variants.len(), 1);
        assert_eq!(variants[0].size_bytes, None);
        assert_eq!(variants[0].size_estimated, None);
    }

    // The parent's 40 s repro run against the same video
    // (-f 631+251-drc, app's exact args): the manifest line first,
    // then HLS estimate lines whose totals jump wildly
    // (521040 → 130260 → 16731396 → 5620552) while downloaded
    // grows in bursts with flat stalls (50484 stuck across lines).
    fn repro_progress_lines() -> Vec<&'static str> {
        vec![
            "100.0%|780|780|   208.13B/s|00:00",
            "  0.1%|780|521040.0|   208.13B/s|00:00",
            "  1.4%|1804|130260.0|   501.47B/s|00:10",
            "  1.3%|3852|301268.0|   501.47B/s|00:10",
            "  1.2%|7948|643284.0|   501.47B/s|00:10",
            "  1.2%|16140|1327316.0|   501.47B/s|00:10",
            "  1.2%|32524|2695380.0|   501.47B/s|00:10",
            "  0.9%|50484|5431508.0|   501.47B/s|00:10",
            "  0.3%|50484|16731396.0|   501.47B/s|00:10",
            "  0.9%|51508|5620552.0|   5.49KiB/s|00:41",
            "  0.9%|53556|5734557.333333333|   5.49KiB/s|00:41",
            "  1.0%|57652|5962568.0|   5.49KiB/s|00:41",
            "  1.0%|65844|6418589.333333333|  13.99KiB/s|00:55",
            "  1.1%|82228|7330632.0|  13.99KiB/s|00:55",
        ]
    }

    #[test]
    fn parse_progress_line_reads_float_hls_totals() {
        // The float totals in the repro lines must parse, the old
        // u64 parse dropped every HLS line's total, so the job total
        // stayed at the manifest line's 780 bytes forever.
        let line = parse_progress_line("  1.4%|1804|130260.0|   501.47B/s|00:10").unwrap();
        assert_eq!(line.downloaded, 1804);
        assert_eq!(line.total, Some(130260));
        let line =
            parse_progress_line("  0.9%|53556|5734557.333333333|   5.49KiB/s|00:41").unwrap();
        assert_eq!(line.total, Some(5734557));
    }

    #[test]
    fn progress_accumulator_repro_lines_are_monotonic() {
        let mut accum = YtDlpProgressAccumulator::new();
        let mut last_downloaded = 0u64;
        let mut last_total: Option<u64> = None;
        let mut last_percent: Option<f64> = None;
        let mut emitted = 0;
        for line in repro_progress_lines() {
            let Some(raw) = parse_progress_line(line) else {
                continue;
            };
            let Some(progress) = accum.push(raw) else {
                // The manifest line is dropped, never emitted.
                assert_eq!(line.trim_start().starts_with("100.0%"), true, "only the manifest line may be dropped: {line}");
                continue;
            };
            emitted += 1;
            assert!(
                progress.downloaded >= last_downloaded,
                "downloaded went backwards: {} -> {}",
                last_downloaded,
                progress.downloaded
            );
            if let (Some(prev), Some(total)) = (last_total, progress.total) {
                assert!(total >= prev, "total shrank: {prev} -> {total}");
            }
            if let (Some(prev), Some(percent)) = (last_percent, progress.percent) {
                assert!(
                    percent + 1e-9 >= prev,
                    "percent fell: {prev} -> {percent}"
                );
            }
            last_downloaded = progress.downloaded;
            last_total = progress.total.or(last_total);
            last_percent = progress.percent.or(last_percent);
        }
        // One line dropped (the manifest), the rest all emitted.
        assert_eq!(emitted, repro_progress_lines().len() - 1);
        assert_eq!(last_downloaded, 82228);
        // The largest estimate seen (16731396) is the total, the
        // manifest's 780 never survives as the job total.
        assert_eq!(last_total, Some(16_731_396));
    }

    #[test]
    fn progress_accumulator_combines_video_and_audio_phases() {
        let mut accum = YtDlpProgressAccumulator::new();
        let feed = |accum: &mut YtDlpProgressAccumulator, line: &str| {
            parse_progress_line(line)
                .and_then(|raw| accum.push(raw))
                .expect("phase lines must emit")
        };
        let video_half = feed(&mut accum, "download: 50.0%|500000000|1000000000|1.00MiB/s|00:30");
        assert_eq!(video_half.downloaded, 500_000_000);
        assert_eq!(video_half.total, Some(1_000_000_000));
        let video_done = feed(&mut accum, "download: 100.0%|1000000000|1000000000|1.00MiB/s|00:00");
        assert_eq!(video_done.downloaded, 1_000_000_000);
        // Audio starts from zero, its bytes add to the finished
        // video instead of resetting the counter.
        let audio_part = feed(&mut accum, "download: 10.0%|3000000|30000000|1.00MiB/s|00:05");
        assert_eq!(audio_part.downloaded, 1_003_000_000);
        assert_eq!(audio_part.total, Some(1_030_000_000));
        assert!((audio_part.percent.unwrap() - 97.378).abs() < 0.01);
        let audio_done = feed(&mut accum, "download: 100.0%|30000000|30000000|1.00MiB/s|00:00");
        assert_eq!(audio_done.downloaded, 1_030_000_000);
        assert_eq!(audio_done.total, Some(1_030_000_000));
        assert!((audio_done.percent.unwrap() - 100.0).abs() < 0.001);
    }

    #[test]
    fn progress_accumulator_ignores_small_backward_jitter() {
        // buf.log shape (kept 144p run): the counter jitters
        // backwards by 1,024-202,900 bytes while the phase is at
        // most 29.5% complete — 74 such steps. Every one of them
        // used to add the whole phase estimate to the base, so the
        // run reported 2,928,433,691 bytes for an 11 MB partial.
        // None of them may move the base now, and the reported
        // downloaded must never fall on a dip.
        let mut accum = YtDlpProgressAccumulator::new();
        let feed = |accum: &mut YtDlpProgressAccumulator, line: &str| {
            parse_progress_line(line)
                .and_then(|raw| accum.push(raw))
                .expect("jitter lines must emit")
        };
        let mut high = 0u64;
        let mut last_downloaded = 0u64;
        let mut last_total: Option<u64> = None;
        let mut last_percent: Option<f64> = None;
        for step in 0..120u64 {
            let downloaded = 3072 + step * 102_400;
            high = high.max(downloaded);
            // The HLS estimate jumps around (20.9M-38.9M here,
            // 18.6M-42.6M in buf.log); the total never shrinks.
            let total = 20_939_648 + (step % 7) * 3_000_000;
            let percent = downloaded as f64 / total as f64 * 100.0;
            let line = format!("download: {percent:.1}%|{downloaded}|{total}|1.00MiB/s|00:30");
            let progress = feed(&mut accum, &line);
            assert!(
                progress.downloaded >= last_downloaded,
                "downloaded fell: {} -> {}",
                last_downloaded,
                progress.downloaded
            );
            if let (Some(prev), Some(total)) = (last_total, progress.total) {
                assert!(total >= prev, "total shrank: {prev} -> {total}");
            }
            if let (Some(prev), Some(percent)) = (last_percent, progress.percent) {
                assert!(
                    percent + 1e-9 >= prev,
                    "percent fell within a phase: {prev} -> {percent}"
                );
            }
            last_downloaded = progress.downloaded;
            last_total = progress.total.or(last_total);
            last_percent = progress.percent.or(last_percent);
            if step % 10 == 9 {
                // The jitter dip: 2,048 bytes back, exactly the
                // first false phase change in buf.log
                // (566,290 -> 564,242).
                let dipped = downloaded - 2048;
                let line = format!("download: {percent:.1}%|{dipped}|{total}|1.00MiB/s|00:30");
                let progress = feed(&mut accum, &line);
                assert_eq!(
                    progress.downloaded, high,
                    "a jitter dip must not move the reported downloaded"
                );
                assert!(
                    progress.downloaded >= last_downloaded,
                    "downloaded fell on a jitter dip"
                );
                last_downloaded = progress.downloaded;
            }
        }
        // The last buf.log line verbatim: the partial ends at
        // 12,384,039 bytes, and that — not 2.9 GB — is what the
        // accumulator must report for it.
        let last = feed(
            &mut accum,
            "download: 29.2%|12384039|42440412|1.00MiB/s|00:30",
        );
        assert_eq!(last.downloaded, 12_384_039);
        last_downloaded = last.downloaded;
        assert_eq!(last_downloaded, 12_384_039);
    }

    #[test]
    fn progress_accumulator_genuine_change_carries_actual_bytes_not_estimate() {
        // The gap the old phase test hid: it used exact totals,
        // where estimate == actual. Here the video estimate peaks
        // at 42,264,367 (buf.log's range) while the video actually
        // finishes at 13,065,058 — the base must carry the actual
        // bytes, never the estimate.
        let mut accum = YtDlpProgressAccumulator::new();
        let feed = |accum: &mut YtDlpProgressAccumulator, line: &str| {
            parse_progress_line(line)
                .and_then(|raw| accum.push(raw))
                .expect("phase lines must emit")
        };
        feed(
            &mut accum,
            "download: 5.0%|1000000|20000000|1.00MiB/s|00:30",
        );
        feed(
            &mut accum,
            "download: 11.8%|5000000|42264367|1.00MiB/s|00:20",
        );
        feed(
            &mut accum,
            "download: 23.7%|10000000|40000000|1.00MiB/s|00:10",
        );
        let video_done = feed(
            &mut accum,
            "download: 100.0%|13065058|13065058|1.00MiB/s|00:00",
        );
        assert_eq!(video_done.downloaded, 13_065_058);
        let audio_start = feed(&mut accum, "download: 0.0%|1024|11084797|1.00MiB/s|00:05");
        // Actual video bytes (13,065,058) + 1,024 audio bytes.
        // The old code added the 42,264,367 estimate instead:
        // 42,265,391 here.
        assert_eq!(audio_start.downloaded, 13_066_082);
        // The peak estimate survives as the total (totals never
        // shrink); only the downloaded count was wrong.
        assert_eq!(audio_start.total, Some(42_264_367));
        let audio_done = feed(
            &mut accum,
            "download: 100.0%|11084797|11084797|1.00MiB/s|00:00",
        );
        assert_eq!(audio_done.downloaded, 24_149_855);
        assert_eq!(audio_done.total, Some(42_264_367));
    }

    #[test]
    fn progress_accumulator_genuine_change_recomputes_combined_percent() {
        // phase.log shape (kept video->audio run, stable totals):
        // video ends 13,065,058/13,065,058 at 100%, audio starts
        // at 1,024. The combined percent falls 100% -> 54.1%,
        // which is the correct combined percent (finished video
        // bytes / video+audio total), not a bug: the clamp holds
        // within a phase, not across a genuine phase change.
        let mut accum = YtDlpProgressAccumulator::new();
        let feed = |accum: &mut YtDlpProgressAccumulator, line: &str| {
            parse_progress_line(line)
                .and_then(|raw| accum.push(raw))
                .expect("phase lines must emit")
        };
        let video_done = feed(
            &mut accum,
            "download: 100.0%|13065058|13065058|1.00MiB/s|00:00",
        );
        assert_eq!(video_done.downloaded, 13_065_058);
        assert!((video_done.percent.unwrap() - 100.0).abs() < 0.001);
        let audio_start = feed(&mut accum, "download: 0.0%|1024|11084797|1.00MiB/s|00:05");
        assert_eq!(audio_start.downloaded, 13_066_082);
        assert_eq!(audio_start.total, Some(24_149_855));
        assert!((audio_start.percent.unwrap() - 54.1).abs() < 0.01);
        let audio_done = feed(
            &mut accum,
            "download: 100.0%|11084797|11084797|1.00MiB/s|00:00",
        );
        assert_eq!(audio_done.downloaded, 24_149_855);
        assert_eq!(audio_done.total, Some(24_149_855));
        assert!((audio_done.percent.unwrap() - 100.0).abs() < 0.001);
    }

    #[test]
    fn progress_accumulator_kept_2160p_shape_matches_actual_file_size() {
        // Canned equivalent of q/2160p.log (17,977 lines): the
        // video counter rises to 5,954,511,141 with jitter dips
        // (2,048 / 120,891 / 299,183 / 617,597 / 1,926,407 bytes,
        // the observed steps) and totals jumping 5.29B-6.60B, then
        // one genuine video->audio change at 100%, then audio
        // 1,024 -> 29,923,535. The merged file on disk is
        // 5,985,695,054 bytes; the old code reported
        // 36,996,432,922 (6.2x). The fixed count is video+audio
        // actual bytes, 5,984,434,676 — within 0.03% of the file
        // (the 1,260,378-byte gap is ffmpeg container overhead,
        // not download progress).
        let mut accum = YtDlpProgressAccumulator::new();
        let push = |accum: &mut YtDlpProgressAccumulator,
                    downloaded: u64,
                    total: Option<u64>,
                    percent: Option<f64>| {
            accum
                .push(DownloadProgress {
                    downloaded,
                    total,
                    percent,
                    phase: "Downloading".into(),
                    segments_done: None,
                    segments_total: None,
                })
                .expect("2160p lines must emit")
        };
        let video_end: u64 = 5_954_511_141;
        let audio_end: u64 = 29_923_535;
        let mut last_downloaded = 0u64;
        let mut last_total: Option<u64> = None;
        let steps = 2000u64;
        let jitter_steps = [2_048u64, 120_891, 299_183, 617_597, 1_926_407];
        for step in 0..steps {
            let downloaded = 632_097_679 + step * (video_end - 632_097_679) / steps;
            // Totals jump like the HLS estimate: 5.29B-6.60B.
            let total = 5_295_515_683 + (step % 5) * 265_000_000;
            let percent = (downloaded as f64 / total as f64 * 100.0).min(100.0);
            let progress = push(&mut accum, downloaded, Some(total), Some(percent));
            assert!(
                progress.downloaded >= last_downloaded,
                "downloaded fell: {} -> {}",
                last_downloaded,
                progress.downloaded
            );
            if let (Some(prev), Some(total)) = (last_total, progress.total) {
                assert!(total >= prev, "total shrank: {prev} -> {total}");
            }
            last_downloaded = progress.downloaded;
            last_total = progress.total.or(last_total);
            if step % 400 == 399 {
                let dip = jitter_steps[((step / 400) % 5) as usize];
                let dipped = downloaded.saturating_sub(dip);
                let progress = push(&mut accum, dipped, Some(total), Some(percent));
                assert_eq!(
                    progress.downloaded, last_downloaded,
                    "a jitter dip must not move the reported downloaded"
                );
            }
        }
        // The genuine change: video's last line is exactly 100%,
        // audio's first line is 1,024 bytes.
        let video_done = push(&mut accum, video_end, Some(video_end), Some(100.0));
        assert_eq!(video_done.downloaded, video_end);
        let audio_start = push(&mut accum, 1024, Some(audio_end), Some(0.0));
        assert_eq!(audio_start.downloaded, video_end + 1024);
        let mut audio = 1024u64;
        while audio < audio_end {
            audio = (audio + 3_000_000).min(audio_end);
            let progress = push(
                &mut accum,
                audio,
                Some(audio_end),
                Some(audio as f64 / audio_end as f64 * 100.0),
            );
            assert!(
                progress.downloaded >= last_downloaded,
                "downloaded fell in the audio phase"
            );
            last_downloaded = progress.downloaded;
        }
        assert_eq!(last_downloaded, video_end + audio_end);
        // No over-count: within 1% of the real file, and nowhere
        // near the old 36,996,432,922.
        let actual_file: u64 = 5_985_695_054;
        assert!(
            last_downloaded <= actual_file,
            "over-counted: {last_downloaded} > {actual_file}"
        );
        assert!(
            actual_file - last_downloaded < actual_file / 100,
            "under-counted by more than 1%: {last_downloaded} vs {actual_file}"
        );
    }

    #[test]
    fn progress_accumulator_single_format_passes_through() {
        let mut accum = YtDlpProgressAccumulator::new();
        let feed = |accum: &mut YtDlpProgressAccumulator, line: &str| {
            parse_progress_line(line)
                .and_then(|raw| accum.push(raw))
                .expect("single-format lines must emit")
        };
        // Muxed 18: one phase, no reset. Percent is computed from
        // downloaded / largest-total, so the canned percents match
        // the ratio (10M/105.3M ≈ 9.5%, 50M/105.3M ≈ 47.5%).
        let first = feed(&mut accum, "download: 9.5%|10000000|105327346|1.00MiB/s|00:30");
        assert_eq!(first.downloaded, 10_000_000);
        assert_eq!(first.total, Some(105_327_346));
        assert!((first.percent.unwrap() - 9.494).abs() < 0.01);
        let half = feed(&mut accum, "download: 47.5%|50000000|105327346|1.00MiB/s|00:10");
        assert_eq!(half.downloaded, 50_000_000);
        assert!((half.percent.unwrap() - 47.47).abs() < 0.01);
        // The estimate refines DOWN mid-download: the total never
        // shrinks, and the percent never falls with it.
        let refined = feed(&mut accum, "download: 55.6%|50000000|90000000|1.00MiB/s|00:10");
        assert_eq!(refined.downloaded, 50_000_000);
        assert_eq!(refined.total, Some(105_327_346));
        assert!((refined.percent.unwrap() - 47.47).abs() < 0.01);
    }

    #[test]
    fn parse_progress_line_reads_template_and_ignores_junk() {
        let progress = parse_progress_line("download: 45.2%|123456|234567|1.23MiB/s|00:30").unwrap();
        assert_eq!(progress.downloaded, 123456);
        assert_eq!(progress.total, Some(234567));
        assert!((progress.percent.unwrap() - 45.2).abs() < 0.001);
        assert_eq!(progress.phase, "Downloading");
        // Default yt-dlp line shape (no template) is ignored, not a crash.
        assert!(parse_progress_line("[download]  45.2% of 123.45MiB at 1.23MiB/s ETA 00:30").is_none());
        assert!(parse_progress_line("[download] Destination: video.mp4").is_none());
        assert!(parse_progress_line("").is_none());
        assert!(parse_progress_line("download: not-a-number|1|2").is_none());
        assert!(parse_progress_line("download: 150%|1|2").is_none());
        // A missing percent is a real sample with no percent, not a
        // dropped line — the UI keeps the row's last percent.
        let unknown = parse_progress_line("download: N/A|12345|234567").unwrap();
        assert_eq!(unknown.percent, None);
        assert_eq!(unknown.downloaded, 12345);
        let unknown = parse_progress_line("download: Unknown|12345|").unwrap();
        assert_eq!(unknown.percent, None);
        assert_eq!(unknown.total, None);
        // Total unknown: yt-dlp can report a bare downloaded count.
        let no_total = parse_progress_line("download: 10.0%|500|").unwrap();
        assert_eq!(no_total.total, None);
    }

    #[test]
    fn stderr_detail_picks_last_error_line_and_caps() {
        // WARNING lines open the stderr; the real failure is the
        // last ERROR line, and it is what the detail must carry.
        let detail = stderr_detail(
            "WARNING: [youtube] abc: falling back to the generic extractor\nERROR: [youtube] abc: Unable to download API page: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed\n",
        );
        assert!(detail.contains("CERTIFICATE_VERIFY_FAILED"), "detail lost the cause: {detail}");
        assert!(!detail.contains("falling back"), "detail picked a WARNING line: {detail}");
        assert!(!detail.contains('\n'), "detail must be one line: {detail}");
        // No ERROR line: the last non-empty line is the detail.
        assert_eq!(stderr_detail("WARNING: something odd\n"), "WARNING: something odd");
        assert_eq!(stderr_detail(""), "");
        assert_eq!(stderr_detail("  \n  \n"), "");
        // Capped at 500 chars.
        let long = format!("ERROR: {}", "x".repeat(2000));
        assert_eq!(stderr_detail(&long).chars().count(), YTDLP_DETAIL_MAX_CHARS);
    }

    #[test]
    fn ytdlp_failure_keeps_label_and_carries_detail() {
        let failure = YtDlpFailure::from_stderr(
            "ERROR: HTTP Error 429: Too Many Requests",
        );
        // Display is the label only, so every existing to_string()
        // caller keeps reading the label.
        assert_eq!(failure.to_string(), failure_label("ERROR: HTTP Error 429: Too Many Requests"));
        assert!(failure.detail.contains("429"), "detail lost the status: {}", failure.detail);
        // The failure survives anyhow: the host downcasts it back out.
        let error = anyhow::Error::new(YtDlpFailure::from_stderr("ERROR: HTTP Error 429: Too Many Requests"));
        let back = error.downcast_ref::<YtDlpFailure>().expect("downcast lost the failure");
        assert!(back.detail.contains("429"));
        assert_eq!(error.to_string(), failure_label("ERROR: HTTP Error 429: Too Many Requests"));
    }

    #[test]
    fn failure_label_maps_each_design_case() {
        assert!(failure_label("ERROR: Sign in to confirm you're not a bot").starts_with("YouTube wants a login"));
        assert!(failure_label("ERROR: Private video").starts_with("This video is removed"));
        assert!(failure_label("ERROR: Video unavailable").starts_with("This video is removed"));
        assert!(failure_label("ERROR: HTTP Error 404: Not Found").starts_with("This video is removed"));
        assert!(failure_label("WARNING: No supported JavaScript runtime could be found").starts_with("Deno is missing"));
        assert!(failure_label("ERROR: HTTP Error 403: Forbidden").starts_with("YouTube refused"));
        assert!(failure_label("ERROR: Unsupported URL: https://example.com/").starts_with("This page is not"));
        assert!(failure_label("ERROR: [youtube] abc: Failed to extract player response").starts_with("YouTube changed"));
        // A WARNING that merely mentions the extractor must not win
        // the label when the real failure is elsewhere (an SSL
        // error here): the bare "extractor" match used to blame
        // "YouTube changed" for those.
        assert!(failure_label("WARNING: [youtube] abc: falling back to the generic extractor\nERROR: [youtube] abc: Unable to download API page: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed").contains("download helper"));
        assert!(failure_label("something totally new").contains("download helper"));
    }

    // Live info marks every row live, fps rides on the format,
    // and the subtitles dict attaches one entry per language.
    #[tokio::test]
    async fn map_formats_marks_live_and_attaches_subtitles_and_fps() {
        let info = json!({
            "title": "Live stream",
            "is_live": true,
            "formats": [
                {"format_id": "137", "ext": "mp4", "height": 1080, "tbr": 4500.0, "fps": 30.0, "vcodec": "avc1", "acodec": "none", "url": "https://cdn.example.test/v1080"},
                {"format_id": "140", "ext": "m4a", "height": null, "tbr": 128.0, "vcodec": "none", "acodec": "mp4a", "url": "https://cdn.example.test/a140"}
            ],
            "subtitles": {
                "en": [{"url": "https://cdn.example.test/en.vtt", "ext": "vtt"}],
                "es": [{"url": "https://cdn.example.test/es.ttml", "ext": "ttml"}]
            }
        });
        let variants = map_formats(&info).await;
        assert_eq!(variants.len(), 2);
        let video = variants.iter().find(|variant| variant.height == Some(1080)).unwrap();
        assert_eq!(video.is_live, Some(true));
        assert_eq!(video.fps, Some(30.0));
        let subtitles = video.subtitles.as_ref().expect("subtitles must ride on the video row");
        assert_eq!(subtitles.len(), 2);
        assert_eq!(subtitles[0].language, "en");
        assert_eq!(subtitles[0].format, "vtt");
        assert_eq!(subtitles[1].format, "ttml");
        let audio = variants.iter().find(|variant| variant.audio_only == Some(true)).unwrap();
        assert_eq!(audio.is_live, Some(true));
        assert!(audio.subtitles.is_some(), "the audio row carries the same subtitle list");
    }

    #[tokio::test]
    async fn map_formats_skips_unusable_subtitle_formats() {
        let info = json!({
            "formats": [
                {"format_id": "18", "ext": "mp4", "height": 360, "tbr": 500.0, "vcodec": "avc1", "acodec": "mp4a", "url": "https://cdn.example.test/v18"}
            ],
            "subtitles": {
                "en": [{"url": "https://cdn.example.test/en.json3", "ext": "json3"}]
            }
        });
        let variants = map_formats(&info).await;
        assert_eq!(variants.len(), 1);
        assert!(variants[0].subtitles.is_none(), "a format the downloader cannot serve must not be faked into a row");
    }

    #[test]
    fn tool_ids_and_pins_are_stable() {
        assert_eq!(YtDlpTool::from_id("ytdlp"), Some(YtDlpTool::YtDlp));
        assert_eq!(YtDlpTool::from_id("yt-dlp"), Some(YtDlpTool::YtDlp));
        assert_eq!(YtDlpTool::from_id("deno"), Some(YtDlpTool::Deno));
        assert_eq!(YtDlpTool::from_id("nope"), None);
        assert_eq!(YtDlpTool::YtDlp.display_name(), "yt-dlp");
        assert_eq!(YtDlpTool::Deno.display_name(), "Deno");
        assert!(!YTDLP_VERSION.is_empty());
        assert_eq!(YTDLP_EXE_SHA256.len(), 64);
        assert_eq!(DENO_ZIP_SHA256.len(), 64);
        assert!(PLAYER_CLIENT_CHAIN.starts_with("default,android_vr"));
        assert!(is_youtube_url("https://www.youtube.com/watch?v=x"));
        assert!(is_youtube_url("https://youtu.be/x"));
        assert!(!is_youtube_url("https://www.instagram.com/p/x"));
    }

    #[test]
    fn tools_dir_override_and_paths() {
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", "/tmp/thunderload-tools-test");
        assert_eq!(
            tool_path(YtDlpTool::YtDlp),
            PathBuf::from("/tmp/thunderload-tools-test").join(YtDlpTool::YtDlp.file_name())
        );
        assert_eq!(
            tool_path(YtDlpTool::Deno),
            PathBuf::from("/tmp/thunderload-tools-test").join(YtDlpTool::Deno.file_name())
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
    }

    #[test]
    fn tool_file_names_and_download_urls_are_per_os() {
        // No `.exe` and no Windows asset URL off Windows.
        if cfg!(target_os = "windows") {
            assert_eq!(YtDlpTool::YtDlp.file_name(), "yt-dlp.exe");
            assert_eq!(YtDlpTool::Deno.file_name(), "deno.exe");
            assert!(YtDlpTool::YtDlp.download_url().ends_with("yt-dlp.exe"));
            assert!(YtDlpTool::Deno
                .download_url()
                .ends_with("deno-x86_64-pc-windows-msvc.zip"));
        } else if cfg!(target_os = "macos") {
            assert_eq!(YtDlpTool::YtDlp.file_name(), "yt-dlp");
            assert_eq!(YtDlpTool::Deno.file_name(), "deno");
            assert!(YtDlpTool::YtDlp.download_url().ends_with("yt-dlp_macos"));
            assert!(YtDlpTool::Deno.download_url().contains("apple-darwin"));
        } else {
            assert_eq!(YtDlpTool::YtDlp.file_name(), "yt-dlp");
            assert_eq!(YtDlpTool::Deno.file_name(), "deno");
            assert!(YtDlpTool::YtDlp.download_url().ends_with("yt-dlp_linux"));
            assert!(YtDlpTool::Deno
                .download_url()
                .ends_with("deno-x86_64-unknown-linux-gnu.zip"));
        }
        assert!(YtDlpTool::YtDlp.download_url().contains(YTDLP_VERSION));
        assert!(YtDlpTool::Deno.download_url().contains(DENO_VERSION));
    }

    #[test]
    fn sha256_verification_accepts_good_and_rejects_bad() {
        // The old version of this test hashed the literal b"abc" and
        // never called the function under test. This one exercises
        // verify_tool_digest itself; SHA256("abc") is only an
        // arbitrary wrong value here.
        let wrong = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        match YtDlpTool::YtDlp.pinned_sha256() {
            Some(pin) => {
                assert!(verify_tool_digest(YtDlpTool::YtDlp, pin, YtDlpTool::YtDlp.pinned_sha256()).is_ok());
                assert!(verify_tool_digest(YtDlpTool::YtDlp, wrong, YtDlpTool::YtDlp.pinned_sha256()).is_err());
                // A good hash for the wrong tool is still a mismatch.
                assert!(verify_tool_digest(YtDlpTool::YtDlp, DENO_ZIP_SHA256, YtDlpTool::YtDlp.pinned_sha256()).is_err());
            }
            None => {
                // No pin recorded for this platform — every platform
                // has one now, so reaching this arm means a pin went
                // missing: a wrong digest must still be rejected,
                // never silently trusted on first use.
                assert!(verify_tool_digest(YtDlpTool::YtDlp, wrong, YtDlpTool::YtDlp.pinned_sha256()).is_err());
            }
        }
        match YtDlpTool::Deno.pinned_sha256() {
            Some(pin) => {
                assert!(verify_tool_digest(YtDlpTool::Deno, pin, YtDlpTool::Deno.pinned_sha256()).is_ok());
                assert!(verify_tool_digest(YtDlpTool::Deno, wrong, YtDlpTool::Deno.pinned_sha256()).is_err());
            }
            None => {
                // As above: a missing pin must not silently become
                // trust on first use.
                assert!(verify_tool_digest(YtDlpTool::Deno, wrong, YtDlpTool::Deno.pinned_sha256()).is_err());
            }
        }
    }

    // Serializes every test that points THUNDERLOAD_TOOLS_DIR at a
    // scratch dir: the env var is process-global, so two such tests
    // running in parallel would point the tool lookup at each
    // other's dir.
    static TOOLS_DIR_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn write_fake_ytdlp(dir: &std::path::Path, script: &str) -> PathBuf {
        let path = dir.join(YtDlpTool::YtDlp.file_name());
        std::fs::write(&path, script).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        path
    }

    /// Write the fake and record its hash in the sidecar, i.e. simulate
    /// a verified install — inspect/download verify the tool before
    /// executing it, so a fake without a sidecar is refused (its hash
    /// is not the pinned one). Used by every test that spawns the fake
    /// and by the verification tests (which never execute it). The
    /// sidecar is written to `dir` directly (same name the production
    /// code uses: `.{file_name}.sha256`): the tests set
    /// THUNDERLOAD_TOOLS_DIR only after writing the fake, so resolving
    /// the path through tools_dir() here would point at the wrong
    /// (possibly nonexistent) directory.
    fn write_verified_fake_ytdlp(dir: &std::path::Path, script: &str) -> PathBuf {
        let path = write_fake_ytdlp(dir, script);
        let hash = format!("{:x}", Sha256::digest(std::fs::read(&path).unwrap()));
        std::fs::write(
            dir.join(format!(".{}.sha256", YtDlpTool::YtDlp.file_name())),
            hash,
        )
        .unwrap();
        path
    }

    // NOTE (fix round): the fakes are shell scripts named after the
    // platform tool file (`yt-dlp` / `yt-dlp.exe`).
    // They execute on Unix only — Windows CreateProcess cannot run a
    // text file named .exe (ERROR_BAD_EXE_FORMAT), and Windows CI runs
    // `cargo test --workspace`, so the three tests that spawned
    // the fake would fail there. Every test that SPAWNS the fake is
    // therefore #[cfg(unix)]; the pure-function tests run everywhere.
    // A portable (compiled) fake is a follow-up, not this fix.
    #[cfg(unix)]
    fn fake_download_script() -> String {
        // Mimics yt-dlp's observable behavior just enough for the
        // pause/resume/cancel tests: prints a progress line, writes
        // <stem>.part, then sleeps (exec, so the kill lands on sleep
        // itself). A second run finds the .part file and finishes it
        // — the resume path.
        r#"#!/bin/sh
out=""
prev=""
for a in "$@"; do
  if [ "$prev" = "-o" ]; then out="$a"; fi
  prev="$a"
done
stem=$(printf '%s' "$out" | sed 's/\.%(ext)s$//')
echo "download: 10.0%|1024|10240|1.0KiB/s|00:09"
if [ -f "$stem.mp4.part" ]; then
  mv "$stem.mp4.part" "$stem.mp4"
  echo "download: 100.0%|10240|10240|1.0MiB/s|00:00"
  exit 0
fi
printf 'partial content' > "$stem.mp4.part"
exec sleep 30
"#
        .to_string()
    }

    #[test]
    fn verify_tool_digest_accepts_pinned_and_rejects_other() {
        // Pins are recorded in code for every platform (see
        // pinned_sha256) — a wrong digest is rejected at download
        // time on all of them.
        #[cfg(target_os = "windows")]
        {
            assert!(verify_tool_digest(YtDlpTool::YtDlp, YTDLP_EXE_SHA256, YtDlpTool::YtDlp.pinned_sha256()).is_ok());
            assert!(verify_tool_digest(YtDlpTool::Deno, DENO_ZIP_SHA256, YtDlpTool::Deno.pinned_sha256()).is_ok());
            let bad = verify_tool_digest(
                YtDlpTool::YtDlp,
                "0000000000000000000000000000000000000000000000000000000000000000",
                YtDlpTool::YtDlp.pinned_sha256(),
            );
            assert!(bad.is_err());
            assert!(bad.unwrap_err().to_string().contains("SHA256 mismatch"));
            // A good hash for the wrong tool is still a mismatch.
            assert!(verify_tool_digest(YtDlpTool::YtDlp, DENO_ZIP_SHA256, YtDlpTool::YtDlp.pinned_sha256()).is_err());
        }
        #[cfg(not(target_os = "windows"))]
        {
            // Pins are recorded for this platform too (see
            // pinned_sha256): the platform pin is accepted, a wrong
            // digest is rejected, and the other tool's pin is still
            // a mismatch — no trust on first use.
            let ytdlp_pin = YtDlpTool::YtDlp
                .pinned_sha256()
                .expect("yt-dlp pin recorded");
            let deno_pin = YtDlpTool::Deno
                .pinned_sha256()
                .expect("Deno pin recorded");
            assert!(verify_tool_digest(YtDlpTool::YtDlp, ytdlp_pin, YtDlpTool::YtDlp.pinned_sha256()).is_ok());
            assert!(verify_tool_digest(YtDlpTool::Deno, deno_pin, YtDlpTool::Deno.pinned_sha256()).is_ok());
            let bad = verify_tool_digest(
                YtDlpTool::YtDlp,
                "0000000000000000000000000000000000000000000000000000000000000000",
                YtDlpTool::YtDlp.pinned_sha256(),
            );
            assert!(bad.is_err());
            assert!(bad.unwrap_err().to_string().contains("SHA256 mismatch"));
            // A good hash for the wrong tool is still a mismatch.
            assert!(verify_tool_digest(YtDlpTool::YtDlp, deno_pin, YtDlpTool::YtDlp.pinned_sha256()).is_err());
            assert!(verify_tool_digest(YtDlpTool::Deno, ytdlp_pin, YtDlpTool::Deno.pinned_sha256()).is_err());
        }
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn inspect_page_uses_fake_ytdlp_and_maps_formats() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-inspect-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let info = serde_json::to_string(&sample_info()).unwrap();
        write_verified_fake_ytdlp(&dir, &format!("#!/bin/sh\nprintf '%s' '{info}'\n"));
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let inspected = inspect_page("https://www.youtube.com/watch?v=aqz-KE-bpKQ", None)
            .await
            .unwrap();
        assert_eq!(inspected.title.as_deref(), Some("Test video"));
        assert!(inspected
            .variants
            .iter()
            .any(|v| v.height == Some(1080) && v.representation_id.as_deref() == Some("248")));
        assert!(inspected.variants.iter().any(|v| v.audio_only == Some(true)));
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    fn write_deno_with_sidecar(dir: &std::path::Path, contents: &[u8], sidecar_for: &[u8]) {
        std::fs::write(dir.join(YtDlpTool::Deno.file_name()), contents).unwrap();
        let hash = format!("{:x}", Sha256::digest(sidecar_for));
        std::fs::write(
            dir.join(format!(".{}.sha256", YtDlpTool::Deno.file_name())),
            hash,
        )
        .unwrap();
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn inspect_refuses_swapped_deno_without_running_ytdlp() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-inspect-swapped-deno-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let info = serde_json::to_string(&sample_info()).unwrap();
        write_verified_fake_ytdlp(
            &dir,
            &format!(
                "#!/bin/sh\ntouch '{}/ran'\nprintf '%s' '{info}'\n",
                dir.display()
            ),
        );
        write_deno_with_sidecar(&dir, b"swapped-deno", b"installed-deno");
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let error = inspect_page("https://www.youtube.com/watch?v=aqz-KE-bpKQ", None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Deno"), "{error}");
        assert!(!dir.join("ran").exists(), "yt-dlp ran with a swapped Deno");
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn download_refuses_swapped_deno_without_running_ytdlp() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-download-swapped-deno-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        write_verified_fake_ytdlp(
            &dir,
            &format!("#!/bin/sh\ntouch '{}/ran'\nexit 0\n", dir.display()),
        );
        write_deno_with_sidecar(&dir, b"swapped-deno", b"installed-deno");
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let (_tx, rx) = watch::channel(DownloadControl::Running);
        let (progress_tx, _rx) = mpsc::unbounded_channel();
        let error = download_page(
            "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
            "248+251",
            &dir.join("video.mp4"),
            None,
            rx,
            progress_tx,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("Deno"), "{error}");
        assert!(!dir.join("ran").exists(), "yt-dlp ran with a swapped Deno");
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn inspect_exposes_only_the_verified_deno_by_path() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-inspect-tool-args-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let info = serde_json::to_string(&sample_info()).unwrap();
        write_verified_fake_ytdlp(
            &dir,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{0}/args.txt'\nprintf '%s' \"$PATH\" > '{0}/path.txt'\nprintf '%s' '{info}'\n",
                dir.display()
            ),
        );
        write_deno_with_sidecar(&dir, b"installed-deno", b"installed-deno");
        for planted in ["ffmpeg", "ffprobe", "node", "bun", "quickjs"] {
            std::fs::write(dir.join(planted), b"planted").unwrap();
        }
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        inspect_page("https://www.youtube.com/watch?v=aqz-KE-bpKQ", None)
            .await
            .unwrap();
        let args = std::fs::read_to_string(dir.join("args.txt")).unwrap();
        let lines: Vec<&str> = args.lines().collect();
        assert!(lines.contains(&"--ignore-config"), "{args}");
        assert!(lines.contains(&"--no-plugin-dirs"), "{args}");
        assert!(lines.contains(&"--no-js-runtimes"), "{args}");
        let runtime = format!("deno:{}", dir.join(YtDlpTool::Deno.file_name()).display());
        assert!(lines.contains(&runtime.as_str()), "{args}");
        let ffmpeg_at = lines
            .iter()
            .position(|line| *line == "--ffmpeg-location")
            .expect("ffmpeg location is pinned");
        assert!(
            !lines[ffmpeg_at + 1].starts_with(&dir.to_string_lossy().to_string()),
            "planted tools ffmpeg exposed: {args}"
        );
        let path = std::fs::read_to_string(dir.join("path.txt")).unwrap();
        assert!(
            !path.split(':').any(|entry| entry == dir.to_string_lossy()),
            "tools dir on child PATH: {path}"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn inspect_and_download_fail_clean_without_tool() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-no-tool-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let error = inspect_page("https://www.youtube.com/watch?v=aqz-KE-bpKQ", None)
            .await
            .unwrap_err();
        assert!(error.downcast_ref::<ToolsMissing>().is_some());
        let (_tx, rx) = watch::channel(DownloadControl::Running);
        let (progress_tx, _rx) = mpsc::unbounded_channel();
        let error = download_page(
            "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
            "248+251",
            &dir.join("video.mp4"),
            None,
            rx,
            progress_tx,
        )
        .await
        .unwrap_err();
        assert!(error.downcast_ref::<ToolsMissing>().is_some());
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn download_page_pause_keeps_part_and_resume_completes() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-pause-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        write_verified_fake_ytdlp(&dir, &fake_download_script());
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let target = dir.join("video.mp4");
        tokio::fs::write(&target, b"").await.unwrap();
        let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
        let target_for_run = target.clone();
        let run = tokio::spawn(async move {
            download_page(
                "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
                "248+251",
                &target_for_run,
                None,
                control_rx,
                progress_tx,
            )
            .await
        });
        // The progress line proves the child is up and writing.
        let progress = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            progress_rx.recv(),
        )
        .await
        .unwrap();
        assert!(progress.is_some());
        let _ = control_tx.send(DownloadControl::Paused);
        let (outcome, produced) = run.await.unwrap().unwrap();
        assert!(matches!(outcome, DownloadOutcome::Paused));
        assert!(produced.is_none());
        assert!(
            dir.join("video.mp4.part").is_file(),
            "pause must keep the .part file"
        );
        // Resume: the same command, same target — the fake finishes it.
        let (_tx2, rx2) = watch::channel(DownloadControl::Running);
        let (progress_tx2, _rx) = mpsc::unbounded_channel();
        let (outcome2, produced2) = download_page(
            "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
            "248+251",
            &target,
            None,
            rx2,
            progress_tx2,
        )
        .await
        .unwrap();
        assert!(matches!(outcome2, DownloadOutcome::Completed));
        assert_eq!(produced2, Some(dir.join("video.mp4")));
        assert!(dir.join("video.mp4").is_file());
        assert!(!dir.join("video.mp4.part").exists());
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn download_page_cancel_deletes_partials() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-cancel-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        write_verified_fake_ytdlp(&dir, &fake_download_script());
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let target = dir.join("video.mp4");
        tokio::fs::write(&target, b"").await.unwrap();
        let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
        let target_for_run = target.clone();
        let run = tokio::spawn(async move {
            download_page(
                "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
                "248+251",
                &target_for_run,
                None,
                control_rx,
                progress_tx,
            )
            .await
        });
        let progress = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            progress_rx.recv(),
        )
        .await
        .unwrap();
        assert!(progress.is_some());
        let _ = control_tx.send(DownloadControl::Cancelled);
        let (outcome, produced) = run.await.unwrap().unwrap();
        assert!(matches!(outcome, DownloadOutcome::Cancelled));
        assert!(produced.is_none());
        assert!(
            !dir.join("video.mp4.part").exists(),
            "cancel must delete the .part file"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    // A pause or cancel that landed before the task ran settles
    // before the tool check: no yt-dlp needs to exist, pause keeps
    // the .part file, cancel deletes it.
    #[tokio::test]
    async fn download_page_stop_before_start_settles_without_tool() {
        let dir = std::env::temp_dir().join(format!("thunderload-ytdlp-stop-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let target = dir.join("video.mp4");
        tokio::fs::write(&target, b"").await.unwrap();
        tokio::fs::write(dir.join("video.mp4.part"), b"partial").await.unwrap();

        let (_tx, rx) = watch::channel(DownloadControl::Paused);
        let (progress_tx, _rx) = mpsc::unbounded_channel();
        let (outcome, produced) = download_page(
            "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
            "248+251",
            &target,
            None,
            rx,
            progress_tx,
        )
        .await
        .unwrap();
        assert!(matches!(outcome, DownloadOutcome::Paused));
        assert!(produced.is_none());
        assert!(dir.join("video.mp4.part").is_file(), "pause before start keeps the .part file");
        assert!(!target.exists(), "pause before start removes the empty reserved target");

        let (_tx, rx) = watch::channel(DownloadControl::Cancelled);
        let (progress_tx, _rx) = mpsc::unbounded_channel();
        let (outcome, produced) = download_page(
            "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
            "248+251",
            &target,
            None,
            rx,
            progress_tx,
        )
        .await
        .unwrap();
        assert!(matches!(outcome, DownloadOutcome::Cancelled));
        assert!(produced.is_none());
        assert!(!dir.join("video.mp4.part").exists(), "cancel before start deletes the .part file");
        assert!(!target.exists(), "cancel before start removes the empty reserved target");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn cleanup_partial_removes_partials_but_keeps_unrelated_files() {
        // Call cleanup_partial directly, a real video.mp4.part
        // must go, while a video.pdf sharing the same stem (the decoy)
        // and the finished video.mp4 must survive. The whitelist is
        // "{stem}." + .part / .part-Frag / .ytdl / .temp. — a file
        // that only shares the stem is never touched.
        let dir = std::env::temp_dir()
            .join(format!("thunderload-cleanup-partial-{}", uuid::Uuid::new_v4()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        tokio::fs::write(dir.join("video.mp4.part"), b"partial").await.unwrap();
        tokio::fs::write(dir.join("video.mp4.part-Frag0"), b"fragment").await.unwrap();
        tokio::fs::write(dir.join("video.mp4.ytdl"), b"info").await.unwrap();
        tokio::fs::write(dir.join("video.pdf"), b"decoy").await.unwrap();
        tokio::fs::write(dir.join("video.mp4"), b"finished").await.unwrap();
        cleanup_partial(&dir.join("video")).await;
        assert!(
            !dir.join("video.mp4.part").exists(),
            "the real .part file must be deleted"
        );
        assert!(
            !dir.join("video.mp4.part-Frag0").exists(),
            "a .part-Frag file must be deleted"
        );
        assert!(
            !dir.join("video.mp4.ytdl").exists(),
            "a .ytdl file must be deleted"
        );
        assert!(
            dir.join("video.pdf").is_file(),
            "the video.pdf decoy must survive"
        );
        assert!(
            dir.join("video.mp4").is_file(),
            "the finished video.mp4 must survive"
        );
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    // Windows-only, like the helper: it does not exist on other
    // platforms, and Windows CI (which runs the full suite) covers it.
    #[cfg(target_os = "windows")]
    #[test]
    fn powershell_quote_doubles_apostrophes() {
        assert_eq!(
            powershell_quote("C:\\Users\\O'Brien\\AppData"),
            "C:\\Users\\O''Brien\\AppData"
        );
        assert_eq!(powershell_quote("plain"), "plain");
        assert_eq!(powershell_quote("a'b'c"), "a''b''c");
    }

    #[test]
    fn failure_label_drm_is_anchored() {
        assert_eq!(
            failure_label("ERROR: This video is DRM protected"),
            "Protected — not downloadable."
        );
        assert_eq!(
            failure_label("ERROR: DRM is not supported for this format"),
            "Protected — not downloadable."
        );
        // A bare "drm" mention with no protection wording is not DRM.
        assert_ne!(
            failure_label("ERROR: https://example.com/drm-video failed"),
            "Protected — not downloadable."
        );
        assert_ne!(
            failure_label("ERROR: protected content"),
            "Protected — not downloadable."
        );
    }

    #[tokio::test]
    async fn verify_tool_on_disk_accepts_sidecar_rejects_swap() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-verify-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        // A verified install: fake + sidecar with its hash.
        write_verified_fake_ytdlp(&dir, "#!/bin/sh\nexit 0\n");
        assert!(verify_tool_on_disk(YtDlpTool::YtDlp).await.is_ok());
        // Swap the binary afterwards: same path, different bytes.
        std::fs::write(dir.join(YtDlpTool::YtDlp.file_name()), b"tampered").unwrap();
        let error = verify_tool_on_disk(YtDlpTool::YtDlp).await.unwrap_err();
        assert!(error.to_string().contains("SHA256 mismatch"));
        // No sidecar at all: the pinned hash applies on every
        // platform now, so a fake that is not the pinned binary is
        // refused; a later swap is still caught (above).
        let _ = std::fs::remove_file(tool_hash_sidecar_path(YtDlpTool::YtDlp));
        assert!(verify_tool_on_disk(YtDlpTool::YtDlp).await.is_err());
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn verify_tool_on_disk_deno_without_sidecar_is_refused() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-verify-deno-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        // A Deno with no recorded hash is unverified, whoever put it
        // there: it is refused and no sidecar is recorded for it.
        let deno = dir.join(YtDlpTool::Deno.file_name());
        std::fs::write(&deno, b"fake-deno").unwrap();
        assert!(!tool_hash_sidecar_path(YtDlpTool::Deno).exists());
        assert!(verify_tool_on_disk(YtDlpTool::Deno).await.is_err());
        assert!(!tool_hash_sidecar_path(YtDlpTool::Deno).exists());
        // With a sidecar recorded at install time it verifies, and
        // a later swap is caught.
        write_deno_with_sidecar(&dir, b"fake-deno", b"fake-deno");
        assert!(verify_tool_on_disk(YtDlpTool::Deno).await.is_ok());
        std::fs::write(&deno, b"swapped-deno").unwrap();
        assert!(verify_tool_on_disk(YtDlpTool::Deno).await.is_err());
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn ensure_tool_noop_when_present_and_verified() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-ensure-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        write_verified_fake_ytdlp(&dir, "#!/bin/sh\nexit 0\n");
        let before = std::fs::read(dir.join(YtDlpTool::YtDlp.file_name())).unwrap();
        // No progress channel needed: a present, verified tool returns
        // without downloading (no network is touched).
        let path = ensure_tool(YtDlpTool::YtDlp, None).await.unwrap();
        assert_eq!(path, dir.join(YtDlpTool::YtDlp.file_name()));
        assert_eq!(
            std::fs::read(dir.join(YtDlpTool::YtDlp.file_name())).unwrap(),
            before
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn version_lines_parse_and_compare() {
        assert_eq!(parse_dotted_version("2026.10.26"), Some(vec![2026, 10, 26]));
        assert_eq!(
            parse_dotted_version("deno 2.9.8 (stable, release, x86_64-unknown-linux-gnu)"),
            Some(vec![2, 9, 8])
        );
        assert_eq!(parse_dotted_version("no version here"), None);
        assert_eq!(version_label("deno 2.9.10 (stable)"), "2.9.10");
        // Numeric, not lexical: 2.9.10 is newer than 2.9.8.
        assert_eq!(
            compare_versions(&[2, 9, 10], &[2, 9, 8]),
            std::cmp::Ordering::Greater
        );
        assert_eq!(
            compare_versions(&[2, 9], &[2, 9, 0]),
            std::cmp::Ordering::Equal
        );
    }

    #[test]
    fn sha256sum_files_parse_in_both_published_formats() {
        let hash = "cba84b26e0df5ae7f74fc66b86a95b866872a86292ebd84fa1e959927edd93bf";
        // Plain "hash  filename" line.
        assert_eq!(
            parse_sha256sum(&format!("{hash}  deno.zip\n")),
            Some(hash.to_string())
        );
        // PowerShell Get-FileHash table, uppercase hash.
        let table = format!(
            "Algorithm       Hash                                                                   Path\n---------       ----                                                                   ----\nSHA256          {}       C:\\deno.zip\n",
            hash.to_ascii_uppercase()
        );
        assert_eq!(parse_sha256sum(&table), Some(hash.to_string()));
        // No hash, or two different hashes: refuse.
        assert_eq!(parse_sha256sum("nothing here"), None);
        assert_eq!(
            parse_sha256sum(&format!("{hash} {}\n", "0".repeat(64))),
            None
        );
    }

    #[test]
    fn deno_latest_release_reply_is_validated() {
        let asset = deno_asset_name();
        let reply = json!({
            "tag_name": "v2.9.10",
            "assets": [
                { "name": asset },
                { "name": format!("{asset}.sha256sum") },
            ],
        });
        assert_eq!(
            parse_deno_latest_release(&reply).unwrap(),
            ("2.9.10".to_string(), vec![2, 9, 10])
        );
        // Missing checksum asset, prerelease-style tag, junk tag.
        let no_checksum = json!({ "tag_name": "v2.9.10", "assets": [{ "name": asset }] });
        assert!(parse_deno_latest_release(&no_checksum).is_err());
        for tag in ["v2.9.10-rc.1", "2.9.10", "v2.9", "latest"] {
            let reply = json!({
                "tag_name": tag,
                "assets": [{ "name": asset }, { "name": format!("{asset}.sha256sum") }],
            });
            assert!(parse_deno_latest_release(&reply).is_err(), "tag {tag} accepted");
        }
    }

    #[test]
    fn ytdlp_latest_release_reply_is_validated() {
        let asset = ytdlp_asset_name();
        let reply = json!({
            "tag_name": "2026.11.01",
            "assets": [
                { "name": asset },
                { "name": "SHA2-256SUMS" },
                { "name": "yt-dlp.tar.gz" },
            ],
        });
        assert_eq!(
            parse_ytdlp_latest_release(&reply).unwrap(),
            ("2026.11.01".to_string(), vec![2026, 11, 1])
        );
        // Missing checksums asset, nightly-style tag, junk tag.
        let no_sums = json!({ "tag_name": "2026.11.01", "assets": [{ "name": asset }] });
        assert!(parse_ytdlp_latest_release(&no_sums).is_err());
        for tag in ["v2026.11.01", "2026.11", "latest", "../2026.11.01", "2026.11.01-rc1"] {
            let reply = json!({
                "tag_name": tag,
                "assets": [{ "name": asset }, { "name": "SHA2-256SUMS" }],
            });
            assert!(parse_ytdlp_latest_release(&reply).is_err(), "tag {tag} accepted");
        }
    }

    #[test]
    fn ytdlp_sha256sums_pick_the_asset_line() {
        let wanted = "a".repeat(64);
        let other = "b".repeat(64);
        let sums = format!(
            "{other}  yt-dlp.tar.gz\n{wanted}  yt-dlp_linux\n{other}  yt-dlp.exe\n"
        );
        assert_eq!(
            parse_ytdlp_sha256sums(&sums, "yt-dlp_linux").as_deref(),
            Some(wanted.as_str())
        );
        // No line for the asset, a malformed hash, and two
        // conflicting lines all refuse instead of guessing.
        assert!(parse_ytdlp_sha256sums(&sums, "yt-dlp_macos").is_none());
        assert!(parse_ytdlp_sha256sums("xyz  yt-dlp_linux\n", "yt-dlp_linux").is_none());
        let conflict = format!("{wanted}  yt-dlp_linux\n{other}  yt-dlp_linux\n");
        assert!(parse_ytdlp_sha256sums(&conflict, "yt-dlp_linux").is_none());
    }

    #[test]
    fn ensure_messages_say_what_happened() {
        let present = ToolEnsureResult {
            path: PathBuf::from("/tools/deno"),
            downloaded: false,
            version: Some("2.9.8".to_string()),
        };
        assert_eq!(
            present.message(YtDlpTool::Deno),
            "Deno is already installed (2.9.8). Nothing was downloaded."
        );
        let fetched = ToolEnsureResult {
            downloaded: true,
            ..present
        };
        assert_eq!(
            fetched.message(YtDlpTool::Deno),
            "Deno downloaded and verified (2.9.8)."
        );
    }

    #[tokio::test]
    async fn ensure_tool_report_noop_says_already_installed() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-ensure-report-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        write_verified_fake_ytdlp(&dir, "#!/bin/sh\nexit 0\n");
        let report = ensure_tool_report(YtDlpTool::YtDlp, None).await.unwrap();
        assert!(!report.downloaded, "present tool must not be fetched again");
        assert!(report
            .message(YtDlpTool::YtDlp)
            .contains("already installed"));
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn ytdlp_update_without_install_says_download_first() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-update-absent-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let error = check_ytdlp_update().await.unwrap_err();
        assert!(error.to_string().contains("not installed yet"), "{error}");
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn failed_deno_unpack_keeps_the_installed_copy() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-deno-keep-old-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        std::fs::write(tool_path(YtDlpTool::Deno), b"working-deno").unwrap();
        let zip = dir.join("deno-bad.zip");
        std::fs::write(&zip, b"this is not a zip file").unwrap();
        assert!(install_deno_zip(&zip, &dir).await.is_err());
        assert_eq!(
            std::fs::read(tool_path(YtDlpTool::Deno)).unwrap(),
            b"working-deno",
            "a failed update must not delete the working Deno"
        );
        assert!(!zip.exists());
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn tool_install_swaps_and_rolls_back_on_wrong_version() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-swap-rollback-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        // Installed Deno 2.9.8 with its sidecar.
        let old = "#!/bin/sh\necho 'deno 2.9.8 (stable)'\n";
        std::fs::write(tool_path(YtDlpTool::Deno), old).unwrap();
        let old_hash = format!("{:x}", Sha256::digest(old.as_bytes()));
        write_tool_hash_sidecar(YtDlpTool::Deno, &old_hash).unwrap();
        // A staged binary reporting the wrong version is refused
        // and the old copy, sidecar included, comes back.
        let staged = dir.join("staged-deno");
        std::fs::write(&staged, "#!/bin/sh\necho 'deno 9.9.9 (stable)'\n").unwrap();
        let error = finish_tool_install(YtDlpTool::Deno, &staged, Some(&[3, 0, 0]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("previous copy was restored"), "{error}");
        assert_eq!(std::fs::read_to_string(tool_path(YtDlpTool::Deno)).unwrap(), old);
        assert_eq!(
            std::fs::read_to_string(tool_hash_sidecar_path(YtDlpTool::Deno)).unwrap(),
            old_hash
        );
        // The right version swaps in and verifies.
        std::fs::write(&staged, "#!/bin/sh\necho 'deno 3.0.0 (stable)'\n").unwrap();
        let version = finish_tool_install(YtDlpTool::Deno, &staged, Some(&[3, 0, 0]))
            .await
            .unwrap();
        assert_eq!(version.as_deref(), Some("3.0.0"));
        assert!(verify_tool_on_disk(YtDlpTool::Deno).await.is_ok());
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains("-backup-"))
            .collect();
        assert!(leftovers.is_empty(), "backup leaked: {leftovers:?}");
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn tool_temp_paths_are_unique_per_attempt() {
        // The Deno unpack race: two overlapping downloads shared one
        // fixed temp name. Two attempts must never get the same path.
        let dir = PathBuf::from("/tmp/thunderload-tools-test");
        let first = unique_tool_temp_path(&dir, YtDlpTool::Deno);
        let second = unique_tool_temp_path(&dir, YtDlpTool::Deno);
        assert_ne!(first, second);
        assert!(first
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with(".deno"));
        // Deno's temp must end in `.zip`: Windows unpacks it with
        // Expand-Archive, which rejects any other extension.
        assert!(first.extension().unwrap() == "zip");
        let ytdlp_first = unique_tool_temp_path(&dir, YtDlpTool::YtDlp);
        assert!(ytdlp_first.extension().unwrap() == "tmp");
    }

    #[tokio::test]
    async fn install_deno_zip_removes_temp_zip_on_unpack_failure() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-deno-unpack-fail-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        // Not a zip at all: the extractor fails, and the error must
        // carry the extractor's own words, not just the generic line.
        let zip = dir.join("deno-bad.zip");
        std::fs::write(&zip, b"this is not a zip file").unwrap();
        let error = install_deno_zip(&zip, &dir).await.unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("Could not unpack the Deno download"),
            "opaque error, extractor detail lost: {message}"
        );
        assert!(
            message.len() > "Could not unpack the Deno download".len(),
            "extractor stderr was not included: {message}"
        );
        // The failed attempt leaks nothing: no temp zip, no scratch
        // dir, no half-installed binary.
        assert!(!zip.exists(), "temp zip leaked after unpack failure");
        assert!(!tool_path(YtDlpTool::Deno).exists());
        let leftovers: Vec<_> = std::fs::read_dir(&dir).unwrap().collect();
        assert!(
            leftovers.is_empty(),
            "scratch dir leaked after unpack failure: {leftovers:?}"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn install_deno_zip_installs_from_a_real_zip() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-deno-unpack-ok-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        // A real zip holding a fake `deno` at its top level.
        let src = dir.join("zip-src");
        tokio::fs::create_dir_all(&src).await.unwrap();
        std::fs::write(src.join(YtDlpTool::Deno.file_name()), b"fake-deno").unwrap();
        let zip = dir.join("deno.zip");
        let packed = std::process::Command::new("zip")
            .arg("-q")
            .arg(&zip)
            .arg(YtDlpTool::Deno.file_name())
            .current_dir(&src)
            .status()
            .expect("zip CLI is required for this test");
        assert!(packed.success(), "zip CLI could not pack the fake Deno");
        // A leftover partial exe from an older crashed unpack must
        // not survive the install.
        std::fs::write(tool_path(YtDlpTool::Deno), b"half-written").unwrap();
        install_deno_zip(&zip, &dir).await.unwrap();
        assert_eq!(
            std::fs::read(tool_path(YtDlpTool::Deno)).unwrap(),
            b"fake-deno"
        );
        // Success leaves the zip for the caller to delete, and no
        // scratch directory behind.
        assert!(zip.exists(), "install must not delete the zip on success");
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            leftovers.iter().all(|name| !name.starts_with(".deno-extract-")),
            "scratch dir leaked after a successful install: {leftovers:?}"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn inspect_page_timeout_kills_child() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-timeout-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        // The fake writes one heartbeat line per second forever; if
        // the timeout kills it, the log stops growing.
        let alive = dir.join("alive.log");
        write_verified_fake_ytdlp(
            &dir,
            &format!(
                "#!/bin/sh\nwhile true; do echo alive >> '{}'; sleep 1; done\n",
                alive.display()
            ),
        );
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        std::env::set_var("THUNDERLOAD_YTDLP_INSPECT_TIMEOUT_SECS", "1");
        let result = inspect_page("https://www.youtube.com/watch?v=aqz-KE-bpKQ", None).await;
        std::env::remove_var("THUNDERLOAD_YTDLP_INSPECT_TIMEOUT_SECS");
        let error = result.unwrap_err();
        assert!(error.to_string().contains("took too long"));
        // If the child were orphaned it would keep writing heartbeats;
        // killed at ~1 s it stops after at most 3 lines (scheduling).
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let lines = std::fs::read_to_string(&alive)
            .map(|text| text.lines().count())
            .unwrap_or(0);
        assert!(
            lines <= 3,
            "orphaned inspect child kept running: {lines} heartbeats"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[cfg(unix)]
    fn fake_stdout_closes_script() -> String {
        // Prints a progress line, writes the .part file, then CLOSES
        // stdout and sleeps 10 s: download_page's stdout-closed
        // branch must stay responsive to Pause during that window.
        r#"#!/bin/sh
out=""
prev=""
for a in "$@"; do
  if [ "$prev" = "-o" ]; then out="$a"; fi
  prev="$a"
done
stem=$(printf '%s' "$out" | sed 's/\.%(ext)s$//')
echo "download: 10.0%|1024|10240|1.0KiB/s|00:09"
printf 'partial content' > "$stem.part"
exec 1>&-
sleep 10
mv "$stem.part" "$stem.mp4"
exit 0
"#
        .to_string()
    }

    #[cfg(unix)]
    fn fake_orphan_pipes_script(orphan_secs: u32, exit_after_orphan: bool) -> String {
        // Prints a progress line, writes the .part file, then spawns
        // an orphaned sleep that inherits stdout+stderr, so both
        // pipes stay open. With exit_after_orphan the fake finishes
        // the file and exits at once (completion case: the exit must
        // be noticed even though no EOF ever arrives); otherwise it
        // execs a long sleep and stays alive (pause case).
        let tail = if exit_after_orphan {
            "mv \"$stem.part\" \"$stem.mp4\"\necho \"download: 100.0%|10240|10240|1.0MiB/s|00:00\"\nexit 0\n"
        } else {
            "exec sleep 30\n"
        };
        format!(
            r#"#!/bin/sh
out=""
prev=""
for a in "$@"; do
  if [ "$prev" = "-o" ]; then out="$a"; fi
  prev="$a"
done
stem=$(printf '%s' "$out" | sed 's/\.%(ext)s$//')
echo "download: 10.0%|1024|10240|1.0KiB/s|00:09"
printf 'partial content' > "$stem.part"
( sleep {} ) &
{}"#,
            orphan_secs, tail
        )
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn download_page_completes_when_orphan_holds_pipes_open() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-orphan-complete-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        // The fake exits at once while an orphaned `sleep 10` holds
        // stdout+stderr open: without a child.wait() arm the loop
        // only wakes on a stdout line, so it would sit here ~10 s
        // even though the download is already done.
        write_verified_fake_ytdlp(&dir, &fake_orphan_pipes_script(10, true));
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let target = dir.join("video.mp4");
        tokio::fs::write(&target, b"").await.unwrap();
        let (_tx, control_rx) = watch::channel(DownloadControl::Running);
        let (progress_tx, _rx) = mpsc::unbounded_channel();
        let started = std::time::Instant::now();
        let (outcome, produced) = download_page(
            "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
            "248+251",
            &target,
            None,
            control_rx,
            progress_tx,
        )
        .await
        .unwrap();
        let elapsed = started.elapsed();
        assert!(matches!(outcome, DownloadOutcome::Completed));
        assert_eq!(produced, Some(dir.join("video.mp4")));
        assert!(dir.join("video.mp4").is_file());
        assert!(
            elapsed < std::time::Duration::from_secs(7),
            "completion with an orphan holding the pipes took {elapsed:?} — the child exit was not a wakeup"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn download_page_pause_with_orphan_holding_pipes() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-orphan-pause-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        // The fake stays alive (exec sleep 30) with an orphaned
        // `sleep 30` holding stdout+stderr open: a pause must be
        // answered at once, not when a pipe closes or the child
        // exits on its own.
        write_verified_fake_ytdlp(&dir, &fake_orphan_pipes_script(30, false));
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let target = dir.join("video.mp4");
        tokio::fs::write(&target, b"").await.unwrap();
        let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
        let target_for_run = target.clone();
        let started = std::time::Instant::now();
        let run = tokio::spawn(async move {
            download_page(
                "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
                "248+251",
                &target_for_run,
                None,
                control_rx,
                progress_tx,
            )
            .await
        });
        let progress = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            progress_rx.recv(),
        )
        .await
        .unwrap();
        assert!(progress.is_some());
        let _ = control_tx.send(DownloadControl::Paused);
        let (outcome, produced) = run.await.unwrap().unwrap();
        let elapsed = started.elapsed();
        assert!(matches!(outcome, DownloadOutcome::Paused));
        assert!(produced.is_none());
        assert!(
            elapsed < std::time::Duration::from_secs(7),
            "pause with an orphan holding the pipes took {elapsed:?}"
        );
        assert!(
            dir.join("video.part").is_file(),
            "pause must keep the .part file"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn download_page_pause_in_stdout_closed_window() {
        let _guard = TOOLS_DIR_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join("thunderload-wait-window-test");
        let _ = tokio::fs::remove_dir_all(&dir).await;
        tokio::fs::create_dir_all(&dir).await.unwrap();
        write_verified_fake_ytdlp(&dir, &fake_stdout_closes_script());
        std::env::set_var("THUNDERLOAD_TOOLS_DIR", &dir);
        let target = dir.join("video.mp4");
        tokio::fs::write(&target, b"").await.unwrap();
        let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel();
        let target_for_run = target.clone();
        let started = std::time::Instant::now();
        let run = tokio::spawn(async move {
            download_page(
                "https://www.youtube.com/watch?v=aqz-KE-bpKQ",
                "248+251",
                &target_for_run,
                None,
                control_rx,
                progress_tx,
            )
            .await
        });
        // Progress proves the child is up; stdout closes right after.
        let progress = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            progress_rx.recv(),
        )
        .await
        .unwrap();
        assert!(progress.is_some());
        // Let stdout close, then pause inside the window where the
        // child still lives for 10 s. Fixed code answers at once;
        // the old bare wait() would answer only after ~10 s, with
        // Completed instead of Paused.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let _ = control_tx.send(DownloadControl::Paused);
        let (outcome, produced) = run.await.unwrap().unwrap();
        let elapsed = started.elapsed();
        assert!(matches!(outcome, DownloadOutcome::Paused));
        assert!(produced.is_none());
        assert!(
            elapsed < std::time::Duration::from_secs(7),
            "pause in the stdout-closed window took {elapsed:?} — the wait was not covered"
        );
        assert!(
            dir.join("video.part").is_file(),
            "pause must keep the .part file"
        );
        std::env::remove_var("THUNDERLOAD_TOOLS_DIR");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn audio_only_selector_recognises_audio_ids_and_combos() {
        // Audio-only selectors (single ids, bestaudio, vcodec=none)
        // must never get --remux-video mp4; combined selectors must.
        assert!(is_audio_only_selector("bestaudio"));
        assert!(is_audio_only_selector("ba"));
        assert!(is_audio_only_selector("140"));
        assert!(is_audio_only_selector("251"));
        assert!(is_audio_only_selector("140[vcodec=none]"));
        assert!(is_audio_only_selector("bestaudio/best"));
        assert!(!is_audio_only_selector("137+140"));
        assert!(!is_audio_only_selector("248+251"));
        assert!(!is_audio_only_selector("137"));
        assert!(!is_audio_only_selector("bestvideo+bestaudio"));
        assert!(!is_audio_only_selector("best"));
    }

    #[tokio::test]
    async fn produced_file_for_stem_ignores_non_media_siblings() {
        let dir = std::env::temp_dir()
            .join(format!("thunderload-produced-stem-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        // The finished file plus the siblings yt-dlp leaves next to
        // it: subtitles, a thumbnail, a leftover .part and an info
        // file. The old code returned None whenever more than one
        // file shared the stem.
        tokio::fs::write(dir.join("video.mp4"), b"media").await.unwrap();
        tokio::fs::write(dir.join("video.en.vtt"), b"subs").await.unwrap();
        tokio::fs::write(dir.join("video.jpg"), b"thumb").await.unwrap();
        tokio::fs::write(dir.join("video.mp4.part"), b"partial").await.unwrap();
        tokio::fs::write(dir.join("video.info.json"), b"{}").await.unwrap();
        let found = produced_file_for_stem(&dir.join("video")).await;
        assert_eq!(found, Some(dir.join("video.mp4")));
        // No media file at all: still None, not a sibling.
        tokio::fs::remove_file(dir.join("video.mp4")).await.unwrap();
        assert_eq!(produced_file_for_stem(&dir.join("video")).await, None);
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn temp_cookies_file_is_exact_origin_only() {
        let session = SessionHeaders {
            cookies: Some("session=abc; other=def".into()),
            origin: Some("https://example.com".into()),
            ..Default::default()
        };
        let file = TempCookiesFile::write(&session, "https://example.com/watch")
            .await
            .unwrap()
            .expect("cookies apply to the page origin");
        let text = tokio::fs::read_to_string(&file.path).await.unwrap();
        // Second field is "include subdomains": FALSE keeps the
        // cookies exact-origin instead of widening them.
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            assert!(
                line.starts_with("example.com\tFALSE\t"),
                "cookie line must be exact-origin: {line}"
            );
        }
        assert!(text.contains("session\tabc"));
    }

    // Tool downloads through the multi-connection engine (2026-11-25).

    #[test]
    fn tool_speed_tracker_reports_average_speed_and_eta() {
        let start = std::time::Instant::now();
        let tracker = ToolSpeedTracker { started_at: start };
        // 1 MB in 1 s, 10 MB total: 1 MB/s, 9 s left.
        let (speed, eta) =
            tracker.update_at(1_000_000, Some(10_000_000), start + Duration::from_secs(1));
        assert_eq!(speed, Some(1_000_000));
        assert_eq!(eta, Some(9));
        // 5 MB in 2 s: 2.5 MB/s, 2 s left.
        let (speed, eta) =
            tracker.update_at(5_000_000, Some(10_000_000), start + Duration::from_secs(2));
        assert_eq!(speed, Some(2_500_000));
        assert_eq!(eta, Some(2));
    }

    #[test]
    fn tool_speed_tracker_withholds_speed_while_too_early_or_empty() {
        let start = std::time::Instant::now();
        let tracker = ToolSpeedTracker { started_at: start };
        // First 100 ms: no rate yet, however many bytes arrived —
        // one chunk in one millisecond would read as GB/s.
        assert_eq!(
            tracker.update_at(1_000_000, Some(10_000_000), start + Duration::from_millis(50)),
            (None, None)
        );
        // Nothing downloaded yet: no rate even after the window.
        assert_eq!(
            tracker.update_at(0, Some(10_000_000), start + Duration::from_secs(1)),
            (None, None)
        );
        // Unknown total: speed yes, ETA no.
        assert_eq!(
            tracker.update_at(2_000_000, None, start + Duration::from_secs(1)),
            (Some(2_000_000), None)
        );
        // Complete: ETA is 0, not a division by zero.
        assert_eq!(
            tracker.update_at(10_000_000, Some(10_000_000), start + Duration::from_secs(5)),
            (Some(2_000_000), Some(0))
        );
    }

    // A local HTTP server serving one fixed body, modeled on the
    // resumable downloader's `spawn_range_server` but with the knobs
    // these tests need: range support on or off, and a per-chunk drip
    // so a transfer lasts long enough for progress events to carry
    // speed. Each connection runs on its own thread — the resumable
    // harness serves connections inline, which would serialize the
    // segments and hide the parallelism this test observes.
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    struct ToolServerStats {
        /// Peak simultaneous in-flight Range GETs.
        max_range_in_flight: AtomicUsize,
        range_in_flight: AtomicUsize,
        /// 206 responses served.
        partial_responses: AtomicUsize,
    }

    fn tool_test_body(size: usize) -> Vec<u8> {
        // Offset-dependent bytes, so a wrong range corrupts the file
        // instead of passing silently.
        (0..size).map(|i| (i % 251) as u8).collect()
    }

    fn spawn_tool_server(
        body_size: usize,
        range_support: bool,
        chunk_size: usize,
        chunk_delay: Duration,
    ) -> (String, Arc<ToolServerStats>, Arc<AtomicBool>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let body = Arc::new(tool_test_body(body_size));
        let stats = Arc::new(ToolServerStats {
            max_range_in_flight: AtomicUsize::new(0),
            range_in_flight: AtomicUsize::new(0),
            partial_responses: AtomicUsize::new(0),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = shutdown.clone();
        let thread_stats = stats.clone();
        let handle = thread::spawn(move || {
            while !thread_shutdown.load(Ordering::Relaxed) {
                let (stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(3));
                        continue;
                    }
                    Err(_) => break,
                };
                let _ = stream.set_nonblocking(false);
                let body = body.clone();
                let stats = thread_stats.clone();
                thread::spawn(move || {
                    serve_tool_connection(
                        stream,
                        &body,
                        range_support,
                        chunk_size,
                        chunk_delay,
                        &stats,
                    );
                });
            }
        });
        (format!("http://{address}/tool.bin"), stats, shutdown, handle)
    }

    fn serve_tool_connection(
        mut stream: std::net::TcpStream,
        body: &[u8],
        range_support: bool,
        chunk_size: usize,
        chunk_delay: Duration,
        stats: &ToolServerStats,
    ) {
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        loop {
            match stream.read(&mut buffer) {
                Ok(0) | Err(_) => return,
                Ok(count) => {
                    request.extend_from_slice(&buffer[..count]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
            }
        }
        let request = String::from_utf8_lossy(&request);
        let mut lines = request.lines();
        let first = lines.next().unwrap_or_default();
        let is_head = first.starts_with("HEAD ");
        let range = request.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("range")
                .then(|| value.trim().to_string())
        });
        let if_range = request.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("if-range")
                .then(|| value.trim().to_string())
        });
        const ETAG: &str = "\"tool-v1\"";
        let total = body.len();
        if is_head {
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nETag: {ETAG}\r\n{}Connection: close\r\n\r\n",
                if range_support {
                    "Accept-Ranges: bytes\r\n"
                } else {
                    ""
                }
            );
            let _ = stream.write_all(headers.as_bytes());
            return;
        }
        // Parse "bytes=START-" / "bytes=START-END".
        let parsed_range = range.as_deref().and_then(|value| {
            let value = value.strip_prefix("bytes=")?;
            let (start, end) = value.split_once('-')?;
            let start: usize = start.parse().ok()?;
            let end: usize = if end.is_empty() {
                total - 1
            } else {
                end.parse().ok()?
            };
            (start <= end && end < total).then_some((start, end))
        });
        let can_range = range_support
            && parsed_range.is_some()
            && if_range.as_deref().is_none_or(|value| value == ETAG);
        if can_range {
            let (start, end) = parsed_range.unwrap();
            let payload = &body[start..=end];
            stats.partial_responses.fetch_add(1, Ordering::Relaxed);
            let in_flight = stats.range_in_flight.fetch_add(1, Ordering::Relaxed) + 1;
            stats
                .max_range_in_flight
                .fetch_max(in_flight, Ordering::Relaxed);
            let headers = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nETag: {ETAG}\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {start}-{end}/{total}\r\nConnection: close\r\n\r\n",
                payload.len()
            );
            if stream.write_all(headers.as_bytes()).is_err() {
                stats.range_in_flight.fetch_sub(1, Ordering::Relaxed);
                return;
            }
            for chunk in payload.chunks(chunk_size) {
                if stream.write_all(chunk).is_err() {
                    break;
                }
                thread::sleep(chunk_delay);
            }
            stats.range_in_flight.fetch_sub(1, Ordering::Relaxed);
        } else {
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nETag: {ETAG}\r\n{}Connection: close\r\n\r\n",
                if range_support {
                    "Accept-Ranges: bytes\r\n"
                } else {
                    ""
                }
            );
            if stream.write_all(headers.as_bytes()).is_err() {
                return;
            }
            for chunk in body.chunks(chunk_size) {
                if stream.write_all(chunk).is_err() {
                    break;
                }
                thread::sleep(chunk_delay);
            }
        }
    }

    #[tokio::test]
    async fn tool_download_uses_segments_against_range_server() {
        let body_size = 4 * 1024 * 1024;
        let (url, stats, shutdown, handle) =
            spawn_tool_server(body_size, true, 32 * 1024, Duration::from_millis(40));
        let dir = std::env::temp_dir()
            .join(format!("thunderload-tool-segments-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let temp = dir.join(".tool-download.tmp");
        let expected = tool_test_body(body_size);
        download_tool_file(YtDlpTool::YtDlp, &url, &temp, None)
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&temp).await.unwrap(), expected);
        // Segments really ran in parallel: more than one Range GET
        // was in flight at once, and the server served 206s.
        assert!(
            stats.max_range_in_flight.load(Ordering::Relaxed) >= 2,
            "segmented path must overlap Range requests, max in flight was {}",
            stats.max_range_in_flight.load(Ordering::Relaxed)
        );
        assert!(stats.partial_responses.load(Ordering::Relaxed) >= 2);
        shutdown.store(true, Ordering::Relaxed);
        let _ = handle.join();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn tool_download_falls_back_without_range_support() {
        // 3 MiB is over the 2 MiB segmentation threshold, so a
        // range-capable server WOULD segment it — the fallback is
        // the server's doing, not the size's.
        let body_size = 3 * 1024 * 1024;
        let (url, stats, shutdown, handle) =
            spawn_tool_server(body_size, false, 128 * 1024, Duration::from_millis(2));
        let dir = std::env::temp_dir()
            .join(format!("thunderload-tool-fallback-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let temp = dir.join(".tool-download.tmp");
        let expected = tool_test_body(body_size);
        download_tool_file(YtDlpTool::YtDlp, &url, &temp, None)
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&temp).await.unwrap(), expected);
        // No Range was ever honored: the sequential path served the
        // whole body with plain 200s.
        assert_eq!(stats.partial_responses.load(Ordering::Relaxed), 0);
        shutdown.store(true, Ordering::Relaxed);
        let _ = handle.join();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn tool_download_progress_carries_speed_and_eta() {
        let body_size = 4 * 1024 * 1024;
        let (url, _stats, shutdown, handle) =
            spawn_tool_server(body_size, true, 32 * 1024, Duration::from_millis(50));
        let dir = std::env::temp_dir()
            .join(format!("thunderload-tool-progress-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let temp = dir.join(".tool-download.tmp");
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<ToolDownloadProgress>();
        let download = tokio::spawn(async move {
            download_tool_file(YtDlpTool::YtDlp, &url, &temp, Some(progress_tx)).await
        });
        let mut events = Vec::new();
        while let Some(event) = progress_rx.recv().await {
            events.push(event);
        }
        download.await.unwrap().unwrap();
        assert!(!events.is_empty(), "a download must emit progress");
        assert!(
            events.iter().any(|event| event.speed_bps.is_some()),
            "at least one event must carry speed, got {} events: {events:?}",
            events.len()
        );
        assert!(
            events.iter().any(|event| event.eta_secs.is_some()),
            "at least one event must carry ETA, got {} events: {events:?}",
            events.len()
        );
        let last = events.last().unwrap();
        assert_eq!(last.percent, Some(100.0));
        assert_eq!(last.downloaded, body_size as u64);
        assert_eq!(last.total, Some(body_size as u64));
        shutdown.store(true, Ordering::Relaxed);
        let _ = handle.join();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
