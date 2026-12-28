mod download;
mod grabber;
mod jobcontrols;
mod jobstore;
mod link;
mod session;
mod video;
mod ytdlp;

pub use download::{
    default_download_dir, download_url, download_url_resumable,
    download_url_resumable_with_connections, partial_download_metadata_path, partial_download_path,
    reserve_download_path, safe_filename, with_extension, DownloadControl, DownloadOutcome,
    DownloadProgress, GlobalRateLimiter, DEFAULT_RESUMABLE_CONNECTIONS,
};
pub use grabber::{
    crawl_site_media, crawl_site_media_with_session, extract_page_links, extract_page_media,
    grab_page_media, grab_page_media_with_session, CrawlOptions, GrabKind, PageMedia,
    PageMediaList, DEFAULT_CRAWL_MAX_DEPTH, DEFAULT_CRAWL_MAX_PAGES, MAX_CRAWL_DEPTH,
    MAX_CRAWL_ITEMS, MAX_CRAWL_PAGES, MAX_ITEMS as GRAB_MAX_ITEMS,
};
pub use jobcontrols::{finish_action, FinishAction, JobControls, PauseOutcome};
pub use jobstore::{now_ms, store_file_name, JobKind, JobOrigin, JobRecord, JobState, JobStore, Recurrence};
pub use session::{
    auth_failure_label, error_detail, error_text, map_auth_error, SessionHeaders,
    AUTH_REQUIRED_MESSAGE,
};
pub use video::{
    dash_output_extension, dash_work_dir, download_dash, download_dash_resumable, download_hls,
    download_hls_live, download_hls_resumable, download_hls_subtitles, hls_output_extension,
    hls_work_dir, inspect_video, set_ffmpeg_override, HlsSelection, SubtitleVariant, VideoVariant,
};
pub use ytdlp::{
    check_ytdlp_update, download_page, download_tool, ensure_tool, ensure_tool_report,
    failure_label, fallback_format_selector, format_selector, format_size_bytes, inspect_page,
    inspect_page_with, map_formats, parse_progress_line, stderr_detail, tool_path, tool_present,
    tool_status, tools_dir, update_deno, verify_tool, ToolDownloadProgress, ToolEnsureResult,
    ToolStatus, ToolsMissing, YtDlpFailure, YtDlpInspect,
    YtDlpTool, DENO_VERSION, DENO_ZIP_SHA256, PLAYER_CLIENT_CHAIN, YTDLP_DETAIL_MAX_CHARS,
    YTDLP_EXE_SHA256, YTDLP_VERSION,
};

pub use link::{
    start_link_server, DownloadRequest, InspectRequest, JobAction, LinkError, LinkFuture,
    LinkHandle, LinkHost, LinkServerConfig, PairedBrowserView, PairingRequest, SubtitlesRequest,
    ToolRequest, LINK_PORT, LINK_PROTOCOL_VERSION,
};
