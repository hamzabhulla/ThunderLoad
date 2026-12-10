//! Site grabber (Slice 7, crawl added for the IDM #13 blocker): collect
//! downloadable media URLs from one page, or crawl a whole site starting
//! from that page.
//!
//! Two entry points share one classifier so the desktop and the extension
//! agree on what counts as media:
//! - `extract_page_media` — pure function over page HTML. The desktop
//!   `grab_page_media` command fetches the page and calls it. This path
//!   sees only the static HTML the server returns: pages that need a login
//!   or load media with JavaScript may show nothing. The browser
//!   extension's content script is the full path — it reads the live DOM.
//! - The extension content script (`extension/content.js`) runs the same
//!   rules over the live DOM (`<video>`/`<audio>` sources, `<a href>`
//!   links, resource timings) and reports into the popup.
//!
//! The crawl (`crawl_site_media`) follows same-origin links from the
//! start page, breadth-first, and collects media from every page it
//! visits. It is deliberately narrower than a full site spider: no
//! templates, no saved projects, no scheduled or synchronised runs.
//!
//! Limits, kept honest on purpose:
//! - Single page by default: `grab_page_media` fetches one page only,
//!   at most 100 items (`MAX_ITEMS`); `truncated` says when the page
//!   held more.
//! - A crawl stops at `CrawlOptions::max_pages` pages,
//!   `CrawlOptions::max_depth` link hops from the start page, and
//!   `CrawlOptions::max_items` media items overall, whichever comes
//!   first. Pages already visited are never fetched twice, so a site
//!   that links in circles still terminates. Off-origin links are never
//!   followed unless `same_origin` is turned off. Pages are fetched one
//!   at a time through the same client and timeouts as a single grab,
//!   so a crawl does not hammer the host.
//! - `data:`/`blob:`/`javascript:` URLs are skipped — the engine cannot
//!   fetch them — as are non-HTTP(S) URLs and URLs whose path has no
//!   recognizable media extension. A page that hides its streams behind
//!   MSE/blob URLs therefore shows nothing downloadable, rather than a
//!   broken entry.

use anyhow::{anyhow, Context, Result};
use crate::session::SessionHeaders;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::download::{safe_filename, with_extension};

/// Maximum media items reported for one page. The extension popup uses
/// the same cap, so both surfaces agree.
pub const MAX_ITEMS: usize = 100;

/// Default crawl size: at most 20 pages per crawl. A small site fits;
/// a large one stops instead of running away.
pub const DEFAULT_CRAWL_MAX_PAGES: usize = 20;

/// Default crawl depth: links 2 hops out from the start page. Depth 0
/// is the start page only — exactly the single-page grab.
pub const DEFAULT_CRAWL_MAX_DEPTH: usize = 2;

/// Hard ceilings on a crawl, applied even when the caller asks for more,
/// so no dialog value can turn a crawl into an unbounded fetch loop.
pub const MAX_CRAWL_PAGES: usize = 100;
pub const MAX_CRAWL_DEPTH: usize = 5;
pub const MAX_CRAWL_ITEMS: usize = 1000;

/// Largest page body the desktop grabber will read (R3). Real link
/// pages are kilobytes; 8 MiB is far above any of them.
pub const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;

/// The media extensions the grabber recognizes, in both the engine and
/// the extension content script. Playlists first: a `.m3u8`/`.mpd` is a
/// stream to inspect, not a file to save as-is.
const MEDIA_EXTENSIONS: &[&str] = &[
    "m3u8", "mpd", "mp4", "m4v", "mov", "webm", "mkv", "avi", "mp3", "m4a", "aac", "wav", "ogg",
    "opus", "flac", "pdf", "zip",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GrabKind {
    Direct,
    Hls,
    Dash,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageMedia {
    pub url: String,
    pub kind: GrabKind,
    /// File name derived from the URL path (percent-decoded, sanitized).
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageMediaList {
    pub items: Vec<PageMedia>,
    /// True when the page held more than `MAX_ITEMS` media URLs.
    pub truncated: bool,
    /// Pages whose fetch succeeded: 1 for a single-page grab; for a
    /// crawl, every page fetched, including one skipped after landing
    /// off-site (its media is not harvested) and pages that held no
    /// media. A page whose fetch failed is not counted. Defaults to 0
    /// when reading a result written before this field existed.
    #[serde(default)]
    pub pages_visited: usize,
}

/// Options for a site crawl (`crawl_site_media`). Every field has a
/// default, so a caller may send only the ones it wants to change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CrawlOptions {
    /// Most pages to fetch, start page included.
    pub max_pages: usize,
    /// Most link hops out from the start page. 0 is the start page only.
    pub max_depth: usize,
    /// Most media items to report across the whole crawl.
    pub max_items: usize,
    /// When true (the default), only links on the start page's origin
    /// are followed. Turning this off follows links anywhere — the
    /// desktop leaves it on.
    pub same_origin: bool,
    /// Substring filters: a page link or media URL containing any of
    /// these is skipped. Empty means no filtering.
    pub exclude_patterns: Vec<String>,
    /// Media extension allow-list, e.g. `["mp4", "mp3"]`. `None` (the
    /// default) accepts every media extension the grabber recognizes.
    /// Compared case-insensitively, without the leading dot.
    pub extensions: Option<Vec<String>>,
}

impl Default for CrawlOptions {
    fn default() -> Self {
        CrawlOptions {
            max_pages: DEFAULT_CRAWL_MAX_PAGES,
            max_depth: DEFAULT_CRAWL_MAX_DEPTH,
            max_items: MAX_ITEMS,
            same_origin: true,
            exclude_patterns: Vec::new(),
            extensions: None,
        }
    }
}

impl CrawlOptions {
    /// Clamp every limit into its honest range: a 0 page/item count
    /// fetches nothing useful, and the hard ceilings keep any caller
    /// from asking for an unbounded crawl.
    fn normalized(&self) -> CrawlOptions {
        CrawlOptions {
            max_pages: self.max_pages.clamp(1, MAX_CRAWL_PAGES),
            max_depth: self.max_depth.min(MAX_CRAWL_DEPTH),
            max_items: self.max_items.clamp(1, MAX_CRAWL_ITEMS),
            same_origin: self.same_origin,
            exclude_patterns: self.exclude_patterns.clone(),
            extensions: self.extensions.as_ref().map(|extensions| {
                extensions
                    .iter()
                    .map(|extension| {
                        extension
                            .trim()
                            .trim_start_matches('.')
                            .to_ascii_lowercase()
                    })
                    .filter(|extension| !extension.is_empty())
                    .collect()
            }),
        }
    }

    fn excluded(&self, url: &str) -> bool {
        self.exclude_patterns
            .iter()
            .any(|pattern| !pattern.is_empty() && url.contains(pattern.as_str()))
    }

    fn extension_allowed(&self, path: &str) -> bool {
        let Some(allowed) = &self.extensions else {
            return true;
        };
        let lower = percent_decode(path).to_ascii_lowercase();
        let Some(ext) = lower.rsplit('.').next() else {
            return false;
        };
        if !lower.contains('.') || ext.contains('/') {
            return false;
        }
        allowed.iter().any(|wanted| wanted == ext)
    }
}

fn classify(path: &str) -> Option<GrabKind> {
    // Decode first: a path like `/file%2Emp4` has no literal dot, so
    // classify the decoded form (F6). The extension itself is what
    // matters, and a decoded `%2F` cannot change that.
    let decoded = percent_decode(path);
    let lower = decoded.to_ascii_lowercase();
    let ext = lower.rsplit('.').next()?;
    if !lower.contains('.') || ext.contains('/') {
        return None;
    }
    match ext {
        "m3u8" => Some(GrabKind::Hls),
        "mpd" => Some(GrabKind::Dash),
        _ if MEDIA_EXTENSIONS.contains(&ext) => Some(GrabKind::Direct),
        _ => None,
    }
}

/// Percent-decode one URL path segment (`%20` -> space, `+` stays a
/// plus). Invalid sequences are left as-is rather than failing the name.
fn percent_decode(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = |b: u8| (b as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn name_for(url: &Url, kind: GrabKind) -> String {
    let last = url
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .unwrap_or("");
    let decoded = percent_decode(last);
    match kind {
        GrabKind::Direct => safe_filename(&decoded, "download.bin"),
        // A playlist assembles to one MP4 file, so the item is named
        // after the playlist stem with an .mp4 extension — the same
        // name the extension popup derives for the same stream.
        // Slice 7c (Gemini claim 9): only a known media extension is
        // replaced, so "my.video" keeps its name ("my.video.mp4")
        // instead of losing ".video" to "my.mp4".
        GrabKind::Hls | GrabKind::Dash => with_extension(&safe_filename(&decoded, "video"), "mp4"),
    }
}

/// Read one attribute value starting at `pos` (just past the `=`).
/// Returns the value and the position just after it, or `None` when the
/// attribute has no readable value.
fn read_attr_value(html: &str, mut pos: usize) -> Option<(String, usize)> {
    let bytes = html.as_bytes();
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos >= bytes.len() {
        return None;
    }
    let quote = bytes[pos];
    if quote == b'"' || quote == b'\'' {
        let start = pos + 1;
        let mut end = start;
        while end < bytes.len() && bytes[end] != quote {
            end += 1;
        }
        if end >= bytes.len() {
            return None;
        }
        Some((html[start..end].to_string(), end + 1))
    } else {
        let start = pos;
        let mut end = start;
        while end < bytes.len()
            && !bytes[end].is_ascii_whitespace()
            && bytes[end] != b'>'
            && bytes[end] != b'"'
            && bytes[end] != b'\''
            && !(bytes[end] == b'/' && bytes.get(end + 1) == Some(&b'>'))
        {
            end += 1;
        }
        if end == start {
            return None;
        }
        Some((html[start..end].to_string(), end))
    }
}

/// Decode the one HTML entity that routinely appears inside attribute
/// URLs (`&amp;` for `&`). Other entities are left untouched — a URL
/// carrying one is still fetched verbatim rather than mangled.
fn decode_entities(value: &str) -> String {
    value.replace("&amp;", "&").replace("&#38;", "&")
}

fn is_skippable_scheme(value: &str) -> bool {
    let lower = value.trim_start().to_ascii_lowercase();
    lower.starts_with("data:")
        || lower.starts_with("blob:")
        || lower.starts_with("javascript:")
        || lower.starts_with("mailto:")
        || lower.starts_with("tel:")
        || lower.starts_with('#')
}

fn find_bytes(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    let mut i = from;
    while i + needle.len() <= haystack.len() {
        if &haystack[i..i + needle.len()] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Blank out spans of the lowercased HTML that are not markup — inline
/// `<script>`/`<style>` bodies and `<!-- -->` comments — so a `src=`
/// string inside JavaScript or a comment is not mistaken for a real
/// attribute (F5). Blanking replaces chars with spaces, so byte
/// positions stay aligned with the original HTML the values are read
/// from.
fn blank_non_markup(lower: &str) -> String {
    let mut bytes = lower.as_bytes().to_vec();
    // Script/style bodies first: a `<!--` inside JavaScript used to
    // blank the rest of the document (the comment pass ran first and
    // treated it as a comment opener). Blanked script bodies no longer
    // contain `<!--`, so the comment pass after them only sees real
    // comments.
    for (start_marker, end_marker) in [
        ("<script", "</script"),
        ("<style", "</style"),
        ("<!--", "-->"),
    ] {
        let mut from = 0;
        while let Some(start) = find_bytes(&bytes, start_marker.as_bytes(), from) {
            let end = match find_bytes(&bytes, end_marker.as_bytes(), start + start_marker.len()) {
                Some(e) if end_marker == "-->" => e + end_marker.len(),
                Some(e) => {
                    let mut close = e + end_marker.len();
                    while close < bytes.len() && bytes[close] != b'>' {
                        close += 1;
                    }
                    if close < bytes.len() { close + 1 } else { bytes.len() }
                }
                None => bytes.len(),
            };
            for b in &mut bytes[start..end] {
                *b = b' ';
            }
            from = end;
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// One real attribute with a value: byte offsets into the blanked,
/// lowercased HTML of the attribute name and of the first byte after
/// the `=`. Offsets line up with the original HTML because blanking
/// only replaces bytes with spaces, never shifting anything.
struct AttrValue {
    name_at: usize,
    name_len: usize,
    value_at: usize,
}

/// Walks real tags and yields their attributes with values, in
/// document order.
///
/// The old scan searched the whole document for the substrings `src`
/// / `href`, so it matched inside other attributes' quoted values
/// and in bare body text (M-19). This walk only ever looks inside
/// `<...>` tags: it finds the next `<`, takes the tag up to its `>`
/// outside quotes, then walks the attributes left to right, skipping
/// each value whole — quoted or unquoted — so a `src=` string inside
/// another attribute's value is never mistaken for an attribute.
/// Text outside tags is never entered. `<textarea>`, `<title>` and
/// `<xmp>` hold raw text, not markup, so opening one skips ahead to its end
/// tag instead of parsing the text inside as tags. Script/style
/// bodies and comments never reach this walk: `blank_non_markup`
/// already replaced them with spaces.
struct TagAttrs<'a> {
    bytes: &'a [u8],
    /// Where to resume: inside the current tag, or at its end (which
    /// means "find the next tag").
    pos: usize,
    /// Offset of the current tag's closing `>` (or the document end
    /// for an unterminated tag); 0 when no tag is open.
    tag_end: usize,
}

impl<'a> TagAttrs<'a> {
    fn new(lower: &'a str) -> Self {
        TagAttrs {
            bytes: lower.as_bytes(),
            pos: 0,
            tag_end: 0,
        }
    }

    /// End of the tag starting at `lt`: the first `>` outside quotes,
    /// or the document end when the tag never closes.
    fn find_tag_end(&self, lt: usize) -> usize {
        let mut i = lt + 1;
        let mut quote = 0u8;
        while i < self.bytes.len() {
            let b = self.bytes[i];
            if quote != 0 {
                if b == quote {
                    quote = 0;
                }
            } else if b == b'"' || b == b'\'' {
                quote = b;
            } else if b == b'>' {
                return i;
            }
            i += 1;
        }
        self.bytes.len()
    }

    /// Skip whitespace and `/` inside the current tag.
    fn skip_separators(&mut self) {
        while self.pos < self.tag_end
            && (self.bytes[self.pos].is_ascii_whitespace() || self.bytes[self.pos] == b'/')
        {
            self.pos += 1;
        }
    }

    /// Skip one attribute value starting at `self.pos` (just past the
    /// `=`): a quoted value up to its closing quote, an unquoted value
    /// up to whitespace or the tag end.
    fn skip_value(&mut self) {
        while self.pos < self.tag_end && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
        if self.pos >= self.tag_end {
            return;
        }
        let quote = self.bytes[self.pos];
        if quote == b'"' || quote == b'\'' {
            self.pos += 1;
            while self.pos < self.tag_end && self.bytes[self.pos] != quote {
                self.pos += 1;
            }
            if self.pos < self.tag_end {
                self.pos += 1; // closing quote
            }
        } else {
            while self.pos < self.tag_end
                && !self.bytes[self.pos].is_ascii_whitespace()
                && self.bytes[self.pos] != b'>'
            {
                self.pos += 1;
            }
        }
    }
}

impl<'a> Iterator for TagAttrs<'a> {
    type Item = AttrValue;

    fn next(&mut self) -> Option<AttrValue> {
        loop {
            // No open tag, or the current one is exhausted: find the
            // next `<`.
            if self.pos >= self.tag_end {
                let Some(lt) = find_bytes(self.bytes, b"<", self.pos) else {
                    return None;
                };
                self.tag_end = self.find_tag_end(lt);
                self.pos = lt + 1;
                // Skip the tag name (`</name`, `<!doctype`, `<?xml`):
                // a name is the run up to whitespace, `=`, `/` or
                // `>`. Skipping it keeps a tag named e.g. `src` from
                // being read as an attribute, and closing tags and
                // declarations have no attributes worth yielding.
                while self.pos < self.tag_end
                    && !self.bytes[self.pos].is_ascii_whitespace()
                    && self.bytes[self.pos] != b'='
                    && self.bytes[self.pos] != b'/'
                    && self.bytes[self.pos] != b'>'
                {
                    self.pos += 1;
                }
                // Raw-text elements: skip to the matching end tag so
                // markup-looking text inside is never parsed as tags.
                // `lower` is already lowercased, so the names compare
                // directly. A leading `/` is a closing tag, which has
                // no body to skip.
                let name = &self.bytes[lt + 1..self.pos];
                let name = if name.first() == Some(&b'/') {
                    &name[1..]
                } else {
                    name
                };
                if name == b"textarea" || name == b"title" || name == b"xmp" {
                    let end_marker: &[u8] = if name == b"textarea" {
                        b"</textarea"
                    } else if name == b"title" {
                        b"</title"
                    } else {
                        b"</xmp"
                    };
                    match find_bytes(self.bytes, end_marker, self.tag_end) {
                        Some(end) => {
                            // Resume just past the end tag's `>`.
                            self.pos = self.find_tag_end(end) + 1;
                            self.tag_end = self.pos;
                        }
                        None => {
                            // Unterminated raw-text element: nothing
                            // after it is markup.
                            self.pos = self.bytes.len();
                            self.tag_end = self.pos;
                            return None;
                        }
                    }
                    continue;
                }
            }
            // Inside a tag: walk attributes left to right.
            self.skip_separators();
            if self.pos >= self.tag_end {
                continue; // tag exhausted; the loop top finds the next
            }
            let name_at = self.pos;
            while self.pos < self.tag_end
                && !self.bytes[self.pos].is_ascii_whitespace()
                && self.bytes[self.pos] != b'='
                && self.bytes[self.pos] != b'/'
                && self.bytes[self.pos] != b'>'
            {
                self.pos += 1;
            }
            if self.pos == name_at {
                // Stray `=` or similar: move past it so the walk
                // always advances.
                self.pos += 1;
                continue;
            }
            let name_len = self.pos - name_at;
            // Skip whitespace; a value follows only after `=`.
            while self.pos < self.tag_end && self.bytes[self.pos].is_ascii_whitespace() {
                self.pos += 1;
            }
            if self.pos >= self.tag_end || self.bytes[self.pos] != b'=' {
                // Valueless attribute (`controls`, `disabled`): the
                // next attribute starts where this name ended.
                continue;
            }
            let value_at = self.pos + 1;
            // `skip_value` starts just past the `=`, so advance past
            // it first: without this the quote check inside
            // `skip_value` reads the `=` itself, the quoted branch is
            // dead code, and a quoted value is skipped only up to its
            // first whitespace or `>` — re-entering mid-value and
            // mistaking an inner `src=`/`href=` for an attribute.
            self.pos += 1;
            self.skip_value();
            return Some(AttrValue {
                name_at,
                name_len,
                value_at,
            });
        }
    }
}

/// Collect media URLs from raw page HTML.
///
/// Scans `src`/`href` attribute values (any element — `<video>`,
/// `<audio>`, `<source>`, `<a>`, `<img>`, `<link>` — the media
/// extension filter decides what counts), resolves relative URLs
/// against `base_url`, deduplicates, and caps the list at `MAX_ITEMS`.
/// Only real attributes inside real tags count: a `src=`/`href=`
/// string inside another attribute's value, in bare body text, or
/// inside `<script>`, `<style>`, `<textarea>`, `<title>`, `<xmp>` or an HTML
/// comment is ignored. Attribute names must stand alone (`data-src`
/// and `srcset` do not match), and values are read quoted or
/// unquoted.
pub fn extract_page_media(html: &str, base_url: &str) -> PageMediaList {
    extract_page_media_filtered(html, base_url, &CrawlOptions::default(), MAX_ITEMS)
}

/// The filtered form: a crawl passes its options so the extension
/// allow-list and exclude patterns apply per page, with `cap` as that
/// page's remaining share of the crawl-wide item budget. The public
/// single-page path calls this with the defaults, so its behaviour is
/// unchanged.
fn extract_page_media_filtered(
    html: &str,
    base_url: &str,
    options: &CrawlOptions,
    cap: usize,
) -> PageMediaList {
    let base = match Url::parse(base_url) {
        Ok(url) => url,
        Err(_) => {
            return PageMediaList {
                items: Vec::new(),
                truncated: false,
                pages_visited: 0,
            };
        }
    };
    let lower = blank_non_markup(&html.to_ascii_lowercase());
    let mut items: Vec<PageMedia> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut truncated = false;
    for attr in TagAttrs::new(&lower) {
        let name = &lower[attr.name_at..attr.name_at + attr.name_len];
        if name != "src" && name != "href" {
            continue;
        }
        let Some((raw, _after)) = read_attr_value(html, attr.value_at) else {
            continue;
        };
        let value = decode_entities(raw.trim());
        if value.is_empty() || is_skippable_scheme(&value) {
            continue;
        }
        let Ok(url) = base.join(&value) else {
            continue;
        };
        if !matches!(url.scheme(), "http" | "https") {
            continue;
        }
        let Some(kind) = classify(url.path()) else {
            continue;
        };
        let normalized = url.to_string();
        if options.excluded(&normalized) || !options.extension_allowed(url.path()) {
            continue;
        }
        if !seen.insert(normalized.clone()) {
            continue;
        }
        if items.len() >= cap {
            truncated = true;
            break;
        }
        let name = name_for(&url, kind);
        items.push(PageMedia {
            url: normalized,
            kind,
            name,
        });
    }
    PageMediaList {
        items,
        truncated,
        pages_visited: 0,
    }
}

/// Collect the navigable links of a page: every `href` value that
/// resolves to an HTTP(S) URL, in first-seen order, deduplicated, with
/// the fragment stripped (two links to the same page with different
/// anchors are one page to crawl). Media links are included here — the
/// crawl, not this function, decides a media file is not a page to
/// fetch. `src` values are not links, and only real `href` attributes
/// inside real tags count, as in `extract_page_media`.
pub fn extract_page_links(html: &str, base_url: &str) -> Vec<String> {
    let Ok(base) = Url::parse(base_url) else {
        return Vec::new();
    };
    let lower = blank_non_markup(&html.to_ascii_lowercase());
    let mut links: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for attr in TagAttrs::new(&lower) {
        let name = &lower[attr.name_at..attr.name_at + attr.name_len];
        if name != "href" {
            continue;
        }
        let Some((raw, _after)) = read_attr_value(html, attr.value_at) else {
            continue;
        };
        let value = decode_entities(raw.trim());
        if value.is_empty() || is_skippable_scheme(&value) {
            continue;
        }
        let Ok(mut url) = base.join(&value) else {
            continue;
        };
        if !matches!(url.scheme(), "http" | "https") {
            continue;
        }
        url.set_fragment(None);
        let normalized = url.to_string();
        if seen.insert(normalized.clone()) {
            links.push(normalized);
        }
    }
    links
}

/// One client shared by every page fetch: a fresh `Client` per call
/// still built its own connection pool, so keep-alive connections
/// were re-established on every grab. `Client::clone` is cheap and
/// shares the pool. (The fallback only runs if the fixed builder
/// somehow fails; it is deliberately degraded rather than a panic.)
fn shared_client() -> Result<reqwest::Client> {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client.clone());
    }
    let built = reqwest::Client::builder()
        .user_agent("Mozilla/5.0 ThunderLoad/0.1")
        .redirect(crate::session::validated_redirect_policy())
        .dns_resolver(std::sync::Arc::new(
            crate::session::ValidatingResolver::from_env(),
        ))
        .connect_timeout(std::time::Duration::from_secs(15))
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .context("Could not construct validated HTTP client for page grabber")?;
    Ok(CLIENT.get_or_init(|| built).clone())
}

/// Fetch a page and extract its media links (desktop grabber path).
/// No browser session is attached by default — the desktop has none —
/// so pages that need a login or load media with JavaScript may come
/// back empty. The extension's live-DOM scan is the full path for
/// those pages. Callers that DO hold a session use
/// `grab_page_media_with_session` (Slice 5): the session's cookies,
/// Referer and User-Agent are applied to the page fetch, so a
/// login-walled page answers instead of 403ing.
pub async fn grab_page_media(page_url: &str) -> Result<PageMediaList> {
    grab_page_media_with_session(page_url, None).await
}

/// Same as `grab_page_media`, with a browser session applied to the
/// page fetch. A 401/403 from the page is relabelled as the login
/// message instead of a bare status.
pub async fn grab_page_media_with_session(
    page_url: &str,
    session: Option<&SessionHeaders>,
) -> Result<PageMediaList> {
    let (final_url, html) = fetch_page_html(page_url, session).await?;
    let mut list = extract_page_media(&html, &final_url);
    list.pages_visited = 1;
    Ok(list)
}

/// Fetch one page and return its final URL (after redirects) and body.
/// Shared by the single-page grab and the crawl, so both get the same
/// client, timeouts, login label and 8 MiB body cap.
async fn fetch_page_html(
    page_url: &str,
    session: Option<&SessionHeaders>,
) -> Result<(String, String)> {
    crate::session::validate_public_http_url(page_url)?;
    let client = shared_client()?;
    let request = crate::session::apply_session(session, client.get(page_url), page_url);
    let response = request
        .send()
        .await
        .context("Could not fetch the page")?;
    // A 401/403 is the login wall — show the label alone (Slice 5);
    // anything else keeps its context.
    let mut response = response.error_for_status().context("The page request failed").map_err(
        |error| match crate::session::auth_failure_label(&error) {
            Some(label) => anyhow::Error::msg(label),
            None => error,
        },
    )?;
    let final_url = response.url().to_string();
    // Read the body in chunks with a size cap (R3): an unbounded
    // `response.text()` lets a huge or streaming page eat memory for
    // the full 30 s timeout. 8 MiB is far above any real link page.
    let mut body: Vec<u8> = Vec::new();
    while let Some(chunk) = response.chunk().await.context("Could not read the page")? {
        body.extend_from_slice(&chunk);
        if body.len() > MAX_PAGE_BYTES {
            return Err(anyhow!(
                "Page is larger than {MAX_PAGE_BYTES} bytes; refusing to parse it as a grab source"
            ));
        }
    }
    let html = String::from_utf8_lossy(&body).into_owned();
    Ok((final_url, html))
}

/// Crawl a site starting from `page_url`: follow links breadth-first
/// from the start page and collect media from every page visited, up
/// to the limits in `options` (defaults: 20 pages, depth 2, 100 items,
/// same origin only). Pages are fetched one at a time through the
/// shared client, so a crawl is no harder on the host than repeated
/// single grabs.
///
/// A page that fails to fetch is skipped and the crawl continues with
/// the rest — one dead link does not lose the site — except the start
/// page, whose failure fails the whole crawl exactly like a failed
/// single-page grab. `truncated` is set when a visited page held more
/// media than the remaining item budget, or when the crawl stopped with
/// a queued page still unvisited (a page or item cap was hit). A page
/// whose fetch lands on another origin is skipped when `same_origin`
/// is on: the redirect policy only revalidates each hop as public
/// HTTP(S), so a same-origin link that redirects off-site is not
/// harvested here.
pub async fn crawl_site_media(page_url: &str, options: CrawlOptions) -> Result<PageMediaList> {
    crawl_site_media_with_session(page_url, options, None).await
}

/// Same as `crawl_site_media`, with a browser session applied to every
/// page fetch, so a login-walled site answers instead of 403ing.
pub async fn crawl_site_media_with_session(
    page_url: &str,
    options: CrawlOptions,
    session: Option<&SessionHeaders>,
) -> Result<PageMediaList> {
    let options = options.normalized();
    let start = Url::parse(page_url).context("Could not parse the page URL")?;
    let mut items: Vec<PageMedia> = Vec::new();
    let mut seen_media: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut visited: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut queued: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut frontier: std::collections::VecDeque<(Url, usize)> = std::collections::VecDeque::new();
    frontier.push_back((start.clone(), 0));
    queued.insert(page_url_key(&start));
    let mut truncated = false;
    // Pages actually fetched. `visited` also holds pages whose fetch
    // failed (the key is inserted before the fetch, so a dead page is
    // never re-queued), so the count is tracked separately.
    let mut pages_visited = 0;
    while let Some((page_url, depth)) = frontier.pop_front() {
        if visited.len() >= options.max_pages || items.len() >= options.max_items {
            // The popped page was queued but never visited: a cap
            // stopped the crawl with a known page still unvisited, so
            // more media may exist on it.
            truncated = true;
            break;
        }
        let key = page_url_key(&page_url);
        if !visited.insert(key) {
            continue;
        }
        let is_start = visited.len() == 1;
        let fetched = fetch_page_html(page_url.as_str(), session).await;
        let (final_url, html) = match fetched {
            Ok(fetched) => fetched,
            Err(error) => {
                if is_start {
                    return Err(error);
                }
                continue;
            }
        };
        pages_visited += 1;
        // A same-origin link may redirect off-site, and the redirect
        // policy only checks each hop is public HTTP(S) — never
        // against the start origin. When same-origin is on, a page
        // that landed elsewhere is not harvested: neither its media
        // nor its links.
        let landed_off_site = Url::parse(&final_url)
            .map(|final_page| final_page.origin() != start.origin())
            .unwrap_or(true);
        if options.same_origin && landed_off_site {
            continue;
        }
        let remaining = options.max_items - items.len();
        let page = extract_page_media_filtered(&html, &final_url, &options, remaining);
        truncated |= page.truncated;
        for item in page.items {
            if seen_media.insert(item.url.clone()) {
                items.push(item);
            }
        }
        if depth >= options.max_depth {
            continue;
        }
        let links = extract_page_links(&html, &final_url);
        if items.len() >= options.max_items {
            // The item budget is spent, but this page links onward to a
            // page we would have followed: more media may exist there.
            let onward = links
                .iter()
                .filter_map(|link| Url::parse(link).ok())
                .any(|link_url| {
                    !(options.same_origin && link_url.origin() != start.origin())
                        && !options.excluded(link_url.as_str())
                        && classify(link_url.path()).is_none()
                });
            if onward {
                truncated = true;
            }
            continue;
        }
        for link in links {
            if visited.len() + frontier.len() >= options.max_pages {
                // The page cap stopped us queueing links we know exist:
                // more media may lie beyond them.
                truncated = true;
                break;
            }
            let Ok(link_url) = Url::parse(&link) else {
                continue;
            };
            if options.same_origin && link_url.origin() != start.origin() {
                continue;
            }
            if options.excluded(&link) {
                continue;
            }
            // A link to a media file is already collected as an item;
            // it is not a page to fetch.
            if classify(link_url.path()).is_some() {
                continue;
            }
            let link_key = page_url_key(&link_url);
            if visited.contains(&link_key) || queued.contains(&link_key) {
                continue;
            }
            queued.insert(link_key);
            frontier.push_back((link_url, depth + 1));
        }
    }
    // Stopped early with links still queued: a cap was hit, so more
    // media may exist beyond what is reported.
    if !frontier.is_empty() {
        truncated = true;
    }
    Ok(PageMediaList {
        items,
        truncated,
        pages_visited,
    })
}

/// The visited-set key for a page URL: fragment stripped, so two links
/// to the same page with different anchors count as one page.
fn page_url_key(url: &Url) -> String {
    let mut key = url.clone();
    key.set_fragment(None);
    key.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn html(body: &str) -> String {
        format!("<html><head><title>t</title></head><body>{body}</body></html>")
    }

    #[test]
    fn extracts_video_audio_and_link_sources() {
        let list = extract_page_media(
            &html(
                r#"<video src="/v/clip.mp4" controls></video>
                <video><source src="https://cdn.example.com/a.webm"><source src="https://cdn.example.com/a.mp4"></video>
                <audio src="/a/song.mp3"></audio>
                <audio><source src="/a/song.ogg"></audio>
                <a href="https://files.example.com/doc.pdf">PDF</a>
                <a href="/files/archive.zip">ZIP</a>"#,
            ),
            "https://example.com/page",
        );
        let urls: Vec<&str> = list.items.iter().map(|item| item.url.as_str()).collect();
        assert_eq!(
            urls,
            [
                "https://example.com/v/clip.mp4",
                "https://cdn.example.com/a.webm",
                "https://cdn.example.com/a.mp4",
                "https://example.com/a/song.mp3",
                "https://example.com/a/song.ogg",
                "https://files.example.com/doc.pdf",
                "https://example.com/files/archive.zip",
            ]
        );
        assert!(list.items.iter().all(|item| item.kind == GrabKind::Direct));
        assert_eq!(list.items[0].name, "clip.mp4");
        assert!(!list.truncated);
    }

    #[test]
    fn classifies_playlists_and_resolves_relative_urls() {
        let list = extract_page_media(
            &html(
                r#"<video src="streams/master.m3u8?token=abc"></video>
                <a href="../other/manifest.mpd">DASH</a>
                <a href="/abs/trailer.mov">MOV</a>"#,
            ),
            "https://example.com/dir/page.html",
        );
        assert_eq!(list.items.len(), 3);
        assert_eq!(list.items[0].kind, GrabKind::Hls);
        assert_eq!(list.items[0].url, "https://example.com/dir/streams/master.m3u8?token=abc");
        assert_eq!(list.items[1].kind, GrabKind::Dash);
        assert_eq!(list.items[1].url, "https://example.com/other/manifest.mpd");
        assert_eq!(list.items[2].kind, GrabKind::Direct);
    }

    #[test]
    fn skips_non_media_data_blob_and_javascript_urls() {
        let list = extract_page_media(
            &html(
                r##"<video src="blob:https://example.com/1234"></video>
                <a href="data:video/mp4;base64,AAAA">data</a>
                <a href="javascript:void(0)">js</a>
                <a href="mailto:a@example.com">mail</a>
                <a href="#section">anchor</a>
                <img src="/pic.png">
                <link href="/style.css">
                <a href="https://example.com/real.mp4">real</a>"##,
            ),
            "https://example.com/page",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn comment_opener_inside_script_does_not_blank_the_rest() {
        // P2: a `<!--` inside JavaScript is not a comment opener — the
        // old order blanked from it to the end of the document, so the
        // real link below the script was lost.
        let list = extract_page_media(
            &html(
                r#"<script>var s = '<!-- not a comment';</script>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn deduplicates_and_keeps_first_occurrence_order() {
        let list = extract_page_media(
            &html(
                r#"<a href="/x.mp4">one</a><video src="/x.mp4"></video><a href="/y.mp4">two</a><a href="/x.mp4">again</a>"#,
            ),
            "https://example.com/",
        );
        let urls: Vec<&str> = list.items.iter().map(|item| item.url.as_str()).collect();
        assert_eq!(urls, ["https://example.com/x.mp4", "https://example.com/y.mp4"]);
    }

    #[test]
    fn does_not_match_data_src_or_srcset() {
        let list = extract_page_media(
            &html(
                r#"<img data-src="/lazy.mp4" srcset="/s1.mp4 1x, /s2.mp4 2x"><video src="/real.mp4"></video>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn reads_unquoted_values_and_decodes_amp_entities() {
        let list = extract_page_media(
            &html(r#"<video src=/v/a%20b.mp4></video><a href="/f.mp3?x=1&amp;y=2">m</a>"#),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 2);
        assert_eq!(list.items[0].name, "a b.mp4");
        assert_eq!(list.items[1].url, "https://example.com/f.mp3?x=1&y=2");
    }

    #[test]
    fn attribute_names_are_case_insensitive() {
        let list = extract_page_media(
            &html(r#"<VIDEO SRC="/UP.MP4"></VIDEO><A HREF="/doc.PDF">d</A>"#),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 2);
        assert_eq!(list.items[0].name, "UP.MP4");
    }

    #[test]
    fn caps_at_max_items_and_reports_truncated() {
        let mut body = String::new();
        for i in 0..105 {
            body.push_str(&format!(r#"<a href="/f{i}.mp4">x</a>"#));
        }
        let list = extract_page_media(&html(&body), "https://example.com/");
        assert_eq!(list.items.len(), MAX_ITEMS);
        assert!(list.truncated);
        assert_eq!(list.items[99].url, "https://example.com/f99.mp4");
    }

    #[test]
    fn invalid_base_url_yields_empty_list() {
        let list = extract_page_media(&html(r#"<a href="/x.mp4">x</a>"#), "not a url");
        assert!(list.items.is_empty());
        assert!(!list.truncated);
    }

    #[test]
    fn playlist_names_use_the_playlist_stem_with_mp4() {
        let list = extract_page_media(
            &html(r#"<video src="/streams/master.m3u8"></video><a href="/m/manifest.mpd">d</a>"#),
            "https://example.com/",
        );
        assert_eq!(list.items[0].name, "master.mp4");
        assert_eq!(list.items[1].name, "manifest.mp4");
    }

    #[tokio::test]
    async fn grab_page_media_fetches_and_extracts() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let page = html(
            r#"<video src="/v/clip.mp4"></video><a href="https://cdn.example.com/doc.pdf">pdf</a>"#,
        );
        let body = page.clone();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buffer = [0_u8; 4096];
                let _ = stream.read(&mut buffer);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        let list = grab_page_media(&format!("http://127.0.0.1:{}/page.html", address.port()))
            .await
            .expect("grab must succeed");
        assert_eq!(list.items.len(), 2);
        assert_eq!(list.items[0].url, format!("http://127.0.0.1:{}/v/clip.mp4", address.port()));
        assert_eq!(list.items[1].url, "https://cdn.example.com/doc.pdf");
        assert!(!list.truncated);
    }

    #[test]
    fn ignores_src_inside_script_style_and_comments() {
        let list = extract_page_media(
            &html(
                r#"<script>var u = 'src="https://example.com/phantom.mp4"';</script>
                <style>.x { background: url("href='https://example.com/ghost.mp4'"); }</style>
                <!-- <a href="https://example.com/hidden.mp4">hidden</a> -->
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_inside_another_attributes_quoted_value() {
        // M-19: a `src=` string inside another attribute's quoted
        // value is not a real attribute — the audit's example. The
        // real link in the same document is still extracted.
        let list = extract_page_media(
            &html(
                r#"<div data-x="src=https://example.com/a.mp4"></div>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_inside_another_attributes_unquoted_value() {
        // Same shape, unquoted: the whole `src=...` is the value of
        // `data-x`, not an attribute of its own.
        let list = extract_page_media(
            &html(
                r#"<div data-x=src=https://example.com/a.mp4></div>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_and_href_in_bare_body_text() {
        // M-19: `src=`/`href=` in bare text is not an attribute.
        let list = extract_page_media(
            &html(
                r#"the clip is at src=https://example.com/phantom.mp4 and
                the doc at href=https://example.com/ghost.mp4
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_and_href_inside_textarea_and_title() {
        // M-19: `<textarea>` and `<title>` hold raw text, not markup,
        // so markup-looking text inside them is not a real attribute.
        let list = extract_page_media(
            &html(
                r#"<textarea><a href="https://example.com/t.mp4">x</a> src="https://example.com/t2.mp4"</textarea>
                <title>href="https://example.com/title.mp4"</title>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_and_href_inside_xmp() {
        // M-19 follow-up: `<xmp>` holds raw text like `<textarea>`
        // and `<title>`, so markup-looking text inside it is not a
        // real attribute.
        let list = extract_page_media(
            &html(
                r#"<xmp><a href="https://example.com/x.mp4">x</a> src="https://example.com/x2.mp4"</xmp>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn extract_page_links_ignores_href_in_text_and_attribute_values() {
        // The same M-19 shapes must not yield crawl links either.
        let links = extract_page_links(
            &html(
                r#"see href=https://example.com/ghost.html for details
                <div data-x="href=https://example.com/phantom.html"></div>
                <a href="/real.html">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(links, ["https://example.com/real.html"]);
    }

    #[test]
    fn ignores_src_inside_quoted_value_with_space_before_it() {
        // M-19 audit FAIL: with a space inside the quoted value
        // before the inner `src=`, the value skip used to stop at
        // that space and re-enter mid-value, yielding a phantom
        // entry for the inner URL. The real link must still be
        // extracted.
        let list = extract_page_media(
            &html(
                r#"<div title="see src=https://example.com/phantom.mp4 here"></div>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_inside_single_quoted_value_with_space_before_it() {
        // Same shape with single quotes.
        let list = extract_page_media(
            &html(
                r#"<div title='see src=https://example.com/phantom.mp4 here'></div>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_inside_data_x_value_with_space_before_it() {
        // Same shape on a `data-x` attribute.
        let list = extract_page_media(
            &html(
                r#"<div data-x="a src=https://example.com/p.mp4"></div>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn ignores_src_inside_quoted_value_with_gt_before_it() {
        // A `>` inside the quoted value must not end the value skip
        // either: the inner `src=` after it is not an attribute.
        let list = extract_page_media(
            &html(
                r#"<div title="a > b src=https://example.com/phantom.mp4"></div>
                <a href="https://example.com/real.mp4">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, "https://example.com/real.mp4");
    }

    #[test]
    fn extract_page_links_ignores_href_inside_quoted_value_with_space_before_it() {
        // The same M-19 shape must not yield a crawl link either.
        let links = extract_page_links(
            &html(
                r#"<div title="see href=https://example.com/phantom.html here"></div>
                <a href="/real.html">real</a>"#,
            ),
            "https://example.com/",
        );
        assert_eq!(links, ["https://example.com/real.html"]);
    }

    // --- Site crawl (B-4) -------------------------------------------------

    /// Multi-page fixture server: serves `routes` (path -> body) on
    /// loopback and logs every requested path, so a test can prove
    /// which pages the crawl actually fetched. Shuts down on drop.
    struct FixtureServer {
        port: u16,
        requests: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl FixtureServer {
        fn start(routes: std::collections::HashMap<String, String>) -> FixtureServer {
            Self::start_with_redirects(routes, std::collections::HashMap::new())
        }

        /// As `start`, plus `redirects` (path -> target URL): a request
        /// for a redirect path answers 302 to the target, so a test can
        /// prove what a crawl does with a link that lands elsewhere.
        fn start_with_redirects(
            routes: std::collections::HashMap<String, String>,
            redirects: std::collections::HashMap<String, String>,
        ) -> FixtureServer {
            use std::io::{Read, Write};
            use std::net::TcpListener;
            use std::sync::{
                atomic::{AtomicBool, Ordering},
                Arc, Mutex,
            };
            use std::thread;
            use std::time::Duration;
            let routes = Arc::new(routes);
            let redirects = Arc::new(redirects);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let port = listener.local_addr().unwrap().port();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let shutdown = Arc::new(AtomicBool::new(false));
            let thread_routes = routes.clone();
            let thread_redirects = redirects.clone();
            let thread_requests = requests.clone();
            let thread_shutdown = shutdown.clone();
            let handle = thread::spawn(move || {
                while !thread_shutdown.load(Ordering::Relaxed) {
                    let (mut stream, _) = match listener.accept() {
                        Ok(connection) => {
                            let _ = connection.0.set_nonblocking(false);
                            connection
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(3));
                            continue;
                        }
                        Err(_) => break,
                    };
                    let mut request = Vec::new();
                    let mut buffer = [0_u8; 1024];
                    loop {
                        match stream.read(&mut buffer) {
                            Ok(0) | Err(_) => break,
                            Ok(count) => {
                                request.extend_from_slice(&buffer[..count]);
                                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                                    break;
                                }
                            }
                        }
                    }
                    let request = String::from_utf8_lossy(&request).into_owned();
                    let path = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/")
                        .split(['?', '#'])
                        .next()
                        .unwrap_or("/")
                        .to_string();
                    thread_requests.lock().unwrap().push(path.clone());
                    if let Some(target) = thread_redirects.get(&path) {
                        let response = format!(
                            "HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        let _ = stream.write_all(response.as_bytes());
                        continue;
                    }
                    let (status, body) = match thread_routes.get(&path) {
                        Some(body) => ("200 OK", body.clone()),
                        None => ("404 Not Found", String::new()),
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes());
                }
            });
            FixtureServer {
                port,
                requests,
                shutdown,
                handle: Some(handle),
            }
        }

        fn url(&self, path: &str) -> String {
            format!("http://127.0.0.1:{}{path}", self.port)
        }

        fn requested(&self, path: &str) -> usize {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|requested| requested.as_str() == path)
                .count()
        }
    }

    impl Drop for FixtureServer {
        fn drop(&mut self) {
            self.shutdown
                .store(true, std::sync::atomic::Ordering::Relaxed);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn crawl_fixture_routes() -> std::collections::HashMap<String, String> {
        let mut routes = std::collections::HashMap::new();
        routes.insert(
            "/index.html".to_string(),
            html(
                r#"<a href="/p2.html">two</a><a href="/p2.html">two again</a><a href="/p2.html#frag">two anchor</a><video src="/a.mp4"></video>"#,
            ),
        );
        routes.insert(
            "/p2.html".to_string(),
            html(
                r#"<a href="/index.html">back</a><a href="/p3.html">three</a><audio src="/b.mp3"></audio>"#,
            ),
        );
        routes.insert(
            "/p3.html".to_string(),
            html(r#"<video src="/c.mp4"></video>"#),
        );
        routes
    }

    fn crawl_options(max_pages: usize, max_depth: usize, max_items: usize) -> CrawlOptions {
        CrawlOptions {
            max_pages,
            max_depth,
            max_items,
            same_origin: true,
            exclude_patterns: Vec::new(),
            extensions: None,
        }
    }

    #[tokio::test]
    async fn crawl_follows_links_across_pages_and_dedups_revisits() {
        let server = FixtureServer::start(crawl_fixture_routes());
        let list = crawl_site_media(&server.url("/index.html"), crawl_options(10, 5, 100))
            .await
            .expect("crawl must succeed");
        let urls: Vec<&str> = list.items.iter().map(|item| item.url.as_str()).collect();
        assert_eq!(
            urls,
            [
                server.url("/a.mp4"),
                server.url("/b.mp3"),
                server.url("/c.mp4"),
            ]
        );
        assert_eq!(list.pages_visited, 3);
        assert!(!list.truncated);
        // The circle (index -> p2 -> index) and the triple link to p2
        // each fetched their page exactly once.
        assert_eq!(server.requested("/index.html"), 1);
        assert_eq!(server.requested("/p2.html"), 1);
        assert_eq!(server.requested("/p3.html"), 1);
    }

    #[tokio::test]
    async fn crawl_respects_max_pages() {
        let server = FixtureServer::start(crawl_fixture_routes());
        let list = crawl_site_media(&server.url("/index.html"), crawl_options(2, 5, 100))
            .await
            .expect("crawl must succeed");
        assert_eq!(list.pages_visited, 2);
        assert_eq!(list.items.len(), 2);
        assert!(list.truncated, "p3 was still queued when the page cap hit");
        assert_eq!(server.requested("/p3.html"), 0);
    }

    #[tokio::test]
    async fn crawl_respects_max_items() {
        let server = FixtureServer::start(crawl_fixture_routes());
        let list = crawl_site_media(&server.url("/index.html"), crawl_options(10, 5, 2))
            .await
            .expect("crawl must succeed");
        assert_eq!(list.items.len(), 2);
        assert!(list.truncated);
    }

    #[tokio::test]
    async fn crawl_reports_truncated_when_item_cap_leaves_a_queued_page_unvisited() {
        // Start links P2 and P3 and holds no media; P2 fills a
        // max_items=1 budget and links nowhere. P3 is still queued
        // when the budget fills, so the crawl must say so even though
        // P2 itself links onward to nothing.
        let mut routes = std::collections::HashMap::new();
        routes.insert(
            "/index.html".to_string(),
            html(r#"<a href="/p2.html">two</a><a href="/p3.html">three</a>"#),
        );
        routes.insert(
            "/p2.html".to_string(),
            html(r#"<video src="/a.mp4"></video>"#),
        );
        routes.insert(
            "/p3.html".to_string(),
            html(r#"<video src="/b.mp4"></video>"#),
        );
        let server = FixtureServer::start(routes);
        let list = crawl_site_media(&server.url("/index.html"), crawl_options(10, 5, 1))
            .await
            .expect("crawl must succeed");
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, server.url("/a.mp4"));
        assert_eq!(list.pages_visited, 2);
        assert!(
            list.truncated,
            "P3 was queued but never visited once the item budget filled"
        );
        assert_eq!(server.requested("/p3.html"), 0);
    }

    #[tokio::test]
    async fn crawl_does_not_follow_off_origin_links() {
        let mut other_routes = std::collections::HashMap::new();
        other_routes.insert(
            "/other.html".to_string(),
            html(r#"<video src="/evil.mp4"></video>"#),
        );
        let other = FixtureServer::start(other_routes);
        let mut routes = std::collections::HashMap::new();
        routes.insert(
            "/index.html".to_string(),
            format!(
                "<html><body><a href=\"{}\">elsewhere</a><video src=\"/a.mp4\"></video></body></html>",
                other.url("/other.html")
            ),
        );
        let server = FixtureServer::start(routes);
        let list = crawl_site_media(&server.url("/index.html"), crawl_options(10, 5, 100))
            .await
            .expect("crawl must succeed");
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, server.url("/a.mp4"));
        assert_eq!(list.pages_visited, 1);
        assert_eq!(
            other.requested("/other.html"),
            0,
            "off-origin page must never be fetched"
        );
    }

    #[tokio::test]
    async fn crawl_does_not_harvest_a_same_origin_link_that_redirects_off_site() {
        // Other origin: a second local server on another port.
        let mut other_routes = std::collections::HashMap::new();
        other_routes.insert(
            "/other.html".to_string(),
            html(r#"<video src="/evil.mp4"></video>"#),
        );
        let other = FixtureServer::start(other_routes);
        // Start site: the index links to /hop.html, which 302s to the
        // other server. The client follows the redirect, but the crawl
        // must harvest nothing from where it lands.
        let mut routes = std::collections::HashMap::new();
        routes.insert(
            "/index.html".to_string(),
            html(r#"<a href="/hop.html">hop</a><video src="/a.mp4"></video>"#),
        );
        let mut redirects = std::collections::HashMap::new();
        redirects.insert("/hop.html".to_string(), other.url("/other.html"));
        let server = FixtureServer::start_with_redirects(routes, redirects);
        let list = crawl_site_media(&server.url("/index.html"), crawl_options(10, 5, 100))
            .await
            .expect("crawl must succeed");
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, server.url("/a.mp4"));
        // The hop itself was fetched, but its landing page is another
        // origin, so nothing from there was harvested.
        assert_eq!(list.pages_visited, 2);
        assert_eq!(
            other.requested("/other.html"),
            1,
            "the redirect was followed by the client; the crawl must still harvest nothing from it"
        );
        assert!(!list.truncated);
    }

    #[tokio::test]
    async fn crawl_depth_zero_is_the_start_page_only() {
        let server = FixtureServer::start(crawl_fixture_routes());
        let crawled = crawl_site_media(&server.url("/index.html"), crawl_options(10, 0, 100))
            .await
            .expect("crawl must succeed");
        assert_eq!(crawled.pages_visited, 1);
        assert_eq!(crawled.items.len(), 1);
        assert_eq!(crawled.items[0].url, server.url("/a.mp4"));
        assert!(!crawled.truncated);
        let single = grab_page_media(&server.url("/index.html"))
            .await
            .expect("single grab must succeed");
        assert_eq!(crawled.items, single.items);
        assert_eq!(crawled.truncated, single.truncated);
    }

    #[tokio::test]
    async fn crawl_honours_exclude_patterns_and_extension_allow_list() {
        let mut routes = std::collections::HashMap::new();
        routes.insert(
            "/index.html".to_string(),
            html(
                r#"<a href="/skip.html">skip me</a><a href="/p2.html">two</a><video src="/a.mp4"></video><audio src="/a.mp3"></audio>"#,
            ),
        );
        routes.insert(
            "/skip.html".to_string(),
            html(r#"<video src="/skipped.mp4"></video>"#),
        );
        routes.insert(
            "/p2.html".to_string(),
            html(r#"<video src="/c.mp4"></video><audio src="/b.mp3"></audio>"#),
        );
        let server = FixtureServer::start(routes);
        let options = CrawlOptions {
            max_pages: 10,
            max_depth: 5,
            max_items: 100,
            same_origin: true,
            exclude_patterns: vec!["skip".to_string()],
            extensions: Some(vec!["MP4".to_string()]),
        };
        let list = crawl_site_media(&server.url("/index.html"), options)
            .await
            .expect("crawl must succeed");
        let urls: Vec<&str> = list.items.iter().map(|item| item.url.as_str()).collect();
        assert_eq!(urls, [server.url("/a.mp4"), server.url("/c.mp4")]);
        assert_eq!(
            server.requested("/skip.html"),
            0,
            "excluded page must never be fetched"
        );
        assert_eq!(list.pages_visited, 2);
    }

    #[tokio::test]
    async fn crawl_skips_a_dead_linked_page_and_continues() {
        let mut routes = std::collections::HashMap::new();
        routes.insert(
            "/index.html".to_string(),
            html(
                r#"<a href="/gone.html">dead</a><a href="/p2.html">two</a><video src="/a.mp4"></video>"#,
            ),
        );
        routes.insert(
            "/p2.html".to_string(),
            html(r#"<video src="/b.mp4"></video>"#),
        );
        let server = FixtureServer::start(routes);
        let list = crawl_site_media(&server.url("/index.html"), crawl_options(10, 5, 100))
            .await
            .expect("crawl must succeed despite the dead link");
        assert_eq!(list.items.len(), 2);
        // The dead page was attempted but never fetched, so it does not
        // count toward pages visited.
        assert_eq!(list.pages_visited, 2);
        assert!(!list.truncated);
    }

    #[tokio::test]
    async fn crawl_start_page_failure_fails_like_a_single_grab() {
        let result =
            crawl_site_media("http://127.0.0.1:1/index.html", CrawlOptions::default()).await;
        assert!(result.is_err(), "dead start page must fail, got {result:?}");
    }

    #[test]
    fn extract_page_links_returns_hrefs_without_fragments() {
        let links = extract_page_links(
            &html(
                r#"<a href="/p2.html">two</a><a href="/p2.html#frag">anchor</a><a href="https://other.example.com/x.html">off</a><a href="javascript:void(0)">js</a><a href="mailto:a@example.com">mail</a><img src="/pic.mp4"><a href="/p2.html">again</a>"#,
            ),
            "https://example.com/index.html",
        );
        assert_eq!(
            links,
            [
                "https://example.com/p2.html",
                "https://other.example.com/x.html",
            ]
        );
    }

    #[test]
    fn classifies_percent_encoded_dot() {
        let list = extract_page_media(
            &html(r#"<a href="/file%2Emp4">encoded</a><a href="/clip%2Em3u8">list</a>"#),
            "https://example.com/",
        );
        assert_eq!(list.items.len(), 2);
        assert_eq!(list.items[0].kind, GrabKind::Direct);
        assert_eq!(list.items[1].kind, GrabKind::Hls);
    }

    /// A server that accepts but never answers must fail within the
    /// 30 s total timeout instead of hanging the Tauri command (F4).
    /// Ignored in the normal suite: it deliberately waits out the
    /// timeout. Run with `cargo test -p thunderload-engine -- --ignored`.
    #[tokio::test]
    #[ignore]
    async fn grab_page_media_times_out_on_silent_server() {
        use std::net::TcpListener;
        use std::thread;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            // Accept one connection and then never answer it.
            if let Ok((stream, _)) = listener.accept() {
                thread::sleep(std::time::Duration::from_secs(35));
                drop(stream);
            }
        });
        let started = std::time::Instant::now();
        let result = grab_page_media(&format!("http://127.0.0.1:{port}/page.html")).await;
        assert!(result.is_err(), "silent server should fail, got {result:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(35),
            "fetch took {:?}, expected the 30 s timeout to fire first",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn grab_page_media_rejects_oversized_page() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buffer = [0_u8; 4096];
                let _ = stream.read(&mut buffer);
                // One byte over the cap: the fetch must fail fast
                // instead of reading the whole body.
                let oversized = "a".repeat(MAX_PAGE_BYTES + 1);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    oversized.len(),
                    oversized
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        let result =
            grab_page_media(&format!("http://127.0.0.1:{}/page.html", address.port())).await;
        assert!(result.is_err(), "oversized page should fail, got {result:?}");
        assert!(result.unwrap_err().to_string().contains("larger than"));
    }

    #[tokio::test]
    async fn grab_page_media_rejects_non_http_and_failed_pages() {
        assert!(grab_page_media("ftp://example.com/page.html").await.is_err());
        assert!(grab_page_media("not a url").await.is_err());
    }

    /// Slice 5: the grabber with a session can fetch a login-walled
    /// page (cookies + Referer + UA on the page fetch); without one
    /// the 403 carries the login label instead of a bare status.
    #[tokio::test]
    async fn grab_page_media_with_session_passes_a_cookie_gated_page() {
        use std::{
            io::{Read, Write},
            net::TcpListener,
            sync::{
                atomic::{AtomicBool, Ordering},
                Arc,
            },
            thread,
            time::Duration,
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = shutdown.clone();
        let handle = thread::spawn(move || {
            while !thread_shutdown.load(Ordering::Relaxed) {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => {
                        let _ = connection.0.set_nonblocking(false);
                        connection
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(3));
                        continue;
                    }
                    Err(_) => break,
                };
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                loop {
                    match stream.read(&mut buffer) {
                        Ok(0) | Err(_) => break,
                        Ok(count) => {
                            request.extend_from_slice(&buffer[..count]);
                            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                let request = String::from_utf8_lossy(&request);
                let cookie = request
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("cookie")
                            .then(|| value.trim().to_string())
                    })
                    .unwrap_or_default();
                if cookie != "sessionid=abc123" {
                    let _ = stream.write_all(
                        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    continue;
                }
                let body = "<html><head><title>t</title></head><body><video src=\"/v/clip.mp4\" controls></video></body></html>";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        let page_url = format!("http://{address}/page.html");
        let session = SessionHeaders {
            cookies: Some("sessionid=abc123".to_string()),
            referer: Some(page_url.clone()),
            user_agent: Some("ThunderLoad-Test/1.0".to_string()),
            origin: SessionHeaders::origin_of(&page_url),
        };
        assert!(session.validate(&page_url).is_ok(), "test session must validate");
        // Without the session the page 403s — and the error is the label.
        let error = grab_page_media(&page_url).await.unwrap_err();
        assert_eq!(error.to_string(), crate::session::AUTH_REQUIRED_MESSAGE);
        // With the session the page answers and the media link is found.
        let list = grab_page_media_with_session(&page_url, Some(&session)).await.unwrap();
        assert_eq!(list.items.len(), 1);
        assert_eq!(list.items[0].url, format!("http://{address}/v/clip.mp4"));
        shutdown.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }
}
