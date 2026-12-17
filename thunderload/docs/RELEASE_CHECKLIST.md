# Production release checklist

Do not label a build production-ready until every applicable item is complete.

## Windows desktop
- [ ] Windows x64 release workflow passes.
- [ ] NSIS installer installs, launches, upgrades and uninstalls on clean Windows 10/11 VMs.
- [ ] Browser pairing tested in Chrome, Edge, Brave, Opera, Vivaldi and Firefox (Connect in the extension, Allow in the app, download, revoke).
- [ ] Installer is signed with a trusted code-signing certificate.
- [ ] WebView2 bootstrapper tested online/offline.
- [ ] Uninstaller safely removes registry entries and local host files.
- [x] Desktop direct-HTTP queue history persists locally.
- [x] Direct-HTTP checkpoint pause/resume, cancel and startup recovery are implemented; automated tests and Windows CI must pass for each release.
- [x] Multi-connection resume and HLS pause/resume/cancel implemented and tested.
- [x] Windows one-time Task Scheduler wake task registration/cancellation is implemented with WakeToRun and StartWhenAvailable settings.
- [ ] Validate scheduled wake, missed triggers, logged-out behavior, cancellation and duplicate-launch handling on clean Windows 10/11 VMs; wake still depends on Windows power settings.
- [x] Browser-started jobs controllable (pause/resume/cancel) from the desktop queue, not only tracked.
- [ ] Test checkpoint recovery across server range support changes, ETag changes, disk-full and force-kill scenarios.
- [ ] Verify aggregate speed cap across concurrent direct, HLS and DASH segment downloads for desktop-started and browser-started downloads.
- [ ] Update channel, rollback, checksums and release provenance documented.

## Browser extension
- [ ] Chrome Web Store package validated and reviewed.
- [ ] Edge Add-ons listing and package reviewed.
- [ ] Brave/Opera/Vivaldi current stable builds tested.
- [ ] Firefox passes AMO validation, signing and review.
- [ ] Safari wrapper built and signed on macOS if advertised.
- [ ] Permissions and store privacy disclosures match the implementation.
- [ ] Store builds pair and download with no extension ID entered anywhere.
- [ ] Popup, context menu, downloads, scanner, no-overlay behavior and shortcut tested.
- [ ] Permission denial and no-desktop-app paths tested.

## Download engine
- [ ] Range requests validated against test servers and malformed Content-Range rejected.
- [ ] Retry, timeout, cancel, partial cleanup and disk-full behavior tested.
- [ ] HLS byte ranges, discontinuities, live playlists, fMP4, AES-128 decryption / non-AES-128 rejection and quality selection tested.
- [ ] Verify configured FFmpeg path is used for desktop-started and browser-started DASH downloads; test missing/invalid binary and mux failures.
- [x] Static DASH SegmentTemplate/SegmentTimeline, inherited templates, BaseURL resolution, audio/video representation selection and FFmpeg stream-copy mux code implemented; Windows CI fixtures must remain green.
- [ ] End-to-end DASH download fixtures against real MPD providers, including unusual timescales, negative repeats, signed BaseURLs, and audio/video codec combinations.
- [x] DASH SegmentList/SegmentBase and multi-period support; DRM/ContentProtection intentionally remains unsupported.
- [x] Cookie/custom-header handoff is explicit and local.
- [ ] No DRM decryption, paywall bypass or unauthorized access.

## Store submission
- [ ] Genuine screenshots, icons, description, support contact, public privacy URL and reviewer notes ready.
- [ ] Chrome Web Store and AMO submissions approved.
- [ ] Store URLs and support process published.
