param(
  [string]$ChromeExtensionId,
  [string]$EdgeExtensionId,
  [string]$BraveExtensionId,
  [string]$OperaExtensionId,
  [string]$VivaldiExtensionId,
  # No default: Firefox is registered ONLY when an ID is passed in.
  # The old default ("thunderload@example.com") registered Firefox on
  # every run even when the user only asked for a Chromium browser.
  # The desktop app fills in thunderload@example.com itself when the
  # user picks Firefox there, so nothing is lost by requiring it here.
  [string]$FirefoxExtensionId = ""
)
$ErrorActionPreference = "Stop"
$InstallDir = Join-Path $env:LOCALAPPDATA "ThunderLoad\native-host"
$HostSource = Join-Path $PSScriptRoot "thunderload-host.exe"
if (!(Test-Path -LiteralPath $HostSource)) { throw "thunderload-host.exe was not found beside this script. Use the native-host setup package." }
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
# Content-addressed install (same reason as the desktop app): Windows locks
# a running executable's file, so copying over a fixed thunderload-host.exe
# fails with a sharing violation while Chrome has the host running. The
# installed copy is named after its content hash; identical bytes already
# installed are never rewritten, and a new binary never overwrites the file
# a running host executes from. The manifests written by THIS run point at
# $HostExe, so they follow the versioned file automatically. Stale installs
# are pruned at the end of this script (see below) — but only binaries no
# manifest still points at: a manifest written by an earlier run, for a
# browser not re-registered this run, may still point at the older file.
# A host process still executing from a pruned file holds a Windows file
# lock; locked files are left alone and pruned on a later run once the
# browser has closed.
# FNV-1a, 64-bit — the SAME hash the desktop app uses to name the
# installed host copy (`native_host_content_hash` in the desktop
# crate). The two must agree: the desktop's update gate checks the
# manifest against the FNV-1a-named file, so a script that installed
# under a different hash (SHA-256 before this change) left a manifest
# the gate would reject. FNV-1a is only a filename discriminator here;
# the byte-for-byte comparison below is the real identity check, the
# same as the desktop's install.
function Get-Fnv1aHash([byte[]]$Bytes) {
  $Hash = [uint64]::Parse("cbf29ce484222325", [System.Globalization.NumberStyles]::HexNumber)
  $Prime = [uint64]1099511628211
  foreach ($Byte in $Bytes) {
    $Hash = [uint64](([uint64]$Hash -bxor [uint64]$Byte) * $Prime)
  }
  return $Hash.ToString("x16")
}
$SourceBytes = [System.IO.File]::ReadAllBytes($HostSource)
$SourceHash = Get-Fnv1aHash $SourceBytes
$HostExe = Join-Path $InstallDir ("thunderload-host-" + $SourceHash + ".exe")
$AlreadyInstalled = $false
if (Test-Path -LiteralPath $HostExe) {
  $InstalledBytes = [System.IO.File]::ReadAllBytes($HostExe)
  $AlreadyInstalled = [System.Convert]::ToBase64String($InstalledBytes) -eq [System.Convert]::ToBase64String($SourceBytes)
}
if (-not $AlreadyInstalled) {
  Copy-Item -LiteralPath $HostSource -Destination $HostExe -Force
}
function Write-Manifest($Manifest, [string]$Path) {
  $Json = $Manifest | ConvertTo-Json -Depth 5
  [System.IO.File]::WriteAllText($Path, $Json, [System.Text.UTF8Encoding]::new($false))
}
function Register-ChromiumHost([string]$Browser, [string]$ExtensionId, [string]$RegistryPath) {
  if ([string]::IsNullOrWhiteSpace($ExtensionId)) { return }
  $ExtensionId = $ExtensionId.Trim().ToLowerInvariant()
  if ($ExtensionId -cnotmatch '^[a-p]{32}$') { throw "$Browser ID must be the exact 32-character store/unpacked extension ID." }
  $ManifestPath = Join-Path $InstallDir "$Browser-native-host.json"
  Write-Manifest @{ name="com.thunderload.host"; description="ThunderLoad local download engine"; path=$HostExe; type="stdio"; allowed_origins=@("chrome-extension://$ExtensionId/") } $ManifestPath
  New-Item -Path $RegistryPath -Force | Out-Null
  Set-Item -Path $RegistryPath -Value $ManifestPath
  Write-Host "$Browser native host registered."
}
function Register-FirefoxHost([string]$ExtensionId) {
  if ([string]::IsNullOrWhiteSpace($ExtensionId)) { return }
  # Same rule as the desktop's Firefox validation: an add-on ID is an
  # email-like ID of at most 128 characters (letters, digits and
  # @ . _ + -; the fixed ThunderLoad ID is thunderload@example.com)
  # or a braced GUID {xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx}. A
  # Chromium-style 32-character a-p ID pasted here must fail loudly,
  # not register a manifest Firefox will never match. -cmatch (not
  # -match) keeps the rejection case-sensitive, exactly like the
  # desktop's lowercase a-p check.
  if ($ExtensionId -cmatch '^[a-p]{32}$') { throw "Firefox ID must be a valid add-on ID (for example thunderload@example.com). A 32-character a-p ID is a Chromium extension ID, not a Firefox add-on ID." }
  if ($ExtensionId.Length -gt 128 -or ($ExtensionId -notmatch '^[A-Za-z0-9@._+-]+$' -and $ExtensionId -notmatch '^\{[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}\}$')) { throw "Firefox ID must be a valid add-on ID (for example thunderload@example.com)." }
  $ManifestPath = Join-Path $InstallDir "firefox-native-host.json"
  Write-Manifest @{ name="com.thunderload.host"; description="ThunderLoad local download engine"; path=$HostExe; type="stdio"; allowed_extensions=@($ExtensionId) } $ManifestPath
  $RegistryPath = "HKCU:\Software\Mozilla\NativeMessagingHosts\com.thunderload.host"
  New-Item -Path $RegistryPath -Force | Out-Null
  Set-Item -Path $RegistryPath -Value $ManifestPath
  Write-Host "Firefox native host registered."
}
# Chrome and Opera share ONE Windows registry key — Opera is
# Chromium-based and reads Chrome's native-messaging key; there is no
# working "Opera Software" key, so registering Opera under its own key
# wrote a value no Opera build ever reads. Sharing the key means
# sharing the one manifest behind it: before this fix Chrome and Opera
# each wrote their own single-origin manifest and pointed the same key
# at it in turn, so whichever registered last won and the desktop app's
# startup re-register flipped the key on every launch. The shared
# manifest below allowlists BOTH extension IDs (plus any origins a
# previous run already recorded, so a run passed only one ID never
# drops the other browser), and re-registering the same IDs writes
# byte-identical content — the startup re-register is a no-op in effect.
function Register-ChromeKeyHost([string]$ChromeId, [string]$OperaId) {
  $Origins = @()
  foreach ($Id in @($ChromeId, $OperaId)) {
    if ([string]::IsNullOrWhiteSpace($Id)) { continue }
    $Id = $Id.Trim().ToLowerInvariant()
    if ($Id -cnotmatch '^[a-p]{32}$') { throw "Chrome/Opera ID must be the exact 32-character store/unpacked extension ID." }
    $Origins += "chrome-extension://$Id/"
  }
  if ($Origins.Count -eq 0) { return }
  $ManifestPath = Join-Path $InstallDir "chrome-native-host.json"
  # Keep origins a previous run recorded: the script may be run for one
  # browser only, and that must not unregister the other. A missing or
  # unparsable file simply contributes nothing.
  foreach ($ExistingPath in @($ManifestPath, (Join-Path $InstallDir "opera-native-host.json"))) {
    if (Test-Path -LiteralPath $ExistingPath) {
      try {
        $Existing = Get-Content -LiteralPath $ExistingPath -Raw | ConvertFrom-Json
        foreach ($Origin in @($Existing.allowed_origins)) { if ($Origin) { $Origins += $Origin } }
      } catch { }
    }
  }
  $Origins = @($Origins | Sort-Object -Unique)
  Write-Manifest @{ name="com.thunderload.host"; description="ThunderLoad local download engine"; path=$HostExe; type="stdio"; allowed_origins=$Origins } $ManifestPath
  $RegistryPath = "HKCU:\Software\Google\Chrome\NativeMessagingHosts\com.thunderload.host"
  New-Item -Path $RegistryPath -Force | Out-Null
  Set-Item -Path $RegistryPath -Value $ManifestPath
  Write-Host "Chrome/Opera native host registered."
  # The pre-fix per-browser Opera manifest is merged into the shared
  # file above and nothing points at it any more; remove it so it
  # cannot be mistaken for a live registration.
  $LegacyOperaManifest = Join-Path $InstallDir "opera-native-host.json"
  if (Test-Path -LiteralPath $LegacyOperaManifest) { Remove-Item -LiteralPath $LegacyOperaManifest -Force }
}
Register-ChromeKeyHost $ChromeExtensionId $OperaExtensionId
Register-ChromiumHost "edge" $EdgeExtensionId "HKCU:\Software\Microsoft\Edge\NativeMessagingHosts\com.thunderload.host"
Register-ChromiumHost "brave" $BraveExtensionId "HKCU:\Software\BraveSoftware\Brave-Browser\NativeMessagingHosts\com.thunderload.host"
Register-ChromiumHost "vivaldi" $VivaldiExtensionId "HKCU:\Software\Vivaldi\NativeMessagingHosts\com.thunderload.host"
if (-not [string]::IsNullOrWhiteSpace($FirefoxExtensionId)) { Register-FirefoxHost $FirefoxExtensionId }
# Clean up a stale registration an older installer may have written
# under the dead Opera key (see above): it points at an old manifest
# no Opera build reads.
$LegacyOperaKey = "HKCU:\Software\Opera Software\NativeMessagingHosts\com.thunderload.host"
if (Test-Path $LegacyOperaKey) { Remove-Item -LiteralPath $LegacyOperaKey -Recurse -Force }
# Prune versioned host binaries older than the one just installed — but
# ONLY ones no manifest still points at. Each browser registers on its
# own schedule, so a Chrome-only run after an upgrade must not delete
# the older binary Firefox's manifest still references (that broke
# Firefox native messaging until Firefox was re-registered). Every
# *-native-host.json in the install dir is read first — including ones
# this run did not rewrite — and a binary referenced by any of them is
# kept. Fail safe: a manifest that cannot be read or parsed might
# reference any binary, so pruning is skipped entirely for this run
# rather than risk deleting a file a browser still needs.
# A file a running host executes from is locked and cannot be deleted;
# that failure is expected and ignored — the file is pruned on a later
# run once the browser has closed and released it.
$ReferencedHosts = [System.Collections.Generic.HashSet[string]]::new([System.StringComparer]::OrdinalIgnoreCase)
$PruneBlocked = $false
Get-ChildItem -LiteralPath $InstallDir -Filter "*-native-host.json" -File -ErrorAction SilentlyContinue | ForEach-Object {
  $ManifestPath = $_.FullName
  try {
    $Manifest = Get-Content -LiteralPath $ManifestPath -Raw -Encoding UTF8 -ErrorAction Stop | ConvertFrom-Json -ErrorAction Stop
    if ($Manifest.path) { [void]$ReferencedHosts.Add($Manifest.path) }
  } catch {
    Write-Warning "Could not read $ManifestPath; skipping binary pruning this run so no in-use host is deleted."
    $PruneBlocked = $true
  }
}
if (-not $PruneBlocked) {
  Get-ChildItem -LiteralPath $InstallDir -Filter "thunderload-host-*.exe" -File -ErrorAction SilentlyContinue | Where-Object { $_.FullName -ne $HostExe -and -not $ReferencedHosts.Contains($_.FullName) } | ForEach-Object {
    try { Remove-Item -LiteralPath $_.FullName -Force -ErrorAction Stop } catch { }
  }
}
Write-Host "Done. Restart the selected browsers."
