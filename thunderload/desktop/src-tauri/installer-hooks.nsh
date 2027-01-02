; ThunderLoad NSIS installer hooks (Tauri `bundle.windows.nsis.installerHooks`).
;
; Three jobs live here:
;
; 1. The uninstall choice page. When ThunderLoad is uninstalled from
;    Windows, the uninstaller asks what to remove: just the app, or the
;    app with all its components. The page is declared in this file (the
;    hooks file is included before the template's own pages, so this page
;    shows first in the uninstaller, ahead of the confirm page). The safe
;    option - just the app - is pre-selected, and silent, passive and
;    update uninstalls never show the page at all, so an upgrade or a
;    scripted uninstall can never wipe the components by accident.
;
; 2. The thunderload:// protocol registration, so the
;    browser extension can open the closed app with one click.
;    NSIS_HOOK_POSTINSTALL writes the per-user HKCU classes key
;    pointing at the installed exe; no admin rights are involved,
;    matching the currentUser install mode. The deep-link
;    config in tauri.conf.json also makes the bundler template
;    register the protocol on Windows; POSTINSTALL runs after
;    the template's own registry writes, so the values below
;    are the ones that stand, and they must name the real
;    installed exe. NSIS_HOOK_POSTUNINSTALL removes the key
;    on a real uninstall (both options, silent included) but
;    not on an update, where the new installer is about to
;    rewrite it. Post, not pre: an uninstall that aborts
;    before the files go must leave the registration in place
;    with the app it points at.
;
; 3. Carrying out the choice is split across the uninstall hooks.
;    NSIS_HOOK_PREUNINSTALL only forces the template's "Delete app
;    data" checkbox state on for option 2: the template reads that
;    state inside Section Uninstall, after the confirm page, so the
;    flag has to be set before the template's app-data deletion
;    runs, and setting it removes nothing by itself. Everything
;    destructive (tools, wake tasks) waits for
;    NSIS_HOOK_POSTUNINSTALL, after the template has checked for a
;    running app and removed the files: an uninstall that aborts
;    or is killed before that point leaves the installed app with
;    its tools, jobs and pairings intact. Neither hook aborts the
;    uninstall: a failing component removal still lets the
;    uninstall finish - a leftover file is harmless, a blocked
;    uninstall is not.
;
; What lives where (Windows, per-user install, $INSTDIR is
; %LOCALAPPDATA%\ThunderLoad):
;   - App files, shortcuts, Add/Remove Programs entry: removed by the
;     template's Section Uninstall for BOTH options.
;   - Tools (%LOCALAPPDATA%\ThunderLoad\tools: yt-dlp.exe, deno.exe, hash
;     sidecars, temp and checkpoint files): the template never touches
;     this folder, so a stock uninstall orphans it. Option 2 removes it.
;   - App data (%APPDATA%\com.thunderload.desktop: jobs.json and the
;     WebView profile holding in-app settings): the template removes
;     these when its "Delete app data" checkbox is ticked. Option 2
;     forces that checkbox on; option 1 leaves the checkbox alone.
;   - Wake tasks (ThunderLoad-<job id> scheduled tasks): unregistered
;     on every real uninstall, both options and silent included,
;     because they launch the deleted exe; kept on an update, where
;     the jobs and the exe path survive. Their wake scripts live in
;     the app data, so option 1 keeps the scripts, now inert.
;   - The browser extension itself: no uninstaller can remove it (the
;     browser owns installed extensions; a user-installed extension has
;     no registry entry and no one-tap removal path). The choice page
;     tells the user how to remove it from the browser. Pairing tokens
;     live in the app data, so option 2 unpairs every browser.
;   - Never touched by either option: the user's downloaded files, and
;     the shared WebView2 runtime (a Microsoft component, not ours).
;
; Plain StrCmp is used instead of LogicLib so the hook does not depend
; on which includes the generated installer.nsi pulls in. ${GetOptions}
; (FileFunc.nsh) is the one exception: the template includes FileFunc
; before this hooks file, and it is the only way to read /P and /UPDATE
; off the command line without the template's $PassiveMode/$UpdateMode
; variables, which are declared after this file is included. The
; NSIS_HOOK_PREUNINSTALL and NSIS_HOOK_POSTUNINSTALL macros below
; are the exception in the other direction: they are expanded
; inside Section Uninstall, after every template variable is
; declared, so they may read $UpdateMode and
; $DeleteAppDataCheckboxState.

; 0 = remove just the app (the safe default - pre-selected on the page,
; and the value used for silent, passive and update uninstalls, where the
; page is never shown). 1 = remove the app and all its components.
Var ThunderloadRemoveAll

Var ThunderloadRadioAppOnly
Var ThunderloadRadioAll

UninstPage custom un.ThunderloadRemoveChoice un.LeaveThunderloadRemoveChoice

Function un.ThunderloadRemoveChoice
  ; Silent, passive and update uninstalls never show the page. An update
  ; runs this uninstaller with /UPDATE and must never wipe the tools
  ; the new version is about to use.
  IfSilent thunderload_choice_skip
  ${GetOptions} $CMDLINE "/P" $0
  IfErrors thunderload_choice_check_update
  Goto thunderload_choice_skip
  thunderload_choice_check_update:
  ${GetOptions} $CMDLINE "/UPDATE" $0
  IfErrors thunderload_choice_show
  Goto thunderload_choice_skip
  thunderload_choice_show:
  !insertmacro MUI_HEADER_TEXT "Uninstall ThunderLoad" "Choose what to remove"
  nsDialogs::Create 1018
  Pop $0
  StrCmp $0 "error" thunderload_choice_skip
  ${NSD_CreateRadioButton} 10u 18u 100% 10u "Only the ThunderLoad app"
  Pop $ThunderloadRadioAppOnly
  ${NSD_CreateLabel} 28u 30u -10u 24u "Removes the app, its shortcuts and the Add or remove$\nprograms entry. yt-dlp, Deno, the browser extension$\nand your jobs stay."
  Pop $1
  ${NSD_CreateRadioButton} 10u 58u 100% 10u "The app and all its components"
  Pop $ThunderloadRadioAll
  ${NSD_CreateLabel} 28u 70u -10u 32u "Also removes yt-dlp and Deno, your jobs and settings$\n(including browser pairings). The browser extension$\nitself cannot be removed here - remove it in the$\nbrowser: Chrome/Edge: chrome://extensions,$\nFirefox: about:addons."
  Pop $1
  ; Safe default pre-selected: an accidental Enter removes just the app.
  SendMessage $ThunderloadRadioAppOnly ${BM_SETCHECK} ${BST_CHECKED} 0
  ${NSD_SetFocus} $ThunderloadRadioAppOnly
  nsDialogs::Show
  Return
  thunderload_choice_skip:
  Abort
FunctionEnd

Function un.LeaveThunderloadRemoveChoice
  ${NSD_GetState} $ThunderloadRadioAll $0
  StrCmp $0 ${BST_CHECKED} thunderload_choice_all
  StrCpy $ThunderloadRemoveAll 0
  Return
  thunderload_choice_all:
  StrCpy $ThunderloadRemoveAll 1
FunctionEnd

!macro NSIS_HOOK_POSTINSTALL
  ; thunderload:// for this user only. The command passes the
  ; whole URL as one quoted argument; the app accepts only the
  ; bare URL and thunderload://open, and ignores everything
  ; else, so a crafted link cannot start a download or pass
  ; shell arguments. The installed exe is
  ; thunderload-desktop.exe: that is the Cargo package name in
  ; src-tauri/Cargo.toml, with no [[bin]] rename and no
  ; mainBinaryName in tauri.conf.json, so Tauri installs the
  ; cargo output binary under its own name. productName
  ; (ThunderLoad) names the installer and the install folder,
  ; not the exe. The deep-link config makes the template
  ; register this same protocol; POSTINSTALL runs after the
  ; template's registry writes, so these values overwrite
  ; the template's and are the ones that stand.
  WriteRegStr HKCU "Software\Classes\thunderload" "" "URL:ThunderLoad Protocol"
  WriteRegStr HKCU "Software\Classes\thunderload" "URL Protocol" ""
  WriteRegStr HKCU "Software\Classes\thunderload\DefaultIcon" "" '"$INSTDIR\thunderload-desktop.exe",0'
  WriteRegStr HKCU "Software\Classes\thunderload\shell\open\command" "" '"$INSTDIR\thunderload-desktop.exe" "%1"'
!macroend

!macro NSIS_HOOK_PREUNINSTALL
  ; Nothing destructive runs here: this hook is expanded at the top
  ; of Section Uninstall, before the template's running-app check
  ; and before any file is removed, so removing components here
  ; would strand a still-installed app without its tools, jobs or
  ; wake tasks if the uninstall then aborts. The one thing that
  ; must happen this early is forcing the template's "Delete app
  ; data" checkbox state on for option 2, because the template
  ; reads that state later in the same section to decide whether
  ; to delete the app data; the flag alone deletes nothing.
  ; Update and silent uninstalls never remove components (belt and
  ; braces on top of the page never showing for them).
  IfSilent thunderload_preuninstall_done
  StrCmp $UpdateMode "1" thunderload_preuninstall_done
  StrCmp $ThunderloadRemoveAll "1" 0 thunderload_preuninstall_done
  StrCpy $DeleteAppDataCheckboxState 1
  thunderload_preuninstall_done:
!macroend

!macro NSIS_HOOK_POSTUNINSTALL
  ; The protocol registration goes with the app on a real
  ; uninstall, whichever option was chosen, silent included: a
  ; leftover handler would point at a deleted exe. This runs
  ; after the template has removed the files, registry keys
  ; and shortcuts, so an uninstall that aborts earlier leaves
  ; the app and its registration together instead of stranding
  ; a working app with no handler. An update keeps the key,
  ; because the new installer's POSTINSTALL rewrites the same
  ; values moments later, so it is never missing in between.
  ; DeleteRegKey on a missing key is a no-op and never aborts
  ; the uninstall.
  StrCmp $UpdateMode "1" thunderload_postuninstall_done
  DeleteRegKey HKCU "Software\Classes\thunderload"
  ; Wake tasks launch the exe that was just deleted, so they are
  ; unregistered on every real uninstall, option 1 and silent
  ; included, not only when the components go. An update keeps
  ; them: the jobs survive and the exe path is unchanged.
  nsExec::ExecToLog 'powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -Command "Get-ScheduledTask -TaskName $\'ThunderLoad-*$\' -ErrorAction SilentlyContinue | Unregister-ScheduledTask -Confirm:$$false"'
  ; Option 2 only: the tools the app fetched (yt-dlp, Deno, hash
  ; sidecars, temp and checkpoint files). The template never
  ; touches this folder, and it lives under LOCALAPPDATA, never
  ; under a custom $INSTDIR (the engine hard-codes
  ; %LOCALAPPDATA%\ThunderLoad\tools). RMDir /r on a missing
  ; folder is a no-op. Silent and passive uninstalls never show
  ; the choice page, so $ThunderloadRemoveAll is never "1" for
  ; them; the IfSilent check keeps that true even if the page
  ; logic changes.
  IfSilent thunderload_postuninstall_done
  StrCmp $ThunderloadRemoveAll "1" 0 thunderload_postuninstall_done
  DetailPrint "Removing ThunderLoad tools..."
  RMDir /r "$LOCALAPPDATA\ThunderLoad\tools"
  thunderload_postuninstall_done:
!macroend
