# Build entry point. Keep this file ASCII-only: Windows PowerShell 5.1 reads .ps1 with the
# OEM codepage unless it has a UTF-8 BOM, which would mangle non-ASCII strings.
#
# Actions:
#   test      engine unit + end-to-end tests (all local HTTP, no network needed)
#   livetest  engine tests that need the network -- proves HTTPS/TLS works
#   check     cargo check for the engine
#   build     engine debug build
#   release   engine release build
#   apptest   app-layer unit tests (URL normalization, destination naming)
#   app       build the desktop exe -> <target dir>\release\dloader.exe
#   cli       build the command-line interface (engine binary "dl") -> Desktop\dl.exe
#   install   copy that exe to the Desktop as "XiaZaiQi.exe" (see note below)
#   package   build the exe, assemble the portable folder on the Desktop, and zip it
#   dev       run the app in dev mode
#
# Environment notes learned the hard way on this machine:
#   1. `Start-Process -PassThru` reports a NULL ExitCode here, so any check built on it is a
#      lie (a failing build used to report success). Each step therefore runs through a tiny
#      generated .cmd that writes %ERRORLEVEL% to a file.
#   2. A native command whose stdout is the *inherited console* can crash the bundled
#      node/vite with 0xC0000409; the same command with stdout redirected to a file is fine.
#      The generated .cmd always redirects to a log file, which avoids both problems.
#   3. The Tauri CLI shells out to `cargo`, which lives in %USERPROFILE%\.cargo\bin; that dir
#      is only on the *user* PATH (registry), not in an already-running shell -> prepend it.
#
# tauri.conf.json deliberately has an EMPTY beforeBuildCommand: the Tauri CLI runs that command
# through a shell, which hit problem 2. `app` builds the UI itself instead.
param(
    [ValidateSet('test', 'livetest', 'check', 'build', 'release', 'apptest', 'app', 'cli', 'install', 'package', 'dev')]
    [string]$Action = 'test'
)

$ErrorActionPreference = 'Stop'

$Root = $PSScriptRoot
$EngineDir = Join-Path $Root 'engine'
$AppDir = Join-Path $Root 'src-tauri'
$Cargo = Join-Path $env:USERPROFILE '.cargo\bin\cargo.exe'

# Build output defaults to inside the project (a full build is ~9GB), and the project lives on C:.
# The author cares about C: usage, so redirect it to a roomier drive when one is available.
# Deliberately an env var, not .cargo/config.toml: the config file would travel with the source
# backup to a machine that has no such drive, and then nothing would build there.
$TargetDir = Join-Path $EngineDir 'target'
$altDrive = 'F'
$altFree = (Get-PSDrive $altDrive -ErrorAction SilentlyContinue).Free
if ($env:DLOADER_BUILD_DIR) {
    $TargetDir = $env:DLOADER_BUILD_DIR
    $env:CARGO_TARGET_DIR = $TargetDir
} elseif ((Test-Path "${altDrive}:\") -and $altFree -gt 20GB) {
    # ASCII path on purpose: some linkers mangle CJK paths
    $env:CARGO_TARGET_DIR = "${altDrive}:\cargo-target\dloader"
    $TargetDir = $env:CARGO_TARGET_DIR
    Write-Host "build output -> $TargetDir  (keeps C: clean)" -ForegroundColor DarkGray
}

if (-not (Test-Path $Cargo)) { throw "cargo not found: $Cargo (is Rust installed?)" }
if (-not (Test-Path $EngineDir)) { throw "engine dir not found: $EngineDir" }

# note 3
$env:Path = "$env:USERPROFILE\.cargo\bin;$env:Path"

function Invoke-Step {
    param([string]$Exe, [string[]]$ArgList, [string]$Wd, [string]$Label)

    $slug = ($Label -replace '[^A-Za-z0-9]', '_')
    $log = Join-Path $env:TEMP "dl_$slug.log"
    $codeFile = Join-Path $env:TEMP "dl_$slug.code"
    $bat = Join-Path $env:TEMP "dl_$slug.cmd"
    Remove-Item $log, $codeFile -ErrorAction SilentlyContinue

    $argText = ($ArgList | ForEach-Object { if ($_ -match '\s') { '"' + $_ + '"' } else { $_ } }) -join ' '
    # Keep the generated .cmd pure ASCII: the project path contains CJK characters and the
    # working directory is passed by Start-Process instead of a `cd` line.
    # `call` is REQUIRED: pnpm/cargo may resolve to a .cmd shim, and invoking another batch
    # file without `call` ends this one right there -- which silently skipped the exit-code
    # line below and made a failed step report success.
    $body = @(
        '@echo off',
        ('call "' + $Exe + '" ' + $argText + ' > "' + $log + '" 2>&1'),
        ('echo %ERRORLEVEL% > "' + $codeFile + '"')
    ) -join "`r`n"
    [System.IO.File]::WriteAllText($bat, $body, [System.Text.Encoding]::ASCII)

    Write-Host "== $Label" -ForegroundColor Cyan
    $p = Start-Process -FilePath 'cmd' -ArgumentList @('/c', $bat) -WorkingDirectory $Wd -NoNewWindow -PassThru
    while (-not $p.HasExited) { Start-Sleep -Milliseconds 200 }
    Start-Sleep -Milliseconds 300

    if (Test-Path $log) { Get-Content $log -Encoding UTF8 }

    # The three wrapper files are already in memory (log printed above); leaving them in %TEMP%
    # means every build step adds three files to C: forever. Clean up on every path out.
    $cleanup = { Remove-Item $log, $codeFile, $bat -Force -ErrorAction SilentlyContinue }

    # A missing code file means the wrapper never got to its last line -- treat as failure,
    # never as success.
    if (-not (Test-Path $codeFile)) {
        Write-Host "$Label FAILED (no exit code recorded)" -ForegroundColor Red
        & $cleanup
        exit 1
    }
    $code = [int]((Get-Content $codeFile -Raw).Trim())
    & $cleanup
    if ($code -ne 0) {
        Write-Host "$Label FAILED (exit $code)" -ForegroundColor Red
        exit $code
    }
}

# Builds the desktop exe and returns its path. The UI is a build-free static page (ui/), so
# only the Rust side is needed. Uses the Rust CLI (cargo-tauri) instead of the Node one:
# pnpm is unreliable on this box.
function Build-App {
    if (-not (Test-Path (Join-Path $env:USERPROFILE '.cargo\bin\cargo-tauri.exe'))) {
        Write-Host "cargo-tauri not found. Install it with: cargo install tauri-cli" -ForegroundColor Red
        exit 1
    }
    # Out-Host: without it, Invoke-Step's build log would flow into this function's return
    # value and the caller would get log lines mixed into the exe path.
    Invoke-Step $Cargo @('tauri', 'build', '--no-bundle') $AppDir 'exe-build' | Out-Host
    $exe = Join-Path $TargetDir 'release\dloader.exe'
    if (-not (Test-Path $exe)) {
        Write-Host "exe not found: $exe" -ForegroundColor Red
        exit 1
    }
    return $exe
}

Write-Host "== $Action" -ForegroundColor Cyan

switch ($Action) {
    'test'    { Invoke-Step $Cargo @('test', '--', '--test-threads=1') $EngineDir 'engine-tests' }
    'livetest' { Invoke-Step $Cargo @('test', '--', '--ignored', '--nocapture') $EngineDir 'engine-live-tests' }
    'check'   { Invoke-Step $Cargo @('check', '--all-targets') $EngineDir 'engine-check' }
    'build'   { Invoke-Step $Cargo @('build') $EngineDir 'engine-build' }
    'release' { Invoke-Step $Cargo @('build', '--release') $EngineDir 'engine-release' }
    'apptest' { Invoke-Step $Cargo @('test') $AppDir 'app-tests' }
    'app' {
        $exe = Build-App
        $mb = [math]::Round((Get-Item $exe).Length / 1MB, 1)
        Write-Host "OK  $exe  ($mb MB)" -ForegroundColor Green
    }
    'package' {
        # Refreshes the ONE portable folder on the Desktop. Run this ONLY when asked to.
        #
        # The folder doubles as the backup: exe at the root, docs + WebView2 offline installer +
        # full source beside it. The repo's package\ directory mirrors the shipped layout exactly,
        # so it is copied verbatim (no Chinese filenames hardcoded here).
        #
        # No zip is produced: the folder IS the deliverable, and whoever sends it compresses it
        # themselves. The folder name carries no version on purpose, so an update replaces it
        # in place instead of leaving a second folder behind.
        $exe = Build-App
        $appName = Split-Path $Root -Leaf
        # -Encoding UTF8 is required: tauri.conf.json holds the Chinese window title, and the
        # default Get-Content would read it with the OEM codepage and break the JSON.
        $ver = (Get-Content (Join-Path $AppDir 'tauri.conf.json') -Raw -Encoding UTF8 | ConvertFrom-Json).version
        $portable = -join ([char]0x4FBF, [char]0x643A, [char]0x7248)   # "portable"
        $backup = -join ([char]0x6E90, [char]0x7801, [char]0x4E0E, [char]0x5907, [char]0x4EFD)  # "source & backup"
        $outDir = Join-Path ([Environment]::GetFolderPath('Desktop')) "$appName-$portable"

        if (Test-Path $outDir) { Remove-Item $outDir -Recurse -Force }
        New-Item -ItemType Directory -Path $outDir | Out-Null

        Copy-Item $exe (Join-Path $outDir "$appName.exe") -Force
        Copy-Item (Join-Path $Root 'package\*') $outDir -Recurse -Force

        # The browser-takeover extension ships beside the exe (single source of truth: the repo's
        # extension\ directory -- the package gets a copy, nobody maintains a second one).
        $extSrc = Join-Path $Root 'extension'
        if (Test-Path $extSrc) {
            $extDst = Join-Path $outDir (-join ([char]0x6D4F, [char]0x89C8, [char]0x5668, [char]0x6269, [char]0x5C55))  # "browser extension"
            Copy-Item $extSrc $extDst -Recurse -Force
        } else {
            Write-Host "extension dir not found, skipped: $extSrc" -ForegroundColor Yellow
        }
        # Source backup. Skip build output and any .exe (the WebView2 installer is already at
        # the root, so it must not be duplicated here). .mnemon holds the assistant's own
        # workspace memory -- it must never ship in a package that leaves this machine.
        $skip = @('target', 'node_modules', '.git', 'dist', '.mnemon')
        $srcRoot = Join-Path (Join-Path $outDir $backup) $appName
        Get-ChildItem $Root -Recurse -File -Force | Where-Object {
            $rel = $_.FullName.Substring($Root.Length + 1)
            $_.Extension -ne '.exe' -and -not (($rel -split '\\') | Where-Object { $skip -contains $_ })
        } | ForEach-Object {
            $rel = $_.FullName.Substring($Root.Length + 1)
            $dst = Join-Path $srcRoot $rel
            New-Item -ItemType Directory -Force -Path (Split-Path $dst -Parent) | Out-Null
            Copy-Item $_.FullName $dst -Force
        }
        $proto = -join ([char]0x4E0B, [char]0x8F7D, [char]0x52A0, [char]0x901F, [char]0x5668)  # prototype
        $protoSrc = Join-Path (Split-Path $Root -Parent) $proto
        if (Test-Path $protoSrc) {
            Copy-Item $protoSrc (Join-Path (Join-Path $outDir $backup) $proto) -Recurse -Force
        } else {
            Write-Host "prototype not found, skipped: $protoSrc" -ForegroundColor Yellow
        }

        # One shared guard instead of one per copy source: the prototype is copied wholesale
        # (above), so a per-source filter would silently leak again the next time one is added.
        Get-ChildItem $outDir -Recurse -Directory -Force -Filter '.mnemon' |
            Remove-Item -Recurse -Force -ErrorAction SilentlyContinue
        $leak = Get-ChildItem $outDir -Recurse -Force -ErrorAction SilentlyContinue |
            Where-Object { $_.Name -in @('.mnemon', 'MEMORY.md', 'USER.md', 'memories.json') }
        if ($leak) {
            Write-Host "REFUSING to ship: assistant memory files found in the package" -ForegroundColor Red
            $leak | ForEach-Object { Write-Host "  $($_.FullName)" -ForegroundColor Red }
            exit 1
        }

        # Chinese .txt files read in Notepad/WordPad need a UTF-8 BOM, or some editors fall back
        # to the OEM codepage and show mojibake. Rewriting a doc silently drops the BOM, so check.
        $noBom = Get-ChildItem $outDir -Recurse -File -Filter *.txt | Where-Object {
            $b = [System.IO.File]::ReadAllBytes($_.FullName)
            -not ($b.Length -ge 3 -and $b[0] -eq 0xEF -and $b[1] -eq 0xBB -and $b[2] -eq 0xBF)
        }
        if ($noBom) {
            Write-Host "REFUSING to ship: these .txt files have no UTF-8 BOM" -ForegroundColor Red
            $noBom | ForEach-Object { Write-Host "  $($_.FullName)" -ForegroundColor Red }
            exit 1
        }

        $files = (Get-ChildItem $outDir -Recurse -File).Count
        $mb = [math]::Round(((Get-ChildItem $outDir -Recurse -File | Measure-Object Length -Sum).Sum) / 1MB, 2)
        Write-Host "OK  $outDir  (v$ver, $files files, $mb MB)" -ForegroundColor Green
        Write-Host "Only re-run this when the portable folder is meant to be refreshed." -ForegroundColor DarkGray
    }
    'dev'     { Invoke-Step $Cargo @('tauri', 'dev') $AppDir 'dev' }
    'cli' {
        # The AI-facing interface: same engine, no window. Kept as its own step because it has
        # nothing to do with Tauri (no cargo-tauri, no WebView2) and builds in seconds.
        #
        # Version drift guard: the CLI prints CARGO_PKG_VERSION, the app prints tauri.conf's
        # version. Two files, one human -- so refuse to build when they disagree instead of
        # shipping a CLI that claims to be older than the app it belongs to.
        $engVer = (Select-String -Path (Join-Path $EngineDir 'Cargo.toml') -Pattern '^version = "(.+)"').Matches[0].Groups[1].Value
        $appVer = (Get-Content (Join-Path $AppDir 'tauri.conf.json') -Raw -Encoding UTF8 | ConvertFrom-Json).version
        if ($engVer -ne $appVer) {
            Write-Host "version mismatch: engine/Cargo.toml=$engVer  src-tauri/tauri.conf.json=$appVer" -ForegroundColor Red
            Write-Host "bump both to the same value, then retry." -ForegroundColor Red
            exit 1
        }
        Invoke-Step $Cargo @('build', '--release', '--bin', 'dl') $EngineDir 'cli-build'
        $src = Join-Path $TargetDir 'release\dl.exe'
        if (-not (Test-Path $src)) {
            Write-Host "cli exe not found: $src" -ForegroundColor Red
            exit 1
        }
        # NOT the Desktop: this is a build artifact the AI calls, and the author keeps the
        # Desktop to two exes of his own (asked on 2026-10-26 after finding it there).
        $bin = Join-Path $Root 'bin'
        New-Item -ItemType Directory -Force -Path $bin | Out-Null
        $dst = Join-Path $bin 'dl.exe'
        try {
            Copy-Item $src $dst -Force -ErrorAction Stop
        } catch {
            Write-Host "copy failed - a dl.exe run may still be in flight, retry in a second." -ForegroundColor Red
            Write-Host "  $($_.Exception.Message)" -ForegroundColor DarkGray
            exit 1
        }
        Write-Host "OK  $dst  ($([math]::Round((Get-Item $dst).Length / 1MB, 1)) MB)" -ForegroundColor Green
    }
    'install' {
        $src = Join-Path $TargetDir 'release\dloader.exe'
        if (-not (Test-Path $src)) {
            Write-Host "exe not found, run 'build.cmd app' first: $src" -ForegroundColor Red
            exit 1
        }
        # The desktop copy keeps the friendly Chinese name. Code points are used instead of the
        # literal characters so this file stays ASCII-only (see the codepage note above).
        $friendly = [string][char]0x4E0B + [char]0x8F7D + [char]0x5668 + '.exe'
        $dst = Join-Path ([Environment]::GetFolderPath('Desktop')) $friendly
        try {
            Copy-Item $src $dst -Force -ErrorAction Stop
        } catch {
            # Windows locks a running exe, so overwriting only works once it is closed.
            Write-Host "copy failed - close the running app first, then retry." -ForegroundColor Red
            Write-Host "  $($_.Exception.Message)" -ForegroundColor DarkGray
            exit 1
        }
        Write-Host "OK  $dst  ($([math]::Round((Get-Item $dst).Length / 1MB, 1)) MB)" -ForegroundColor Green
    }
}
