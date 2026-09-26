<#
.SYNOPSIS
    Build hector on Windows.

.DESCRIPTION
    Sets up a Go toolchain if a suitable one (Go 1.22 or newer) is not already
    installed, then vets, tests and builds bin\hector.exe. Needs only the
    Windows PowerShell 5.1 that ships with Windows 10 and 11. Also runs under
    PowerShell 7 on Linux and macOS.

    From cmd.exe or Explorer, run build.cmd instead; it calls this script.

.PARAMETER Cross
    Also build every supported platform into bin\<os>-<arch>\.

.PARAMETER NoTest
    Skip go vet and the unit tests.

.PARAMETER WithSdk
    Include the AWS SDK backend (--client sdk). Needs network access the
    first time, to fetch the SDK; the default build does not.

.PARAMETER GoVersion
    Install and use this Go version, for example 1.25.1. Default: use the
    installed Go if it is new enough, otherwise install the current release.

.PARAMETER InstallDir
    Where Go is installed. Default: %LOCALAPPDATA%\hector\go

.PARAMETER GoArchive
    Install Go from this local .zip (air-gapped machines).

.PARAMETER DownloadBase
    Download mirror. Default: https://dl.google.com/go

.EXAMPLE
    .\build.ps1
.EXAMPLE
    .\build.ps1 -Cross
.EXAMPLE
    .\build.ps1 -GoVersion 1.25.1 -NoTest
#>
[CmdletBinding()]
param(
    [switch]$Cross,
    [switch]$NoTest,
    [switch]$WithSdk,
    [string]$GoVersion = $env:GO_VERSION,
    [string]$InstallDir = $env:GO_INSTALL_DIR,
    [string]$GoArchive = $env:GO_ARCHIVE,
    [string]$DownloadBase = $env:GO_DOWNLOAD_BASE
)

$ErrorActionPreference = 'Stop'
# Windows PowerShell 5.1 draws download progress so slowly that fetching Go
# takes minutes, and it defaults to TLS versions dl.google.com refuses.
$ProgressPreference = 'SilentlyContinue'
if ($PSVersionTable.PSVersion.Major -lt 6) {
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
}

$MinMinor = 22
$Root = $PSScriptRoot
$OnWindows = ($PSVersionTable.PSVersion.Major -lt 6) -or $IsWindows
if (-not $DownloadBase) { $DownloadBase = 'https://dl.google.com/go' }

function Say([string]$Message) { Write-Host "==> $Message" }
function Fail([string]$Message) {
    Write-Host "build.ps1: $Message" -ForegroundColor Red
    exit 1
}
function Join([string[]]$Parts) {
    $p = $Parts[0]
    foreach ($part in $Parts[1..($Parts.Count - 1)]) { $p = Join-Path $p $part }
    return $p
}
function Get-Text([string]$Uri) {
    $content = (Invoke-WebRequest -UseBasicParsing -Uri $Uri).Content
    if ($content -is [byte[]]) { $content = [Text.Encoding]::ASCII.GetString($content) }
    return [string]$content
}

# ---------------------------------------------------------------- platform
if ($OnWindows) {
    $os = 'windows'
    $ext = '.exe'
    $native = $env:PROCESSOR_ARCHITECTURE
    if ($env:PROCESSOR_ARCHITEW6432) { $native = $env:PROCESSOR_ARCHITEW6432 } # 32-bit shell on 64-bit Windows
    switch ($native) {
        'AMD64' { $arch = 'amd64' }
        'ARM64' { $arch = 'arm64' }
        'x86'   { $arch = '386' }
        default { Fail "unsupported CPU architecture $native" }
    }
    if (-not $InstallDir) { $InstallDir = Join @($env:LOCALAPPDATA, 'hector', 'go') }
} else {
    if ($IsMacOS) { $os = 'darwin' } elseif ($IsLinux) { $os = 'linux' } else { $os = 'freebsd' }
    $ext = ''
    switch ([string][System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture) {
        'X64'   { $arch = 'amd64' }
        'Arm64' { $arch = 'arm64' }
        'X86'   { $arch = '386' }
        default { Fail 'unsupported CPU architecture' }
    }
    if (-not $InstallDir) { $InstallDir = Join @($HOME, '.local', 'go') }
}
$GoVersion = $GoVersion -replace '^go', ''
$goExe = "go$ext"
$installedGo = Join @($InstallDir, 'bin', $goExe)

# ---------------------------------------------------------------------- Go
function Get-GoVersion([string]$Go) {
    try { $out = & $Go version 2>$null } catch { return $null }
    if ($out -match 'go version go(\S+)') { return $Matches[1] }
    return $null
}
function Test-GoNewEnough([string]$Go) {
    $v = Get-GoVersion $Go
    return ($v -match '^1\.(\d+)') -and ([int]$Matches[1] -ge $MinMinor)
}

$originalGo = $null
$cmd = Get-Command go -ErrorAction SilentlyContinue
if ($cmd) { $originalGo = $cmd.Source }

$go = $null
if ($GoVersion) {
    if ((Test-Path $installedGo) -and ((Get-GoVersion $installedGo) -eq $GoVersion)) { $go = $installedGo }
} elseif (-not $GoArchive) {
    $candidates = @($originalGo, $installedGo)
    if ($OnWindows) { $candidates += 'C:\Program Files\Go\bin\go.exe' }
    foreach ($c in $candidates) {
        if ($c -and (Test-Path $c) -and (Test-GoNewEnough $c)) { $go = $c; break }
    }
}

if (-not $go) {
    $tmp = Join @([IO.Path]::GetTempPath(), ('hector-' + [guid]::NewGuid().ToString('N')))
    New-Item -ItemType Directory -Path $tmp | Out-Null
    try {
        if ($OnWindows) { $archiveExt = 'zip' } else { $archiveExt = 'tar.gz' }
        $archive = Join @($tmp, "go.$archiveExt")
        if ($GoArchive) {
            if (-not (Test-Path $GoArchive)) { Fail "GoArchive $GoArchive does not exist" }
            Say "Installing Go from $GoArchive"
            Copy-Item $GoArchive $archive
        } else {
            if (-not $GoVersion) {
                Say 'Looking up the current Go release'
                try { $GoVersion = ((Get-Text 'https://go.dev/VERSION?m=text') -split "`n")[0].Trim() -replace '^go', '' }
                catch { Fail "could not reach go.dev; pass -GoVersion or -GoArchive ($($_.Exception.Message))" }
            }
            $name = "go$GoVersion.$os-$arch.$archiveExt"
            Say "Downloading $name"
            try { Invoke-WebRequest -UseBasicParsing -Uri "$DownloadBase/$name" -OutFile $archive }
            catch { Fail "download failed: $DownloadBase/$name ($($_.Exception.Message))" }
            try { $want = (Get-Text "$DownloadBase/$name.sha256").Trim() }
            catch { Fail "checksum download failed: $DownloadBase/$name.sha256" }
            if ($want.Length -ge 64) { $want = $want.Substring(0, 64) }
            $got = (Get-FileHash -Algorithm SHA256 -Path $archive).Hash
            if ($want.ToLowerInvariant() -ne $got.ToLowerInvariant()) {
                Fail "checksum mismatch for ${name}: expected $want, got $($got.ToLowerInvariant())"
            }
            Say 'Checksum verified'
        }
        $unpacked = Join @($tmp, 'unpacked')
        New-Item -ItemType Directory -Path $unpacked | Out-Null
        Say 'Unpacking'
        # tar.exe ships with Windows 10 1803+ and unpacks zip files far faster
        # than Expand-Archive; fall back to Expand-Archive where it is missing.
        $tar = Get-Command tar -ErrorAction SilentlyContinue
        if ($tar) {
            & $tar.Source -xf $archive -C $unpacked
            if ($LASTEXITCODE -ne 0) { Fail 'could not unpack the Go archive' }
        } else {
            Expand-Archive -Path $archive -DestinationPath $unpacked -Force
        }
        $newGo = Join @($unpacked, 'go')
        if (-not (Test-Path (Join @($newGo, 'bin', $goExe)))) { Fail 'the archive does not contain go\bin\go' }
        # Never delete a directory that is not a Go installation.
        if ((Test-Path $InstallDir) -and -not (Test-Path $installedGo)) {
            Fail "$InstallDir exists and is not a Go installation; choose another -InstallDir"
        }
        if (Test-Path $InstallDir) { Remove-Item -Recurse -Force $InstallDir }
        New-Item -ItemType Directory -Path (Split-Path -Parent $InstallDir) -Force | Out-Null
        Move-Item $newGo $InstallDir
        $go = $installedGo
        Say "Installed Go into $InstallDir"
    } finally {
        Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
    }
}

if (-not (Test-GoNewEnough $go)) { Fail "$go is $(Get-GoVersion $go); hector needs Go 1.$MinMinor or newer" }
Say ('Using ' + (& $go version))

# ------------------------------------------------------------------- build
$goBinDir = Split-Path -Parent $go
$env:PATH = $goBinDir + [IO.Path]::PathSeparator + $env:PATH
$env:CGO_ENABLED = '0'      # static binaries, no C toolchain needed
$env:GOTOOLCHAIN = 'local'  # never switch toolchains behind the script's back
$tags = ''
if ($WithSdk) {
    $tags = 'sdk'
    Say 'Including the AWS SDK backend; fetching its modules if they are not cached'
    & $go mod download
    if ($LASTEXITCODE -ne 0) { Fail 'could not fetch the AWS SDK modules (this step needs network access)' }
}

$version = 'dev'
$versionFile = Join @($Root, 'VERSION')
if (Test-Path $versionFile) { $version = (Get-Content $versionFile | Select-Object -First 1).Trim() }
$ldflags = "-s -w -X main.version=$version"

Push-Location $Root
try {
    if (-not $NoTest) {
        Say 'Vetting'
        & $go vet -tags $tags ./...
        if ($LASTEXITCODE -ne 0) { Fail 'go vet reported problems' }
        Say 'Testing'
        & $go test -tags $tags ./...
        if ($LASTEXITCODE -ne 0) { Fail 'unit tests failed' }
    }
    $out = Join @('bin', "hector$ext")
    Say "Building $out"
    & $go build -tags $tags -trimpath -ldflags $ldflags -o $out ./cmd/hector
    if ($LASTEXITCODE -ne 0) { Fail 'build failed' }

    if ($Cross) {
        $targets = 'linux/amd64', 'linux/arm64', 'darwin/amd64', 'darwin/arm64',
                   'freebsd/amd64', 'freebsd/arm64', 'windows/amd64', 'windows/arm64'
        foreach ($t in $targets) {
            $targetOs, $targetArch = $t.Split('/')
            $targetExt = ''
            if ($targetOs -eq 'windows') { $targetExt = '.exe' }
            $o = Join @('bin', "$targetOs-$targetArch", "hector$targetExt")
            Say "Building $o"
            $env:GOOS = $targetOs
            $env:GOARCH = $targetArch
            & $go build -tags $tags -trimpath -ldflags $ldflags -o $o ./cmd/hector
            $rc = $LASTEXITCODE
            Remove-Item Env:GOOS, Env:GOARCH
            if ($rc -ne 0) { Fail "build for $t failed" }
        }
    }

    Say ('Done: ' + (Join @($Root, $out)))
    & (Join @($Root, $out)) version
} finally {
    Pop-Location
}

if ($originalGo -ne $go) {
    Write-Host ''
    Write-Host 'To use this Go toolchain directly, add it to your PATH:'
    if ($OnWindows) {
        Write-Host '  Start > type "environment variables" > Edit environment variables for your account'
        Write-Host "  > select Path > Edit > New > $goBinDir > OK. Or, from PowerShell (user PATH only):"
        Write-Host "  [Environment]::SetEnvironmentVariable('Path', '$goBinDir;' + [Environment]::GetEnvironmentVariable('Path', 'User'), 'User')"
    } else {
        Write-Host "  export PATH=`"${goBinDir}:`$PATH`""
    }
}
