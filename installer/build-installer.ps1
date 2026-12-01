#Requires -Version 5.1
<#
.SYNOPSIS
    Monta o instalador Windows completo do QueryAstra (QueryAstra-Setup-<versao>.exe).
.DESCRIPTION
    1. Baixa os componentes de terceiros fixados em versions.psd1 e confere o SHA256.
    2. Monta o payload: PostgreSQL 16 + TimescaleDB, Node.js, WinSW, VC++ runtime.
    3. Gera o backend (PyInstaller, queryastra.spec) e o frontend (Next.js standalone).
    4. Compila queryastra.iss com o Inno Setup (ISCC.exe).
.EXAMPLE
    powershell.exe -ExecutionPolicy Bypass -File installer\build-installer.ps1 -FrontendDir ..\queryastra-frontend
#>
param(
    # Checkout do repositorio queryastra-frontend (default: irmao do queryastra-backend).
    [string]$FrontendDir = (Join-Path $PSScriptRoot '..\..\queryastra-frontend'),
    [string]$IsccPath = "${env:ProgramFiles(x86)}\Inno Setup 6\ISCC.exe",
    [switch]$SkipBackendBuild,
    [switch]$SkipFrontendBuild,
    # So para teste local enquanto os hashes de versions.psd1 nao foram preenchidos.
    [switch]$AllowMissingHash
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'   # Invoke-WebRequest fica ~10x mais rapido sem a barra

$InstallerDir = $PSScriptRoot
$BackendDir   = (Resolve-Path (Join-Path $InstallerDir '..')).Path
$CacheDir     = Join-Path $InstallerDir '.cache'
$BuildDir     = Join-Path $InstallerDir 'build'
$Payload      = Join-Path $BuildDir 'payload'
$OutputDir    = Join-Path $InstallerDir 'output'

# Portas do produto instalado - mesmas do ambiente de desenvolvimento (CLAUDE.md: nunca trocar).
$BackendPort  = 8124

function Write-Step($msg) { Write-Host "==> $msg" -ForegroundColor Cyan }

function Get-Component([string]$name, [hashtable]$spec) {
    New-Item -ItemType Directory -Force $CacheDir | Out-Null
    $file = Join-Path $CacheDir ([IO.Path]::GetFileName(([Uri]$spec.Url).AbsolutePath))
    if (-not (Test-Path $file)) {
        Write-Step "Baixando $name $($spec.Version)"
        Invoke-WebRequest -Uri $spec.Url -OutFile $file -UseBasicParsing
    }
    $hash = (Get-FileHash $file -Algorithm SHA256).Hash
    if (-not $spec.Sha256) {
        if (-not $AllowMissingHash) { throw "$name sem Sha256 em versions.psd1 (calculado: $hash)" }
        Write-Warning "$name sem Sha256 fixado - calculado: $hash"
    } elseif ($hash -ne $spec.Sha256.ToUpper()) {
        throw "$name com SHA256 divergente: esperado $($spec.Sha256), obtido $hash"
    }
    return $file
}

function Expand-To([string]$zip, [string]$dest) {
    if (Test-Path $dest) { Remove-Item -Recurse -Force $dest }
    Expand-Archive -Path $zip -DestinationPath $dest
}

$versions = Import-PowerShellDataFile (Join-Path $InstallerDir 'versions.psd1')
$appVersion = (Select-String -Path (Join-Path $BackendDir 'app\workers\update_checker.py') `
    -Pattern '^APP_VERSION = "(.+)"').Matches[0].Groups[1].Value
Write-Step "QueryAstra $appVersion"

if (Test-Path $Payload) { Remove-Item -Recurse -Force $Payload }
New-Item -ItemType Directory -Force $Payload, $OutputDir | Out-Null
$tmp = Join-Path $BuildDir 'tmp'

# -- PostgreSQL ----------------------------------------------------------------------------
$pgZip = Get-Component 'PostgreSQL' $versions.PostgreSQL
Write-Step 'Extraindo PostgreSQL'
Expand-To $pgZip $tmp
Move-Item (Join-Path $tmp 'pgsql') (Join-Path $Payload 'pgsql')
# O zip da EDB traz pgAdmin, StackBuilder, docs e simbolos de debug (~250 MB) - nada disso
# e usado pelo QueryAstra.
foreach ($junk in 'pgAdmin 4', 'StackBuilder', 'doc', 'symbols', 'include') {
    $p = Join-Path $Payload "pgsql\$junk"
    if (Test-Path $p) { Remove-Item -Recurse -Force $p }
}

# -- TimescaleDB (copiado direto para dentro do PostgreSQL) ---------------------------------
$tsZip = Get-Component 'TimescaleDB' $versions.TimescaleDB
Write-Step 'Integrando TimescaleDB ao PostgreSQL'
Expand-To $tsZip $tmp
Get-ChildItem $tmp -Recurse -Filter '*.dll' |
    Copy-Item -Destination (Join-Path $Payload 'pgsql\lib')
Get-ChildItem $tmp -Recurse -Include '*.control', '*.sql' |
    Copy-Item -Destination (Join-Path $Payload 'pgsql\share\extension')
if (-not (Test-Path (Join-Path $Payload 'pgsql\share\extension\timescaledb.control'))) {
    throw 'timescaledb.control nao encontrado no zip do TimescaleDB'
}

# -- Node.js (so o node.exe) ----------------------------------------------------------------
$nodeZip = Get-Component 'Node' $versions.Node
Write-Step 'Extraindo Node.js'
Expand-To $nodeZip $tmp
New-Item -ItemType Directory -Force (Join-Path $Payload 'node') | Out-Null
Get-ChildItem $tmp -Recurse -Filter 'node.exe' | Select-Object -First 1 |
    Copy-Item -Destination (Join-Path $Payload 'node\node.exe')

# -- WinSW: um executavel por servico, com o XML de mesmo nome ao lado ---------------------
$winsw = Get-Component 'WinSW' $versions.WinSW
$svcDir = Join-Path $Payload 'services'
New-Item -ItemType Directory -Force $svcDir | Out-Null
foreach ($svc in 'QueryAstraBackend', 'QueryAstraFrontend') {
    Copy-Item $winsw (Join-Path $svcDir "$svc.exe")
    Copy-Item (Join-Path $InstallerDir "services\$svc.xml") $svcDir
}

# -- VC++ runtime ---------------------------------------------------------------------------
$vc = Get-Component 'VCRedist' $versions.VCRedist
New-Item -ItemType Directory -Force (Join-Path $Payload 'redist') | Out-Null
Copy-Item $vc (Join-Path $Payload 'redist\vc_redist.x64.exe')

# -- Backend (PyInstaller) -------------------------------------------------------------------
if (-not $SkipBackendBuild) {
    Write-Step 'Gerando backend (PyInstaller)'
    Push-Location $BackendDir
    try {
        uv sync --no-dev; if ($LASTEXITCODE) { throw 'uv sync falhou' }
        uv run pip install pyinstaller==6.10.0; if ($LASTEXITCODE) { throw 'pip install falhou' }
        uv run pyinstaller queryastra.spec --clean --noconfirm --distpath dist --workpath build
        if ($LASTEXITCODE) { throw 'pyinstaller falhou' }
    } finally { Pop-Location }
}
New-Item -ItemType Directory -Force (Join-Path $Payload 'backend') | Out-Null
Copy-Item (Join-Path $BackendDir 'dist\queryastra.exe') (Join-Path $Payload 'backend')

# -- Frontend (Next.js standalone) ----------------------------------------------------------
$FrontendDir = (Resolve-Path $FrontendDir).Path
if (-not $SkipFrontendBuild) {
    Write-Step 'Gerando frontend (Next.js standalone)'
    Push-Location $FrontendDir
    try {
        # NEXT_PUBLIC_* sao embutidas no bundle em build time (ver Dockerfile do frontend).
        $env:NEXT_PUBLIC_API_BASE_URL = "http://localhost:$BackendPort"
        $env:NEXT_PUBLIC_WS_URL       = "ws://localhost:$BackendPort"
        npm ci; if ($LASTEXITCODE) { throw 'npm ci falhou' }
        npm run build; if ($LASTEXITCODE) { throw 'next build falhou' }
    } finally { Pop-Location }
}
$fe = Join-Path $Payload 'frontend'
Copy-Item -Recurse (Join-Path $FrontendDir '.next\standalone') $fe
# `output: standalone` nao copia .next/static nem public (mesmo passo do Dockerfile).
Copy-Item -Recurse (Join-Path $FrontendDir '.next\static') (Join-Path $fe '.next\static')
Copy-Item -Recurse (Join-Path $FrontendDir 'public') (Join-Path $fe 'public')

# -- Scripts de configuracao executados pelo setup ------------------------------------------
Copy-Item -Recurse (Join-Path $InstallerDir 'scripts') (Join-Path $Payload 'scripts')

Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue

# -- Inno Setup -----------------------------------------------------------------------------
if (-not (Test-Path $IsccPath)) { throw "ISCC.exe nao encontrado em $IsccPath (instale o Inno Setup 6)" }
Write-Step 'Compilando instalador (Inno Setup)'
& $IsccPath "/DAppVersion=$appVersion" "/DPayloadDir=$Payload" "/O$OutputDir" `
    (Join-Path $InstallerDir 'queryastra.iss')
if ($LASTEXITCODE) { throw 'ISCC falhou' }
Write-Step "Pronto: $(Join-Path $OutputDir "QueryAstra-Setup-$appVersion.exe")"
