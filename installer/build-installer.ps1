#Requires -Version 5.1
<#
.SYNOPSIS
    Monta o instalador Windows completo do QueryAstra (QueryAstra-Setup-<versao>.exe).
.DESCRIPTION
    1. Baixa os componentes pequenos fixados em versions.psd1 (Node, Caddy, WinSW, VC++), confere
       SHA256 / assinatura e monta o payload em installer\build\payload.
    2. Gera o backend (PyInstaller) e o frontend (Next.js standalone, numa copia limpa da pasta
       para um .env.local de desenvolvimento nunca vazar localhost:8124 para dentro do bundle).
    3. Compila queryastra.iss com o Inno Setup, passando URL/SHA256 do PostgreSQL e do TimescaleDB
       (esses dois sao baixados pelo Setup na maquina do cliente).
    -PayloadOnly para depois do passo 2 (usado pelo smoke test).
.EXAMPLE
    powershell.exe -ExecutionPolicy Bypass -File installer\build-installer.ps1 -FrontendDir ..\queryastra-frontend
#>
param(
    [string]$FrontendDir = (Join-Path $PSScriptRoot '..\..\queryastra-frontend'),
    [string]$IsccPath,
    [switch]$SkipBackendBuild,
    [switch]$SkipFrontendBuild,
    [switch]$PayloadOnly
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$InstallerDir = $PSScriptRoot
$BackendDir   = (Resolve-Path (Join-Path $InstallerDir '..')).Path
$CacheDir     = Join-Path $InstallerDir '.cache'
$BuildDir     = Join-Path $InstallerDir 'build'
$Payload      = Join-Path $BuildDir 'payload'
$OutputDir    = Join-Path $InstallerDir 'output'

function Write-Step($msg) { Write-Host "==> $msg" -ForegroundColor Cyan }

function Get-Component([string]$name, [hashtable]$spec) {
    New-Item -ItemType Directory -Force $CacheDir | Out-Null
    $file = Join-Path $CacheDir ([IO.Path]::GetFileName(([Uri]$spec.Url).AbsolutePath))
    if (-not (Test-Path $file)) {
        Write-Step "Baixando $name $($spec.Version)"
        Invoke-WebRequest -Uri $spec.Url -OutFile $file -UseBasicParsing
    }
    if ($spec.Sha256) {
        $hash = (Get-FileHash $file -Algorithm SHA256).Hash
        if ($hash -ne $spec.Sha256.ToUpper()) {
            Remove-Item $file -Force
            throw "$name com SHA256 divergente: esperado $($spec.Sha256), obtido $hash (arquivo removido do cache)"
        }
    }
    return $file
}

function Find-Iscc {
    foreach ($p in @($IsccPath,
            "${env:ProgramFiles(x86)}\Inno Setup 6\ISCC.exe",
            "$env:ProgramFiles\Inno Setup 6\ISCC.exe",
            "$env:LOCALAPPDATA\Programs\Inno Setup 6\ISCC.exe",
            "$env:LOCALAPPDATA\Programs\Inno\ISCC.exe")) {
        if ($p -and (Test-Path $p)) { return $p }
    }
    return $null
}

$versions = Import-PowerShellDataFile (Join-Path $InstallerDir 'versions.psd1')
$appVersion = (Select-String -Path (Join-Path $BackendDir 'app\workers\update_checker.py') `
    -Pattern '^APP_VERSION = "(.+)"').Matches[0].Groups[1].Value
Write-Step "QueryAstra $appVersion"

if (Test-Path $Payload) { Remove-Item -Recurse -Force $Payload }
New-Item -ItemType Directory -Force $Payload, $OutputDir | Out-Null
$tmp = Join-Path $BuildDir 'tmp'
if (Test-Path $tmp) { Remove-Item -Recurse -Force $tmp }

# Confere que os dois componentes baixados pelo Setup ainda existem no hash fixado (falha cedo,
# no build, e nao na maquina do cliente).
foreach ($c in 'PostgreSQL', 'TimescaleDB') {
    if (-not $versions[$c].Sha256) { throw "$c sem Sha256 em versions.psd1" }
    Get-Component $c $versions[$c] | Out-Null
}

# -- Node.js (so o node.exe) ------------------------------------------------------------------------
$nodeZip = Get-Component 'Node' $versions.Node
Write-Step 'Extraindo Node.js'
Expand-Archive -Path $nodeZip -DestinationPath $tmp
New-Item -ItemType Directory -Force (Join-Path $Payload 'node') | Out-Null
Get-ChildItem $tmp -Recurse -Filter 'node.exe' | Select-Object -First 1 |
    Copy-Item -Destination (Join-Path $Payload 'node\node.exe')
Remove-Item -Recurse -Force $tmp

# -- Caddy (so o caddy.exe) -----------------------------------------------------------------------------
$caddyZip = Get-Component 'Caddy' $versions.Caddy
Write-Step 'Extraindo Caddy'
Expand-Archive -Path $caddyZip -DestinationPath $tmp
New-Item -ItemType Directory -Force (Join-Path $Payload 'caddy') | Out-Null
Copy-Item (Join-Path $tmp 'caddy.exe') (Join-Path $Payload 'caddy\caddy.exe')
Remove-Item -Recurse -Force $tmp

# -- WinSW: um executavel por servico, com o XML de mesmo nome ao lado -----------------------------------
$winsw = Get-Component 'WinSW' $versions.WinSW
$svcDir = Join-Path $Payload 'services'
New-Item -ItemType Directory -Force $svcDir | Out-Null
foreach ($svc in 'QueryAstraBackend', 'QueryAstraFrontend', 'QueryAstraProxy') {
    Copy-Item $winsw (Join-Path $svcDir "$svc.exe")
    Copy-Item (Join-Path $InstallerDir "services\$svc.xml") $svcDir
}

# -- VC++ runtime (assinatura Authenticode da Microsoft em vez de hash: URL evergreen) -------------------
$vc = Get-Component 'VCRedist' $versions.VCRedist
$sig = Get-AuthenticodeSignature $vc
if ($sig.Status -ne 'Valid' -or $sig.SignerCertificate.Subject -notmatch 'Microsoft Corporation') {
    Remove-Item $vc -Force
    throw "vc_redist com assinatura invalida ($($sig.Status)) - arquivo removido do cache"
}
New-Item -ItemType Directory -Force (Join-Path $Payload 'redist') | Out-Null
Copy-Item $vc (Join-Path $Payload 'redist\vc_redist.x64.exe')

# -- Backend (PyInstaller) --------------------------------------------------------------------------------
if (-not $SkipBackendBuild) {
    Write-Step 'Gerando backend (PyInstaller)'
    Push-Location $BackendDir
    try {
        # Ambiente proprio do build: `uv sync --no-dev` no .venv do projeto removeria pytest/ruff
        # do ambiente de desenvolvimento.
        $env:UV_PROJECT_ENVIRONMENT = Join-Path $BuildDir 'venv'
        uv run --no-dev --with pyinstaller==6.10.0 pyinstaller queryastra.spec --clean --noconfirm `
            --distpath (Join-Path $BuildDir 'pyi-dist') --workpath (Join-Path $BuildDir 'pyi-work')
        if ($LASTEXITCODE) { throw 'pyinstaller falhou' }
    } finally {
        Remove-Item Env:UV_PROJECT_ENVIRONMENT -ErrorAction SilentlyContinue
        Pop-Location
    }
}
New-Item -ItemType Directory -Force (Join-Path $Payload 'backend') | Out-Null
Copy-Item (Join-Path $BuildDir 'pyi-dist\queryastra.exe') (Join-Path $Payload 'backend')

# -- Frontend (Next.js standalone) -----------------------------------------------------------------------
$FrontendDir = (Resolve-Path $FrontendDir).Path
$feSrc = Join-Path $BuildDir 'frontend-src'
if (-not $SkipFrontendBuild) {
    Write-Step 'Copiando frontend para uma pasta limpa de build (sem .env*, node_modules, .next)'
    if (Test-Path $feSrc) { Remove-Item -Recurse -Force $feSrc }
    robocopy $FrontendDir $feSrc /MIR /XD node_modules .next .git .claude landing supabase functions /XF '.env*' /NFL /NDL /NJH /NJS /NP | Out-Null
    if ($LASTEXITCODE -ge 8) { throw "robocopy falhou ($LASTEXITCODE)" }
    Write-Step 'Gerando frontend (Next.js standalone, mesma origem: sem NEXT_PUBLIC_*)'
    Push-Location $feSrc
    try {
        Remove-Item Env:NEXT_PUBLIC_API_BASE_URL, Env:NEXT_PUBLIC_WS_URL -ErrorAction SilentlyContinue
        $env:QUERYASTRA_SAME_ORIGIN = '1'   # CSP so com 'self' (next.config.ts)
        # @swc/core recusa materializar o binario nativo em pastas com ACL permissiva (AppData\Local
        # tem uma ACE de AppContainer): usa um cache dedicado no perfil (mesmo ajuste do iniciar.bat).
        if (-not $env:SWC_NATIVE_BINDING_CACHE) { $env:SWC_NATIVE_BINDING_CACHE = Join-Path $env:USERPROFILE '.swc-cache' }
        npm ci --no-audit --no-fund; if ($LASTEXITCODE) { throw 'npm ci falhou' }
        npm run build; if ($LASTEXITCODE) { throw 'next build falhou' }
    } finally { Pop-Location }
}
$standalone = Join-Path $feSrc '.next\standalone'
$serverJs = Get-ChildItem $standalone -Recurse -Filter 'server.js' |
    Where-Object { $_.FullName -notmatch '\\node_modules\\' } | Sort-Object { $_.FullName.Length } | Select-Object -First 1
if (-not $serverJs) { throw 'server.js nao encontrado em .next\standalone' }
$fe = Join-Path $Payload 'frontend'
Copy-Item -Recurse $serverJs.Directory.FullName $fe
# `output: standalone` nao copia .next/static nem public (mesmo passo do Dockerfile do frontend).
Copy-Item -Recurse (Join-Path $feSrc '.next\static') (Join-Path $fe '.next\static')
Copy-Item -Recurse (Join-Path $feSrc 'public') (Join-Path $fe 'public')

# -- Scripts executados pelo setup -----------------------------------------------------------------------
Copy-Item -Recurse (Join-Path $InstallerDir 'scripts') (Join-Path $Payload 'scripts')
Write-Step "Payload montado em $Payload"
if ($PayloadOnly) { return }

# -- Inno Setup --------------------------------------------------------------------------------------------
$iscc = Find-Iscc
if (-not $iscc) { throw 'ISCC.exe nao encontrado (instale o Inno Setup 6.2 ou superior ou passe -IsccPath)' }
Write-Step 'Compilando instalador (Inno Setup)'
$pg = $versions.PostgreSQL; $ts = $versions.TimescaleDB
& $iscc "/DAppVersion=$appVersion" "/DPayloadDir=$Payload" "/O$OutputDir" `
    "/DPgVersion=$($pg.Version)" "/DPgUrl=$($pg.Url)" "/DPgSha256=$($pg.Sha256.ToLower())" `
    "/DTsVersion=$($ts.Version)" "/DTsUrl=$($ts.Url)" "/DTsSha256=$($ts.Sha256.ToLower())" `
    (Join-Path $InstallerDir 'queryastra.iss')
if ($LASTEXITCODE) { throw 'ISCC falhou' }
Write-Step "Pronto: $(Join-Path $OutputDir "QueryAstra-Setup-$appVersion.exe")"
