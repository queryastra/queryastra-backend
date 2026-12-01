#Requires -Version 5.1
<#
.SYNOPSIS
    Configuracao pos-copia do instalador do QueryAstra (chamado pelo queryastra.iss, como admin).
.DESCRIPTION
    Instalacao nova:
      - inicializa o cluster PostgreSQL (com TimescaleDB) em %ProgramData%\QueryAstra\pgdata
      - registra o servico QueryAstraDB, cria o banco e a extensao timescaledb
      - gera senha do banco, CREDENTIAL_ENCRYPTION_KEY e JWT_SECRET_KEY e grava o .env
    Instalacao nova e atualizacao:
      - aplica as migrations (queryastra.exe migrate)
      - registra/atualiza os servicos QueryAstraBackend e QueryAstraFrontend (WinSW) e sobe tudo
    Segredos nunca sao impressos: o log da instalacao vai para %ProgramData%\QueryAstra\logs.
#>
param(
    [Parameter(Mandatory)] [string]$AppDir,
    [string]$DataRoot = (Join-Path $env:ProgramData 'QueryAstra'),
    [int]$PgPort = 5433,
    # Arquivo temporario com a senha do admin digitada no assistente (apagado aqui).
    [string]$AdminSecretFile
)

$ErrorActionPreference = 'Stop'

$ConfigDir = Join-Path $DataRoot 'config'
$LogDir    = Join-Path $DataRoot 'logs'
$PgData    = Join-Path $DataRoot 'pgdata'
$PgBin     = Join-Path $AppDir 'pgsql\bin'
$EnvFile   = Join-Path $ConfigDir '.env'
$Backend   = Join-Path $AppDir 'backend\queryastra.exe'
$SvcDir    = Join-Path $AppDir 'services'
$DbService = 'QueryAstraDB'
$BackendPort = 8124
$FrontendPort = 3001

New-Item -ItemType Directory -Force $ConfigDir, $LogDir | Out-Null
Start-Transcript -Path (Join-Path $LogDir ("install-{0:yyyyMMdd-HHmmss}.log" -f (Get-Date))) | Out-Null

function Write-Step($msg) { Write-Host "[configure] $msg" }

function New-RandomBytes([int]$n) {
    $b = New-Object byte[] $n
    [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($b)
    return $b
}
# Chave Fernet = 32 bytes em base64 url-safe (com padding), igual a Fernet.generate_key().
function New-FernetKey { [Convert]::ToBase64String((New-RandomBytes 32)).Replace('+', '-').Replace('/', '_') }
function New-HexSecret([int]$n) { -join ((New-RandomBytes $n) | ForEach-Object { $_.ToString('x2') }) }
# Senha do banco so com [A-Za-z0-9]: entra na DATABASE_URL sem precisar de URL-encoding.
function New-DbPassword { -join ((New-RandomBytes 24) | ForEach-Object { 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789'[$_ % 57] }) }

function Test-PortFree([int]$port) {
    -not (Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)
}

function Invoke-Native([string]$exe, [string[]]$arguments) {
    & $exe @arguments
    if ($LASTEXITCODE -ne 0) { throw "$([IO.Path]::GetFileName($exe)) saiu com codigo $LASTEXITCODE" }
}

function Wait-Http([string]$url, [int]$seconds) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 3
            if ($r.StatusCode -eq 200) { return $true }
        } catch { }
        Start-Sleep -Seconds 3
    }
    return $false
}

try {
    # -- VC++ runtime (exigido pelo PostgreSQL) --------------------------------------------
    $vc = Get-ItemProperty 'HKLM:\SOFTWARE\Microsoft\VisualStudio\14.0\VC\Runtimes\x64' -ErrorAction SilentlyContinue
    if (-not $vc -or $vc.Installed -ne 1) {
        Write-Step 'Instalando Visual C++ runtime'
        $p = Start-Process (Join-Path $AppDir 'redist\vc_redist.x64.exe') -ArgumentList '/install', '/quiet', '/norestart' -Wait -PassThru
        if ($p.ExitCode -notin 0, 3010) { throw "vc_redist falhou ($($p.ExitCode))" }
    }

    $freshInstall = -not (Test-Path (Join-Path $PgData 'PG_VERSION'))

    if ($freshInstall) {
        # -- Cluster PostgreSQL + TimescaleDB ----------------------------------------------
        $basePort = $PgPort
        while (-not (Test-PortFree $PgPort)) {
            $PgPort++
            if ($PgPort -gt $basePort + 20) { throw "Nenhuma porta livre entre $basePort e $($basePort + 20) para o banco" }
        }
        Write-Step "Inicializando banco em $PgData (porta $PgPort)"

        $dbPassword = New-DbPassword
        $pwFile = Join-Path $env:TEMP ("qa-pw-{0}.tmp" -f [guid]::NewGuid())
        Set-Content -Path $pwFile -Value $dbPassword -NoNewline -Encoding ascii
        try {
            # Mesmo desenho do docker-compose: o usuario `queryastra` e o superusuario do cluster.
            Invoke-Native (Join-Path $PgBin 'initdb.exe') @(
                '-D', $PgData, '-U', 'queryastra', "--pwfile=$pwFile",
                '-E', 'UTF8', '--locale=C', '--auth=scram-sha-256')
        } finally { Remove-Item $pwFile -Force -ErrorAction SilentlyContinue }

        Add-Content -Path (Join-Path $PgData 'postgresql.conf') -Encoding ascii -Value @"

# --- QueryAstra ---
listen_addresses = 'localhost'
port = $PgPort
shared_preload_libraries = 'timescaledb'
timescaledb.telemetry_level = off
logging_collector = on
log_directory = 'log'
"@

        # O servico do banco roda como NetworkService (padrao do instalador da EDB).
        Invoke-Native icacls.exe @($PgData, '/grant', '*S-1-5-20:(OI)(CI)F', '/T', '/Q')
        Invoke-Native (Join-Path $PgBin 'pg_ctl.exe') @(
            'register', '-N', $DbService, '-U', 'NT AUTHORITY\NetworkService',
            '-D', $PgData, '-S', 'auto', '-w')
        Start-Service $DbService

        $env:PGPASSWORD = $dbPassword
        try {
            $psql = Join-Path $PgBin 'psql.exe'
            Invoke-Native $psql @('-h', 'localhost', '-p', "$PgPort", '-U', 'queryastra', '-d', 'postgres',
                '-v', 'ON_ERROR_STOP=1', '-c', 'CREATE DATABASE queryastra')
            Invoke-Native $psql @('-h', 'localhost', '-p', "$PgPort", '-U', 'queryastra', '-d', 'queryastra',
                '-v', 'ON_ERROR_STOP=1', '-c', 'CREATE EXTENSION IF NOT EXISTS timescaledb')
        } finally { Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue }

        # -- .env ----------------------------------------------------------------------------
        $adminPassword = 'admin'
        if ($AdminSecretFile -and (Test-Path $AdminSecretFile)) {
            $adminPassword = (Get-Content $AdminSecretFile -Raw).Trim()
        }
        Write-Step "Gravando $EnvFile"
        # Flags de worker = as de producao (Docs/rules/03-worker-configuration.md) + docker-compose.
        Set-Content -Path $EnvFile -Encoding utf8 -Value @"
DATABASE_URL=postgresql+asyncpg://queryastra:$dbPassword@localhost:$PgPort/queryastra
CREDENTIAL_ENCRYPTION_KEY=$(New-FernetKey)
JWT_SECRET_KEY=$(New-HexSecret 32)
ADMIN_USERNAME=admin
ADMIN_PASSWORD=$adminPassword
ENVIRONMENT=production
LOG_LEVEL=INFO
CORS_ORIGINS=["http://localhost:$FrontendPort","http://127.0.0.1:$FrontendPort"]
POLLING_SUPERVISOR_ENABLED=true
ALERTING_WORKER_ENABLED=true
PLAN_HISTORY_SUPERVISOR_ENABLED=true
DEADLOCK_SUPERVISOR_ENABLED=true
REPORT_WORKER_ENABLED=true
PROBLEM_EVENTS_RETENTION_WORKER_ENABLED=true
# O auto-update atual substitui o queryastra.exe no lugar - nao funciona dentro de
# Program Files com o servico rodando como LocalService. Fica desligado ate o updater baixar
# e executar o QueryAstra-Setup (ver installer/README.md).
UPDATE_CHECK_ENABLED=false
"@
        # .env legivel so por SYSTEM, Administradores e LocalService (conta do backend).
        Invoke-Native icacls.exe @($ConfigDir, '/inheritance:r', '/grant:r',
            '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', '*S-1-5-19:(OI)(CI)RX', '/T', '/Q')
    } else {
        Write-Step 'Atualizacao: banco e .env existentes preservados'
        if ((Get-Service $DbService).Status -ne 'Running') { Start-Service $DbService }
    }

    if ($AdminSecretFile) { Remove-Item $AdminSecretFile -Force -ErrorAction SilentlyContinue }

    # Logs: gravaveis pelas contas dos servicos.
    Invoke-Native icacls.exe @($LogDir, '/grant', '*S-1-5-19:(OI)(CI)M', '/Q')

    # -- Migrations ----------------------------------------------------------------------------
    Write-Step 'Aplicando migrations'
    Push-Location $ConfigDir   # o backend le o .env do diretorio de trabalho
    try { Invoke-Native $Backend @('migrate') } finally { Pop-Location }

    # -- Servicos do backend e do frontend (WinSW) ---------------------------------------------
    foreach ($svc in 'QueryAstraBackend', 'QueryAstraFrontend') {
        $wrapper = Join-Path $SvcDir "$svc.exe"
        if (Get-Service $svc -ErrorAction SilentlyContinue) {
            Invoke-Native $wrapper @('refresh')   # reaplica o XML novo numa atualizacao
        } else {
            Invoke-Native $wrapper @('install')
        }
    }
    Start-Service QueryAstraBackend
    Start-Service QueryAstraFrontend

    Write-Step 'Aguardando backend'
    if (-not (Wait-Http "http://127.0.0.1:$BackendPort/health" 120)) {
        throw "Backend nao respondeu em 120 s - veja $LogDir"
    }
    Write-Step 'Aguardando frontend'
    if (-not (Wait-Http "http://127.0.0.1:$FrontendPort" 60)) {
        throw "Frontend nao respondeu em 60 s - veja $LogDir"
    }
    Write-Step 'QueryAstra no ar.'
    exit 0
} catch {
    Write-Host "[configure] ERRO: $($_.Exception.Message)"
    exit 1
} finally {
    Stop-Transcript | Out-Null
}
