#Requires -Version 5.1
<#
.SYNOPSIS
    Configuracao do QueryAstra apos a copia dos arquivos (chamado pelo queryastra.iss, como admin).
.DESCRIPTION
    1. (se vier -PgZip/-TsZip) extrai o PostgreSQL 16 e o TimescaleDB baixados pelo Setup.
    2. Instalacao nova: initdb, servico QueryAstraDB, banco + extensao timescaledb, segredos e .env.
       Atualizacao: preserva banco e .env; atualiza a extensao timescaledb se a versao mudou.
    3. Aplica as migrations (queryastra.exe migrate).
    4. Registra/atualiza os servicos QueryAstraBackend, QueryAstraFrontend e QueryAstraProxy (WinSW),
       abre a porta HTTP no firewall e sobe tudo.
    5. Verifica de ponta a ponta (backend, frontend, proxy, login do admin) e so entao remove a
       senha do admin do .env. Qualquer falha termina com codigo 1 e o log em
       %ProgramData%\QueryAstra\logs\install-*.log.

    -NoServices: modo de teste (installer\tests\smoke.ps1) - roda banco, backend, frontend e proxy
    como processos comuns, sem servicos do Windows e sem firewall; nao exige administrador.
#>
param(
    [Parameter(Mandatory)] [string]$AppDir,
    [string]$DataRoot = (Join-Path $env:ProgramData 'QueryAstra'),
    [int]$HttpPort = 80,
    [int]$PgPort = 5433,
    [string]$AdminSecretFile,
    [string]$PgZip,
    [string]$TsZip,
    # Texto gravado em pgsql\.components apos extrair (o Setup compara para decidir se rebaixa).
    [string]$ComponentsMarker,
    [switch]$NoServices,
    # So valem com -NoServices (os servicos usam as portas fixas dos XMLs em installer\services).
    [int]$BackendPort = 8124,
    [int]$FrontendPort = 3001
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

if (-not $NoServices -and ($BackendPort -ne 8124 -or $FrontendPort -ne 3001)) {
    throw 'BackendPort/FrontendPort so podem ser alterados com -NoServices.'
}

$ConfigDir = Join-Path $DataRoot 'config'
$LogDir    = Join-Path $DataRoot 'logs'
$PgData    = Join-Path $DataRoot 'pgdata'
$CaddyDir  = Join-Path $DataRoot 'caddy'
$RunDir    = Join-Path $DataRoot 'run'
$EnvFile   = Join-Path $ConfigDir '.env'
$Caddyfile = Join-Path $ConfigDir 'Caddyfile'
$PgHome    = Join-Path $AppDir 'pgsql'
$PgBin     = Join-Path $PgHome 'bin'
$Backend   = Join-Path $AppDir 'backend\queryastra.exe'
$Node      = Join-Path $AppDir 'node\node.exe'
$CaddyExe  = Join-Path $AppDir 'caddy\caddy.exe'
$SvcDir    = Join-Path $AppDir 'services'
$DbService = 'QueryAstraDB'
$FirewallGroup = 'QueryAstra'

New-Item -ItemType Directory -Force $ConfigDir, $LogDir, $CaddyDir, $RunDir | Out-Null
Start-Transcript -Path (Join-Path $LogDir ("install-{0:yyyyMMdd-HHmmss}.log" -f (Get-Date))) | Out-Null

function Write-Step($msg) { Write-Host ("[configure] {0:HH:mm:ss} {1}" -f (Get-Date), $msg) }

function New-RandomBytes([int]$n) {
    $b = New-Object byte[] $n
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    $rng.GetBytes($b)
    $rng.Dispose()
    return , $b
}
# Chave Fernet = 32 bytes em base64 url-safe (com padding), igual a Fernet.generate_key().
function New-FernetKey { [Convert]::ToBase64String((New-RandomBytes 32)).Replace('+', '-').Replace('/', '_') }
function New-HexSecret([int]$n) { -join ((New-RandomBytes $n) | ForEach-Object { $_.ToString('x2') }) }
# Senha do banco so com [A-Za-z0-9]: entra na DATABASE_URL sem URL-encoding.
function New-DbPassword {
    $alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789'
    -join ((New-RandomBytes 24) | ForEach-Object { $alphabet[$_ % $alphabet.Length] })
}

function Test-PortFree([int]$port) {
    -not (Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)
}

# Antivirus/EDR (ex.: 360 Total Security) pode segurar um arquivo recem-gravado por instantes
# ("em uso por outro processo"). Regrava com nova tentativa em vez de falhar a instalacao inteira
# no ultimo passo, com tudo ja no ar.
function Set-ContentRetry {
    param([Parameter(Mandatory)][string]$Path, [Parameter(Mandatory)]$Value, [string]$Encoding = 'utf8', [switch]$NoNewline)
    for ($i = 1; $i -le 15; $i++) {
        try {
            if ($NoNewline) { Set-Content -Path $Path -Value $Value -Encoding $Encoding -NoNewline -ErrorAction Stop }
            else { Set-Content -Path $Path -Value $Value -Encoding $Encoding -ErrorAction Stop }
            return
        } catch {
            if ($i -eq 15) { throw }
            Start-Sleep -Milliseconds 500
        }
    }
}

function Invoke-Native([string]$exe, [string[]]$arguments) {
    & $exe @arguments
    if ($LASTEXITCODE -ne 0) { throw "$([IO.Path]::GetFileName($exe)) saiu com codigo $LASTEXITCODE" }
}

function Show-LogTails {
    Write-Host '[configure] --- ultimas linhas dos logs ---'
    Get-ChildItem $LogDir -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Name -notlike 'install-*' } | ForEach-Object {
            Write-Host "[configure] >> $($_.Name)"
            Get-Content $_.FullName -Tail 25 -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "    $_" }
        }
    $pgLog = Join-Path $PgData 'log'
    if (Test-Path $pgLog) {
        Get-ChildItem $pgLog -File | Sort-Object LastWriteTime | Select-Object -Last 1 | ForEach-Object {
            Write-Host "[configure] >> postgresql: $($_.Name)"
            Get-Content $_.FullName -Tail 25 | ForEach-Object { Write-Host "    $_" }
        }
    }
}

function Wait-Http([string]$url, [int]$seconds) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 5
            if ($r.StatusCode -eq 200) { return $true }
        } catch { }
        Start-Sleep -Seconds 2
    }
    return $false
}

# ---- .env helpers ---------------------------------------------------------------------------
function Get-EnvValue([string]$key) {
    if (-not (Test-Path $EnvFile)) { return $null }
    $line = Get-Content $EnvFile | Where-Object { $_ -match "^$([regex]::Escape($key))=" } | Select-Object -First 1
    if ($line) { return $line.Substring($key.Length + 1) }
    return $null
}
function Set-EnvValue([string]$key, [string]$value) {
    $lines = @(); if (Test-Path $EnvFile) { $lines = @(Get-Content $EnvFile) }
    $found = $false
    $lines = $lines | ForEach-Object { if ($_ -match "^$([regex]::Escape($key))=") { $found = $true; "$key=$value" } else { $_ } }
    if (-not $found) { $lines = @($lines) + "$key=$value" }
    Set-ContentRetry -Path $EnvFile -Value $lines -Encoding utf8
}
function Remove-EnvKey([string]$key) {
    $lines = @(Get-Content $EnvFile | Where-Object { $_ -notmatch "^$([regex]::Escape($key))=" })
    Set-ContentRetry -Path $EnvFile -Value $lines -Encoding utf8
}
# Valor entre aspas simples (python-dotenv: \\ e \' escapam) - aguenta #, espacos e $ na senha.
function ConvertTo-DotenvQuoted([string]$s) { "'" + $s.Replace('\', '\\').Replace("'", "\'") + "'" }

# ---- zips -------------------------------------------------------------------------------------
function Expand-ZipFiltered([string]$zip, [string]$destRoot, [string]$stripPrefix, [string[]]$skipPrefixes) {
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $destRoot = [IO.Path]::GetFullPath($destRoot)
    $archive = [IO.Compression.ZipFile]::OpenRead($zip)
    try {
        foreach ($entry in $archive.Entries) {
            $name = $entry.FullName
            if ($stripPrefix -and -not $name.StartsWith($stripPrefix, [StringComparison]::OrdinalIgnoreCase)) { continue }
            $rel = if ($stripPrefix) { $name.Substring($stripPrefix.Length) } else { $name }
            if (-not $rel) { continue }
            $skip = $false
            foreach ($p in $skipPrefixes) { if ($rel.StartsWith($p, [StringComparison]::OrdinalIgnoreCase)) { $skip = $true; break } }
            if ($skip) { continue }
            $target = [IO.Path]::GetFullPath((Join-Path $destRoot $rel))
            if (-not $target.StartsWith($destRoot, [StringComparison]::OrdinalIgnoreCase)) { throw "Entrada de zip fora do destino: $name" }
            if ($name.EndsWith('/')) { New-Item -ItemType Directory -Force $target | Out-Null; continue }
            New-Item -ItemType Directory -Force (Split-Path $target) | Out-Null
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $target, $true)
        }
    } finally { $archive.Dispose() }
}

# ---- inicio -----------------------------------------------------------------------------------
$sw = [Diagnostics.Stopwatch]::StartNew()
try {
    Write-Step "QueryAstra configure (modo: $(if ($NoServices) { 'processos/teste' } else { 'servicos' }))"

    # -- VC++ runtime (exigido pelo PostgreSQL) ------------------------------------------------
    if (-not $NoServices) {
        $vc = Get-ItemProperty 'HKLM:\SOFTWARE\Microsoft\VisualStudio\14.0\VC\Runtimes\x64' -ErrorAction SilentlyContinue
        $vcRedist = Join-Path $AppDir 'redist\vc_redist.x64.exe'
        if ((-not $vc -or $vc.Installed -ne 1) -and (Test-Path $vcRedist)) {
            Write-Step 'Instalando Visual C++ runtime'
            $p = Start-Process $vcRedist -ArgumentList '/install', '/quiet', '/norestart' -Wait -PassThru
            if ($p.ExitCode -notin 0, 3010) { throw "vc_redist falhou ($($p.ExitCode))" }
        }
    }

    # -- PostgreSQL + TimescaleDB (zips baixados pelo Setup) -------------------------------------
    if ($PgZip) {
        if (-not (Test-Path $PgZip)) { throw "PgZip nao encontrado: $PgZip" }
        if (-not $TsZip -or -not (Test-Path $TsZip)) { throw 'TsZip ausente: o TimescaleDB e instalado junto com o PostgreSQL.' }
        Write-Step 'Extraindo PostgreSQL'
        if (Test-Path $PgHome) { Remove-Item -Recurse -Force $PgHome }
        # O zip da EDB traz pgAdmin, StackBuilder, docs, simbolos e headers (~250 MB) - nao usados.
        Expand-ZipFiltered $PgZip $PgHome 'pgsql/' @('pgAdmin 4/', 'StackBuilder/', 'doc/', 'symbols/', 'include/')

        Write-Step 'Integrando TimescaleDB ao PostgreSQL'
        Add-Type -AssemblyName System.IO.Compression.FileSystem
        $tsArchive = [IO.Compression.ZipFile]::OpenRead($TsZip)
        try {
            foreach ($e in $tsArchive.Entries) {
                $leaf = [IO.Path]::GetFileName($e.FullName)
                if (-not $leaf) { continue }
                $dest = $null
                if ($leaf -like '*.dll') { $dest = Join-Path $PgHome 'lib' }
                elseif ($leaf -like '*.control' -or $leaf -like '*.sql') { $dest = Join-Path $PgHome 'share\extension' }
                if ($dest) { [IO.Compression.ZipFileExtensions]::ExtractToFile($e, (Join-Path $dest $leaf), $true) }
            }
        } finally { $tsArchive.Dispose() }
        if (-not (Test-Path (Join-Path $PgHome 'share\extension\timescaledb.control'))) { throw 'timescaledb.control nao encontrado apos extrair o TimescaleDB' }
        if (-not (Test-Path (Join-Path $PgHome 'lib\timescaledb.dll'))) { throw 'timescaledb.dll nao encontrado apos extrair o TimescaleDB' }
        if ($ComponentsMarker) { Set-ContentRetry -Path (Join-Path $PgHome '.components') -Value $ComponentsMarker -Encoding ascii }
    }
    if (-not (Test-Path (Join-Path $PgBin 'postgres.exe'))) { throw "PostgreSQL nao encontrado em $PgHome" }

    # -- Instalacao nova ou atualizacao ----------------------------------------------------------
    $hasData = Test-Path (Join-Path $PgData 'PG_VERSION')
    $fresh = -not $hasData
    if ($fresh -and (Test-Path $PgData)) {
        # Sobra de uma instalacao que falhou no meio: a senha desse cluster nao foi gravada.
        $orphan = "$PgData.orphan-{0:yyyyMMdd-HHmmss}" -f (Get-Date)
        Write-Step "Cluster incompleto encontrado; movendo para $orphan"
        Move-Item $PgData $orphan
    }
    if ($fresh -and (Test-Path $EnvFile)) {
        Copy-Item $EnvFile ("$EnvFile.bak-{0:yyyyMMdd-HHmmss}" -f (Get-Date))
    }

    $dbPassword = $null
    $adminPassword = $null

    if ($fresh) {
        $basePort = $PgPort
        while (-not (Test-PortFree $PgPort)) {
            $PgPort++
            if ($PgPort -gt $basePort + 20) { throw "Nenhuma porta livre entre $basePort e $($basePort + 20) para o banco" }
        }
        Write-Step "Inicializando banco em $PgData (porta $PgPort)"
        $dbPassword = New-DbPassword
        $pwFile = Join-Path ([IO.Path]::GetTempPath()) ("qa-pw-{0}.tmp" -f [guid]::NewGuid())
        Set-ContentRetry -Path $pwFile -Value $dbPassword -NoNewline -Encoding ascii
        try {
            # Mesmo desenho do docker-compose: `queryastra` e o superusuario do cluster.
            Invoke-Native (Join-Path $PgBin 'initdb.exe') @(
                '-D', $PgData, '-U', 'queryastra', "--pwfile=$pwFile",
                '-E', 'UTF8', '--locale-provider=icu', '--icu-locale=en-US', '--locale=C',
                '--auth=scram-sha-256')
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
    } else {
        Write-Step 'Atualizacao: banco e .env existentes preservados'
        $url = Get-EnvValue 'DATABASE_URL'
        if ($url -notmatch '^postgresql\+asyncpg://([^:]+):([^@]+)@([^:/]+):(\d+)/(\w+)$') { throw 'DATABASE_URL do .env em formato inesperado' }
        $dbPassword = $Matches[2]; $PgPort = [int]$Matches[4]
        $dataMajor = (Get-Content (Join-Path $PgData 'PG_VERSION') -TotalCount 1).Trim()
        $binMajor = ((& (Join-Path $PgBin 'postgres.exe') --version) -replace '^postgres \(PostgreSQL\) (\d+).*', '$1')
        if ($dataMajor -ne $binMajor) {
            throw "O banco existente e PostgreSQL $dataMajor e o Setup traz o $binMajor. Atualizacao de versao principal nao e automatica (exige pg_upgrade)."
        }
    }

    # -- Banco no ar -------------------------------------------------------------------------------
    $pgCtl = Join-Path $PgBin 'pg_ctl.exe'
    if ($NoServices) {
        Invoke-Native $pgCtl @('start', '-D', $PgData, '-w', '-t', '90', '-l', (Join-Path $LogDir 'postgres-start.log'))
    } else {
        if ($fresh) {
            # O servico do banco roda como NetworkService (padrao do instalador da EDB).
            Invoke-Native icacls.exe @($PgData, '/grant', '*S-1-5-20:(OI)(CI)F', '/T', '/Q')
        }
        if (-not (Get-Service $DbService -ErrorAction SilentlyContinue)) {
            Invoke-Native $pgCtl @('register', '-N', $DbService, '-U', 'NT AUTHORITY\NetworkService', '-D', $PgData, '-S', 'auto', '-w')
        }
        if ((Get-Service $DbService).Status -ne 'Running') { Start-Service $DbService }
    }

    $psql = Join-Path $PgBin 'psql.exe'
    $env:PGPASSWORD = $dbPassword
    try {
        # pg_isready-like: espera aceitar conexao
        $ok = $false
        for ($i = 0; $i -lt 30 -and -not $ok; $i++) {
            & $psql -h localhost -p $PgPort -U queryastra -d postgres -X -q -t -A -c 'SELECT 1' 2>$null | Out-Null
            if ($LASTEXITCODE -eq 0) { $ok = $true } else { Start-Sleep -Seconds 2 }
        }
        if (-not $ok) { throw 'Banco nao aceitou conexao em 60 s' }

        if ($fresh) {
            Invoke-Native $psql @('-h', 'localhost', '-p', "$PgPort", '-U', 'queryastra', '-d', 'postgres', '-X', '-v', 'ON_ERROR_STOP=1', '-c', 'CREATE DATABASE queryastra')
            Invoke-Native $psql @('-h', 'localhost', '-p', "$PgPort", '-U', 'queryastra', '-d', 'queryastra', '-X', '-v', 'ON_ERROR_STOP=1', '-c', 'CREATE EXTENSION IF NOT EXISTS timescaledb')
        } else {
            # Versao nova do TimescaleDB: ALTER EXTENSION ... UPDATE precisa ser o 1o comando da sessao.
            Invoke-Native $psql @('-h', 'localhost', '-p', "$PgPort", '-U', 'queryastra', '-d', 'queryastra', '-X', '-v', 'ON_ERROR_STOP=1', '-c', 'ALTER EXTENSION timescaledb UPDATE')
        }
    } finally { Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue }

    # -- .env ---------------------------------------------------------------------------------------
    if ($fresh) {
        $adminPassword = 'admin'
        if ($AdminSecretFile -and (Test-Path $AdminSecretFile)) {
            $adminPassword = (Get-Content $AdminSecretFile -Raw -Encoding UTF8).TrimEnd("`r", "`n")
        }
        if ($adminPassword.Length -lt 8) { throw 'Senha do admin ausente ou com menos de 8 caracteres.' }
        Write-Step "Gravando $EnvFile"
        # Flags de worker = as de producao (Docs/rules/03-worker-configuration.md) + docker-compose.
        Set-ContentRetry -Path $EnvFile -Encoding utf8 -Value @"
DATABASE_URL=postgresql+asyncpg://queryastra:$dbPassword@localhost:$PgPort/queryastra
CREDENTIAL_ENCRYPTION_KEY=$(New-FernetKey)
JWT_SECRET_KEY=$(New-HexSecret 32)
ADMIN_USERNAME=admin
ADMIN_PASSWORD=$(ConvertTo-DotenvQuoted $adminPassword)
ENVIRONMENT=production
LOG_LEVEL=INFO
POLLING_SUPERVISOR_ENABLED=true
ALERTING_WORKER_ENABLED=true
PLAN_HISTORY_SUPERVISOR_ENABLED=true
DEADLOCK_SUPERVISOR_ENABLED=true
REPORT_WORKER_ENABLED=true
PROBLEM_EVENTS_RETENTION_WORKER_ENABLED=true
"@
    }
    # Chaves do instalador (idempotente: tambem completa um .env de versao anterior do Setup).
    if (-not (Get-EnvValue 'INSTALL_MODE')) { Set-EnvValue 'INSTALL_MODE' 'setup' }
    if (-not (Get-EnvValue 'UPDATE_CHECK_ENABLED')) { Set-EnvValue 'UPDATE_CHECK_ENABLED' 'true' }
    if (-not (Get-EnvValue 'QUERYASTRA_HTTP_PORT')) { Set-EnvValue 'QUERYASTRA_HTTP_PORT' "$HttpPort" }
    $HttpPort = [int](Get-EnvValue 'QUERYASTRA_HTTP_PORT')
    # CORS so importa para quem acessa o backend direto; pelo proxy tudo e mesma origem.
    if (-not (Get-EnvValue 'CORS_ORIGINS')) { Set-EnvValue 'CORS_ORIGINS' '["http://localhost"]' }

    if (-not $NoServices) {
        # .env legivel so por SYSTEM, Administradores e LocalService (conta do backend).
        Invoke-Native icacls.exe @($ConfigDir, '/inheritance:r', '/grant:r',
            '*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F', '*S-1-5-19:(OI)(CI)RX', '/Q')
        Invoke-Native icacls.exe @($LogDir, '/grant', '*S-1-5-19:(OI)(CI)M', '/Q')
        Invoke-Native icacls.exe @($CaddyDir, '/grant', '*S-1-5-19:(OI)(CI)M', '/Q')
    }

    # -- Caddyfile (so se nao existir: preserva ajustes do administrador) ---------------------------
    if (-not (Test-Path $Caddyfile)) {
        Set-ContentRetry -Path $Caddyfile -Encoding ascii -Value @"
# Proxy reverso do QueryAstra (gerado pelo instalador). Um servico so, uma porta so:
#   /api/*  -> backend  (REST e WebSocket /api/v1/ws/live)
#   demais  -> frontend
{
	admin off
	auto_https off
}

:$HttpPort {
	handle /api/* {
		reverse_proxy 127.0.0.1:$BackendPort
	}
	handle {
		reverse_proxy 127.0.0.1:$FrontendPort
	}
}
"@
    }

    # -- Migrations ------------------------------------------------------------------------------------
    Write-Step 'Aplicando migrations'
    Push-Location $ConfigDir   # o backend le o .env do diretorio de trabalho
    try { Invoke-Native $Backend @('migrate') } finally { Pop-Location }

    # -- Backend, frontend e proxy ----------------------------------------------------------------------
    $pidFile = Join-Path $RunDir 'pids.json'
    $pids = @{}
    function Start-QaProcess([string]$name, [string]$exe, [string[]]$arguments, [string]$workDir, [hashtable]$envVars) {
        foreach ($k in $envVars.Keys) { [Environment]::SetEnvironmentVariable($k, $envVars[$k], 'Process') }
        $p = Start-Process -FilePath $exe -ArgumentList $arguments -WorkingDirectory $workDir -WindowStyle Hidden -PassThru `
            -RedirectStandardOutput (Join-Path $LogDir "$name.out.log") -RedirectStandardError (Join-Path $LogDir "$name.err.log")
        foreach ($k in $envVars.Keys) { [Environment]::SetEnvironmentVariable($k, $null, 'Process') }
        $script:pids[$name] = $p.Id
        Set-ContentRetry -Path $pidFile -Value ($script:pids | ConvertTo-Json) -Encoding ascii
    }

    if ($NoServices) {
        Write-Step 'Subindo backend, frontend e proxy como processos'
        Start-QaProcess 'backend' $Backend @('--host', '127.0.0.1', '--port', "$BackendPort") $ConfigDir @{}
        Start-QaProcess 'frontend' $Node @('server.js') (Join-Path $AppDir 'frontend') @{
            NODE_ENV = 'production'; PORT = "$FrontendPort"; HOSTNAME = '127.0.0.1'; NEXT_TELEMETRY_DISABLED = '1' }
        Start-QaProcess 'proxy' $CaddyExe @('run', '--config', $Caddyfile, '--adapter', 'caddyfile') $CaddyDir @{
            XDG_DATA_HOME = (Join-Path $CaddyDir 'data'); XDG_CONFIG_HOME = (Join-Path $CaddyDir 'config') }
    } else {
        Write-Step 'Registrando servicos do Windows'
        foreach ($svc in 'QueryAstraBackend', 'QueryAstraFrontend', 'QueryAstraProxy') {
            $wrapper = Join-Path $SvcDir "$svc.exe"
            if (Get-Service $svc -ErrorAction SilentlyContinue) { Invoke-Native $wrapper @('refresh') }
            else { Invoke-Native $wrapper @('install') }
            Invoke-Native sc.exe @('config', $svc, 'obj=', 'NT AUTHORITY\LocalService')
        }
        foreach ($svc in 'QueryAstraBackend', 'QueryAstraFrontend', 'QueryAstraProxy') {
            if ((Get-Service $svc).Status -ne 'Running') { Start-Service $svc }
        }

        Write-Step "Liberando a porta TCP $HttpPort no firewall do Windows"
        Get-NetFirewallRule -Group $FirewallGroup -ErrorAction SilentlyContinue | Remove-NetFirewallRule
        New-NetFirewallRule -DisplayName "QueryAstra (HTTP $HttpPort)" -Group $FirewallGroup -Direction Inbound `
            -Action Allow -Protocol TCP -LocalPort $HttpPort -Profile Any | Out-Null
    }

    # -- Verificacao de ponta a ponta -----------------------------------------------------------------------
    Write-Step 'Verificando backend'
    if (-not (Wait-Http "http://127.0.0.1:$BackendPort/api/v1/health" 120)) { throw 'Backend nao respondeu em 120 s' }
    Write-Step 'Verificando frontend'
    if (-not (Wait-Http "http://127.0.0.1:$FrontendPort/" 90)) { throw 'Frontend nao respondeu em 90 s' }
    Write-Step "Verificando proxy (porta $HttpPort)"
    if (-not (Wait-Http "http://127.0.0.1:$HttpPort/api/v1/health" 60)) { throw "Proxy nao encaminhou /api para o backend (porta $HttpPort)" }
    if (-not (Wait-Http "http://127.0.0.1:$HttpPort/" 60)) { throw "Proxy nao encaminhou / para o frontend (porta $HttpPort)" }

    if ($fresh) {
        Write-Step 'Verificando login do administrador'
        $body = @{ username = 'admin'; password = $adminPassword } | ConvertTo-Json
        $resp = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$HttpPort/api/v1/auth/login" -ContentType 'application/json' -Body $body -TimeoutSec 30
        if (-not $resp.access_token) { throw 'Login do admin nao devolveu token' }
        # So agora, com o admin criado e a senha confirmada, a senha sai do .env.
        Remove-EnvKey 'ADMIN_PASSWORD'
    }

    # -- Enderecos de acesso -----------------------------------------------------------------------------------
    $suffix = if ($HttpPort -eq 80) { '' } else { ":$HttpPort" }
    $hostName = $env:COMPUTERNAME
    try { $fqdn = [Net.Dns]::GetHostEntry('').HostName; if ($fqdn) { $hostName = $fqdn } } catch { }
    $urls = @("http://$hostName$suffix/")
    $ips = Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue |
        Where-Object { $_.IPAddress -notlike '127.*' -and $_.IPAddress -notlike '169.254.*' } |
        Select-Object -ExpandProperty IPAddress -Unique
    foreach ($ip in $ips) { $urls += "http://$ip$suffix/" }
    Set-ContentRetry -Path (Join-Path $ConfigDir 'access-urls.txt') -Value $urls -Encoding utf8
    Write-Step ("QueryAstra no ar em {0:N0} s. Enderecos: {1}" -f $sw.Elapsed.TotalSeconds, ($urls -join '  '))
    exit 0
} catch {
    Write-Host "[configure] ERRO: $($_.Exception.Message)"
    Write-Host $_.ScriptStackTrace
    Show-LogTails
    exit 1
} finally {
    Stop-Transcript | Out-Null
}
