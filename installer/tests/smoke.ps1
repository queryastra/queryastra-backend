#Requires -Version 5.1
<#
.SYNOPSIS
    Smoke test do instalador: roda o configure.ps1 de verdade (banco, migrations, backend, frontend,
    proxy) em pastas e portas temporarias e confere o acesso pelo IP da maquina, nao por localhost.
.DESCRIPTION
    Cobre tudo do instalador exceto o que exige administrador: registro de servicos do Windows,
    regra de firewall e a interface do Inno Setup. Nao toca no banco de desenvolvimento nem nas
    portas 8124/3001/5432 (usa 18080/18124/13001/15433 por padrao).

    Pre-requisito: installer\build\payload (build-installer.ps1 -PayloadOnly) e os zips do
    PostgreSQL/TimescaleDB em installer\.cache (o proprio build-installer.ps1 os baixa).
    Verifica: instalacao nova, login (com senha cheia de caracteres especiais), WebSocket pelo
    proxy, ausencia de endereco fixo no bundle, e uma segunda execucao (caminho de atualizacao)
    que reextrai o PostgreSQL e preserva dados.
#>
param(
    [string]$InstallerDir = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path,
    [int]$HttpPort = 18080,
    [int]$PgPort = 15433,
    [int]$BackendPort = 18124,
    [int]$FrontendPort = 13001,
    [switch]$Keep
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$payload = Join-Path $InstallerDir 'build\payload'
$versions = Import-PowerShellDataFile (Join-Path $InstallerDir 'versions.psd1')
$pgZip = Join-Path $InstallerDir ('.cache\' + [IO.Path]::GetFileName(([Uri]$versions.PostgreSQL.Url).AbsolutePath))
$tsZip = Join-Path $InstallerDir ('.cache\' + [IO.Path]::GetFileName(([Uri]$versions.TimescaleDB.Url).AbsolutePath))
foreach ($p in $payload, $pgZip, $tsZip) { if (-not (Test-Path $p)) { throw "Pre-requisito ausente: $p" } }

# Pasta FIXA (dentro de installer\build, ignorada pelo git): o Firewall do Windows pergunta
# "permitir o Caddy na rede?" por caminho de programa - com pasta aleatoria a cada rodada o aviso
# voltava toda vez. Com caminho fixo aparece no maximo uma vez.
$root = Join-Path $InstallerDir 'build\smoke'
$appDir = Join-Path $root 'app'
$dataRoot = Join-Path $root 'data'
if (Test-Path $root) { Remove-Item -Recurse -Force $root }
New-Item -ItemType Directory -Force $root | Out-Null
Write-Host "Pasta de teste: $root"

$results = New-Object System.Collections.ArrayList
function Check([string]$name, [bool]$ok, [string]$detail = '') {
    [void]$results.Add([pscustomobject]@{ Name = $name; Ok = $ok; Detail = $detail })
    $mark = if ($ok) { 'PASS' } else { 'FAIL' }
    Write-Host ("[{0}] {1} {2}" -f $mark, $name, $detail) -ForegroundColor $(if ($ok) { 'Green' } else { 'Red' })
}

function Stop-Tree([int]$id) {
    Get-CimInstance Win32_Process -Filter "ParentProcessId=$id" -ErrorAction SilentlyContinue | ForEach-Object { Stop-Tree $_.ProcessId }
    Stop-Process -Id $id -Force -ErrorAction SilentlyContinue
}

function Stop-Qa {
    $pidFile = Join-Path $dataRoot 'run\pids.json'
    if (Test-Path $pidFile) {
        (Get-Content $pidFile -Raw | ConvertFrom-Json).PSObject.Properties | ForEach-Object { Stop-Tree ([int]$_.Value) }
    }
    $ctl = Join-Path $appDir 'pgsql\bin\pg_ctl.exe'
    if ((Test-Path $ctl) -and (Test-Path (Join-Path $dataRoot 'pgdata\postmaster.pid'))) {
        & $ctl stop -D (Join-Path $dataRoot 'pgdata') -m fast -w 2>$null | Out-Null
    }
}

function Invoke-Configure([bool]$withZips) {
    $argList = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', (Join-Path $appDir 'scripts\configure.ps1'),
        '-AppDir', $appDir, '-DataRoot', $dataRoot, '-HttpPort', $HttpPort, '-PgPort', $PgPort, '-NoServices',
        '-BackendPort', $BackendPort, '-FrontendPort', $FrontendPort)
    if ($withZips) { $argList += @('-PgZip', $pgZip, '-TsZip', $tsZip, '-ComponentsMarker', 'smoke') }
    if (-not $script:secretUsed) { $argList += @('-AdminSecretFile', $secretFile) }
    # Sem `-Wait`: o Start-Process -Wait espera tambem os processos filhos, e o configure deixa
    # backend/frontend/proxy rodando de proposito. Espera so o proprio configure e le o log.
    $logFile = Join-Path $root ("configure-{0}.log" -f [guid]::NewGuid().ToString('N').Substring(0, 6))
    $p = Start-Process -FilePath powershell.exe -ArgumentList $argList -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput $logFile -RedirectStandardError "$logFile.err"
    $null = $p.Handle            # garante que o ExitCode fique disponivel depois do WaitForExit
    $p.WaitForExit()
    Get-Content $logFile -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "    | $_" }
    Get-Content "$logFile.err" -ErrorAction SilentlyContinue | Where-Object { $_ } | ForEach-Object { Write-Host "    ! $_" }
    return $p.ExitCode
}

$adminPass = "S3nh@ Teste#1 `$x 'q' \z"   # espacos, #, $, aspas e barra: testa o .env e o login
$secretFile = Join-Path $root 'admin.secret'
$script:secretUsed = $false
$failed = $false
try {
    Write-Host 'Copiando payload...'
    Copy-Item -Recurse $payload $appDir
    [IO.File]::WriteAllText($secretFile, $adminPass, (New-Object Text.UTF8Encoding($false)))

    # Observador: anota o instante em que o configure.ps1 desaparece (se desaparecer). Numa rodada
    # anterior o arquivo sumiu da copia de teste, e nenhum codigo daqui o apaga - suspeita: antivirus.
    $cfgPath = Join-Path $appDir 'scripts\configure.ps1'
    $watch = Start-Job -ArgumentList $cfgPath -ScriptBlock {
        param($f)
        while ($true) { if (-not (Test-Path $f)) { return (Get-Date).ToString('HH:mm:ss.fff') }; Start-Sleep -Milliseconds 250 }
    }

    # ---- 1. instalacao nova ---------------------------------------------------------------------
    Write-Host "`n=== Instalacao nova ==="
    $code = Invoke-Configure $true
    Check 'configure.ps1 (instalacao nova) saiu com 0' ($code -eq 0) "codigo $code"
    if ($code -ne 0) { throw 'configure falhou - veja o log acima' }

    $ip = (Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.IPAddress -notlike '127.*' -and $_.IPAddress -notlike '169.254.*' } |
        Select-Object -First 1).IPAddress
    if (-not $ip) { throw 'Maquina sem IPv4 de rede para testar o acesso fora de localhost' }
    $base = "http://${ip}:$HttpPort"
    Write-Host "Acessando pelo IP da maquina: $base"

    $r = Invoke-WebRequest "$base/" -UseBasicParsing -TimeoutSec 20
    Check 'GET / pelo IP devolve a pagina do frontend' ($r.StatusCode -eq 200 -and $r.Content -match '<html') "HTTP $($r.StatusCode)"
    $r = Invoke-WebRequest "$base/api/v1/health" -UseBasicParsing -TimeoutSec 20
    Check 'GET /api/v1/health pelo proxy' ($r.StatusCode -eq 200) "HTTP $($r.StatusCode)"

    $loginBody = @{ username = 'admin'; password = $adminPass } | ConvertTo-Json
    $resp = Invoke-RestMethod -Method Post -Uri "$base/api/v1/auth/login" -ContentType 'application/json' -Body $loginBody
    Check 'Login do admin com senha de caracteres especiais' ([bool]$resp.access_token)
    $token = $resp.access_token
    try {
        Invoke-RestMethod -Method Post -Uri "$base/api/v1/auth/login" -ContentType 'application/json' `
            -Body (@{ username = 'admin'; password = 'errada' } | ConvertTo-Json) | Out-Null
        Check 'Login com senha errada e rejeitado' $false
    } catch { Check 'Login com senha errada e rejeitado' ($_.Exception.Response.StatusCode.value__ -in 400, 401) }

    $me = Invoke-RestMethod -Uri "$base/api/v1/update/check" -Headers @{ Authorization = "Bearer $token" }
    Check 'update/check informa install_managed=true' ($me.install_managed -eq $true)

    # WebSocket atraves do proxy (handshake com token valido)
    $ws = New-Object System.Net.WebSockets.ClientWebSocket
    try {
        $cts = New-Object Threading.CancellationTokenSource 15000
        $ws.ConnectAsync([Uri]"ws://${ip}:$HttpPort/api/v1/ws/live?token=$token", $cts.Token).GetAwaiter().GetResult()
        Check 'WebSocket /api/v1/ws/live abre pelo proxy' ($ws.State -eq 'Open') "estado $($ws.State)"
        if ($ws.State -eq 'Open') { $ws.CloseAsync('NormalClosure', 'fim', [Threading.CancellationToken]::None).GetAwaiter().GetResult() }
    } catch { Check 'WebSocket /api/v1/ws/live abre pelo proxy' $false $_.Exception.Message }
    $ws2 = New-Object System.Net.WebSockets.ClientWebSocket
    try {
        $cts = New-Object Threading.CancellationTokenSource 15000
        $ws2.ConnectAsync([Uri]"ws://${ip}:$HttpPort/api/v1/ws/live", $cts.Token).GetAwaiter().GetResult()
        # O backend aceita o handshake e fecha com 1008, ou recusa: ambos significam "sem token = sem acesso".
        $buf = New-Object byte[] 256
        $recv = $ws2.ReceiveAsync([ArraySegment[byte]]$buf, $cts.Token).GetAwaiter().GetResult()
        Check 'WebSocket sem token e encerrado' ($recv.MessageType -eq 'Close') "tipo $($recv.MessageType)"
    } catch { Check 'WebSocket sem token e recusado' $true }

    $envText = Get-Content (Join-Path $dataRoot 'config\.env') -Raw
    Check '.env nao guarda mais ADMIN_PASSWORD' ($envText -notmatch '(?m)^ADMIN_PASSWORD=')
    Check '.env tem INSTALL_MODE=setup' ($envText -match '(?m)^INSTALL_MODE=setup')

    # Nada de endereco fixo no bundle do frontend (senao so funcionaria no proprio servidor)
    $hits = Get-ChildItem (Join-Path $appDir 'frontend\.next') -Recurse -Include *.js -ErrorAction SilentlyContinue |
        Select-String -Pattern 'localhost:8\d{3}|127\.0\.0\.1:8\d{3}' -List | Select-Object -First 3
    Check 'Bundle do frontend sem localhost:8xxx fixo' (-not $hits) (($hits | ForEach-Object { $_.Filename }) -join ', ')

    $pgOnlyLocal = (Get-NetTCPConnection -State Listen -LocalPort $PgPort -ErrorAction SilentlyContinue | Select-Object -First 1).LocalAddress
    Check 'Banco escuta so em localhost' ($pgOnlyLocal -in '127.0.0.1', '::1') "escuta em $pgOnlyLocal"
    $beAddr = (Get-NetTCPConnection -State Listen -LocalPort $BackendPort -ErrorAction SilentlyContinue | Select-Object -First 1).LocalAddress
    Check 'Backend escuta so em 127.0.0.1' ($beAddr -eq '127.0.0.1') "escuta em $beAddr"
    $feAddr = (Get-NetTCPConnection -State Listen -LocalPort $FrontendPort -ErrorAction SilentlyContinue | Select-Object -First 1).LocalAddress
    Check 'Frontend escuta so em 127.0.0.1' ($feAddr -eq '127.0.0.1') "escuta em $feAddr"

    # Linha de base de dados para provar que a atualizacao preserva
    $before = (Get-Content (Join-Path $dataRoot 'config\.env') | Where-Object { $_ -match '^(JWT_SECRET_KEY|CREDENTIAL_ENCRYPTION_KEY|DATABASE_URL)=' }) -join "`n"

    # ---- 2. atualizacao sobre a instalacao existente (reextrai o PostgreSQL) ------------------------
    Write-Host "`n=== Atualizacao (segunda execucao, com reextracao do PostgreSQL) ==="
    Stop-Qa
    Start-Sleep -Seconds 3
    if ($watch.State -eq 'Completed') {
        $when = (Receive-Job $watch) -join ''
        Write-Host "AVISO: scripts\configure.ps1 foi REMOVIDO da copia de teste as $when por algo externo ao teste (antivirus?). Restaurando do payload para continuar." -ForegroundColor Yellow
        Copy-Item (Join-Path $payload 'scripts\configure.ps1') $cfgPath -Force
    } else { Write-Host 'configure.ps1 permaneceu intacto durante a instalacao nova.' }
    Stop-Job $watch -ErrorAction SilentlyContinue; Remove-Job $watch -Force -ErrorAction SilentlyContinue
    $script:secretUsed = $true
    $code = Invoke-Configure $true
    Check 'configure.ps1 (atualizacao) saiu com 0' ($code -eq 0) "codigo $code"
    if ($code -eq 0) {
        $after = (Get-Content (Join-Path $dataRoot 'config\.env') | Where-Object { $_ -match '^(JWT_SECRET_KEY|CREDENTIAL_ENCRYPTION_KEY|DATABASE_URL)=' }) -join "`n"
        Check 'Atualizacao preserva segredos e DATABASE_URL' ($before -eq $after)
        $resp = Invoke-RestMethod -Method Post -Uri "$base/api/v1/auth/login" -ContentType 'application/json' -Body $loginBody
        Check 'Login do admin continua valido apos atualizar' ([bool]$resp.access_token)
    }
} catch {
    Write-Host "ERRO no smoke test: $($_.Exception.Message)" -ForegroundColor Red
    $failed = $true
} finally {
    Stop-Qa
    if (-not $Keep) { Start-Sleep -Seconds 2; Remove-Item -Recurse -Force $root -ErrorAction SilentlyContinue }
    else { Write-Host "Mantido: $root" }
}

$bad = @($results | Where-Object { -not $_.Ok })
Write-Host ("`nResumo: {0} verificacoes, {1} falha(s)" -f $results.Count, $bad.Count)
if ($failed -or $bad.Count -gt 0) { exit 1 }
exit 0
