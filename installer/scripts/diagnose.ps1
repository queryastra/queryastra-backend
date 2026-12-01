#Requires -Version 5.1
<#
.SYNOPSIS
    Coleta o diagnostico do QueryAstra num unico arquivo para enviar ao suporte/desenvolvimento.
.DESCRIPTION
    Nao altera nada. Junta: versao do Windows, estado dos servicos, portas, regra de firewall,
    respostas HTTP locais, configuracao (.env com segredos mascarados) e o fim de cada log.
    Saida: QueryAstra-diagnostico-<data>.txt na area de trabalho do usuario que executou.
#>
param(
    [string]$DataRoot = (Join-Path $env:ProgramData 'QueryAstra'),
    [string]$OutFile = (Join-Path ([Environment]::GetFolderPath('Desktop')) ("QueryAstra-diagnostico-{0:yyyyMMdd-HHmmss}.txt" -f (Get-Date)))
)

$ErrorActionPreference = 'Continue'
$sb = New-Object Text.StringBuilder
function Add-Section($title) { [void]$sb.AppendLine(); [void]$sb.AppendLine("===== $title =====") }
function Add-Line($text) { [void]$sb.AppendLine("$text") }

Add-Section 'Sistema'
$os = Get-CimInstance Win32_OperatingSystem
Add-Line "$($os.Caption) $($os.Version) | $($env:COMPUTERNAME) | $(Get-Date -Format s)"
Add-Line "Administrador: $(([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator))"

Add-Section 'Servicos'
foreach ($s in 'QueryAstraDB', 'QueryAstraBackend', 'QueryAstraFrontend', 'QueryAstraProxy') {
    $svc = Get-Service $s -ErrorAction SilentlyContinue
    if ($svc) { Add-Line ("{0,-20} {1} ({2})" -f $s, $svc.Status, $svc.StartType) } else { Add-Line ("{0,-20} NAO INSTALADO" -f $s) }
}

Add-Section 'Portas em escuta (80/8080/3001/8124/5433 e a porta HTTP configurada)'
$envFile = Join-Path $DataRoot 'config\.env'
$httpPort = 80
if (Test-Path $envFile) {
    $l = Get-Content $envFile | Where-Object { $_ -match '^QUERYASTRA_HTTP_PORT=(\d+)' } | Select-Object -First 1
    if ($l -match '=(\d+)') { $httpPort = [int]$Matches[1] }
}
$ports = @($httpPort, 80, 8080, 3001, 8124, 5433) | Select-Object -Unique
Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue | Where-Object { $ports -contains $_.LocalPort } |
    Sort-Object LocalPort | ForEach-Object {
        $p = Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue
        Add-Line ("{0}:{1}  pid {2} {3}" -f $_.LocalAddress, $_.LocalPort, $_.OwningProcess, $p.ProcessName)
    }

Add-Section 'Firewall'
$rules = Get-NetFirewallRule -Group 'QueryAstra' -ErrorAction SilentlyContinue
if ($rules) { $rules | ForEach-Object { Add-Line ("{0} | habilitada={1} | perfil={2}" -f $_.DisplayName, $_.Enabled, $_.Profile) } }
else { Add-Line 'Nenhuma regra do grupo QueryAstra encontrada.' }
Add-Line ('Perfil da rede: ' + ((Get-NetConnectionProfile -ErrorAction SilentlyContinue | ForEach-Object { "$($_.Name)=$($_.NetworkCategory)" }) -join '; '))

Add-Section 'Respostas HTTP locais'
foreach ($u in "http://127.0.0.1:$httpPort/", "http://127.0.0.1:$httpPort/api/v1/health", 'http://127.0.0.1:8124/api/v1/health', 'http://127.0.0.1:3001/') {
    try { $r = Invoke-WebRequest -Uri $u -UseBasicParsing -TimeoutSec 8; Add-Line "$u -> $($r.StatusCode)" }
    catch { Add-Line "$u -> FALHOU: $($_.Exception.Message)" }
}

Add-Section 'Enderecos IPv4'
Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue | Where-Object { $_.IPAddress -notlike '127.*' } |
    ForEach-Object { Add-Line "$($_.IPAddress) ($($_.InterfaceAlias))" }

Add-Section '.env (segredos mascarados)'
if (Test-Path $envFile) {
    Get-Content $envFile | ForEach-Object {
        if ($_ -match '^(CREDENTIAL_ENCRYPTION_KEY|JWT_SECRET_KEY|ADMIN_PASSWORD)=') { "$($Matches[1])=********" }
        elseif ($_ -match '^(DATABASE_URL=postgresql\+asyncpg://[^:]+:)[^@]+(@.*)$') { "$($Matches[1])********$($Matches[2])" }
        else { $_ }
    } | ForEach-Object { Add-Line $_ }
} else { Add-Line "Nao encontrado: $envFile" }

Add-Section 'Caddyfile'
$cf = Join-Path $DataRoot 'config\Caddyfile'
if (Test-Path $cf) { Get-Content $cf | ForEach-Object { Add-Line $_ } } else { Add-Line "Nao encontrado: $cf" }

Add-Section 'Logs (ultimas 60 linhas de cada)'
$logDir = Join-Path $DataRoot 'logs'
if (Test-Path $logDir) {
    Get-ChildItem $logDir -File | Sort-Object LastWriteTime -Descending | Select-Object -First 12 | ForEach-Object {
        Add-Line ''; Add-Line ">>> $($_.Name) ($($_.Length) bytes, $($_.LastWriteTime))"
        Get-Content $_.FullName -Tail 60 -ErrorAction SilentlyContinue | ForEach-Object { Add-Line $_ }
    }
}
$pgLogDir = Join-Path $DataRoot 'pgdata\log'
if (Test-Path $pgLogDir) {
    Get-ChildItem $pgLogDir -File | Sort-Object LastWriteTime | Select-Object -Last 1 | ForEach-Object {
        Add-Line ''; Add-Line ">>> postgresql: $($_.Name)"
        Get-Content $_.FullName -Tail 60 -ErrorAction SilentlyContinue | ForEach-Object { Add-Line $_ }
    }
}

Set-Content -Path $OutFile -Value $sb.ToString() -Encoding utf8
Write-Host "Diagnostico gravado em: $OutFile"
