#Requires -Version 5.1
<#
.SYNOPSIS
    Remove os servicos e a regra de firewall do QueryAstra (chamado pelo desinstalador, como admin).
.DESCRIPTION
    Por padrao preserva %ProgramData%\QueryAstra (banco coletado, .env com as chaves, logs):
    reinstalar depois reaproveita tudo. Com -RemoveData apaga os dados de forma definitiva.
#>
param(
    [Parameter(Mandatory)] [string]$AppDir,
    [string]$DataRoot = (Join-Path $env:ProgramData 'QueryAstra'),
    [switch]$RemoveData
)

$ErrorActionPreference = 'Continue'   # desinstalar o maximo possivel mesmo com falha parcial

foreach ($svc in 'QueryAstraProxy', 'QueryAstraFrontend', 'QueryAstraBackend') {
    if (Get-Service $svc -ErrorAction SilentlyContinue) {
        Stop-Service $svc -Force -ErrorAction SilentlyContinue
        & (Join-Path $AppDir "services\$svc.exe") uninstall
    }
}

if (Get-Service QueryAstraDB -ErrorAction SilentlyContinue) {
    Stop-Service QueryAstraDB -Force -ErrorAction SilentlyContinue
    & (Join-Path $AppDir 'pgsql\bin\pg_ctl.exe') unregister -N QueryAstraDB
}

Get-NetFirewallRule -Group 'QueryAstra' -ErrorAction SilentlyContinue | Remove-NetFirewallRule

# O PostgreSQL foi extraido pelo configure.ps1 (nao pelo Inno): o desinstalador do Inno nao o conhece.
$pgHome = Join-Path $AppDir 'pgsql'
if (Test-Path $pgHome) { Remove-Item -Recurse -Force $pgHome -ErrorAction SilentlyContinue }

# Logo apos parar o banco, antivirus/indexador podem segurar arquivos por instantes: tenta de novo.
if ($RemoveData) {
    for ($i = 0; $i -lt 6 -and (Test-Path $DataRoot); $i++) {
        Remove-Item -Recurse -Force $DataRoot -ErrorAction SilentlyContinue
        if (Test-Path $DataRoot) { Start-Sleep -Seconds 2 }
    }
}
exit 0
