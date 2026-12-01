# Componentes de terceiros do instalador Windows, com versao e SHA256 fixos.
#
# Embed  = $true  -> o build-installer.ps1 baixa e embute no Setup (arquivos pequenos).
# Embed  = $false -> o Setup baixa na maquina do cliente, durante a instalacao, e confere o
#                    SHA256 antes de usar (PostgreSQL e TimescaleDB: ~320 MB, e assim o QueryAstra
#                    nao redistribui o TimescaleDB, que tem licenca propria - ver README).
#
# PostgreSQL 16.16+ e exigido pelo TimescaleDB 2.32.1 (a DLL nao carrega no 16.13: erro 127).
# Para atualizar uma versao: trocar Url e Sha256 aqui e rodar o smoke test (installer\tests).
# Origem dos hashes (conferidos em 2026-12-01):
#   PostgreSQL  - calculado do download oficial (a EDB nao publica checksum do zip)
#   TimescaleDB - igual ao "digest" da release no GitHub
#   Node        - igual ao SHASUMS256.txt de nodejs.org
#   Caddy       - igual ao caddy_2.11.9_checksums.txt (SHA512) da release
#   WinSW       - igual ao "digest" da release no GitHub
@{
    PostgreSQL = @{
        Version = '16.16-1'
        Url     = 'https://get.enterprisedb.com/postgresql/postgresql-16.16-1-windows-x64-binaries.zip'
        Sha256  = '5C0D06F3D26A929ECB36DD931409F1E51A4181355794A259B90AAE8BFFC57A9F'
        Embed   = $false
    }
    TimescaleDB = @{
        Version = '2.32.1'
        Url     = 'https://github.com/timescale/timescaledb/releases/download/2.32.1/timescaledb-postgresql-16-windows-amd64.zip'
        Sha256  = 'AA662E6CE8062D37ECFEC9FC3785507DD160F3CB742D3107345C603051E57239'
        Embed   = $false
    }
    Node = @{
        Version = '22.23.5'
        Url     = 'https://nodejs.org/dist/v22.23.5/node-v22.23.5-win-x64.zip'
        Sha256  = '4A191082E9706866830379D577D2CC8A50C776FCD9436A8D061B063ED0D9A0E3'
        Embed   = $true
    }
    Caddy = @{
        Version = '2.11.9'
        Url     = 'https://github.com/caddyserver/caddy/releases/download/v2.11.9/caddy_2.11.9_windows_amd64.zip'
        Sha256  = 'AD93112D335EE687100C4C9F11BCED16CA590377976B7FE7883882B9E797E472'
        Embed   = $true
    }
    WinSW = @{
        Version = '2.14.2'
        Url     = 'https://github.com/winsw/winsw/releases/download/v2.14.2/WinSW-x64.exe'
        Sha256  = '77BC980A0AD882ADA588D7682AD4281FCDF4A540E6DD599E35D3A28D1F622448'
        Embed   = $true
    }
    VCRedist = @{
        # URL "evergreen" da Microsoft (o conteudo muda a cada atualizacao): sem hash fixo; a
        # integridade e conferida pela assinatura Authenticode da Microsoft no build.
        Version = '14.x'
        Url     = 'https://aka.ms/vs/17/release/vc_redist.x64.exe'
        Sha256  = ''
        Embed   = $true
    }
}
