# Componentes de terceiros embutidos no instalador Windows.
# Toda versao fica fixa aqui; o build-installer.ps1 baixa, confere o SHA256 e monta o payload.
# ESBOCO: as versoes/URLs abaixo precisam ser confirmadas e os Sha256 preenchidos antes do
# primeiro build (o script recusa um hash vazio, exceto com -AllowMissingHash em teste local).
@{
    PostgreSQL = @{
        # Binarios "zip" da EDB (sem o instalador grafico). Major 16 = mesma da imagem Docker
        # timescale/timescaledb:latest-pg16 usada no docker-compose.yml.
        Version = '16.11-1'
        Url     = 'https://get.enterprisedb.com/postgresql/postgresql-16.11-1-windows-x64-binaries.zip'
        Sha256  = ''
    }
    TimescaleDB = @{
        # Build oficial para Windows (DLLs + .control/.sql). CONFIRMAR que a versao escolhida
        # ainda publica asset Windows para PG 16 antes de fixar.
        Version = '2.17.2'
        Url     = 'https://github.com/timescale/timescaledb/releases/download/2.17.2/timescaledb-postgresql-16-windows-amd64.zip'
        Sha256  = ''
    }
    Node = @{
        # Runtime do frontend (Next.js `output: standalone` roda com `node server.js`).
        Version = '22.21.0'
        Url     = 'https://nodejs.org/dist/v22.21.0/node-v22.21.0-win-x64.zip'
        Sha256  = ''
    }
    WinSW = @{
        # Wrapper que transforma o queryastra.exe e o node.exe em servicos do Windows (MIT).
        Version = '2.12.0'
        Url     = 'https://github.com/winsw/winsw/releases/download/v2.12.0/WinSW-x64.exe'
        Sha256  = ''
    }
    VCRedist = @{
        # Runtime do Visual C++ exigido pelo PostgreSQL da EDB.
        Version = '14.x'
        Url     = 'https://aka.ms/vs/17/release/vc_redist.x64.exe'
        Sha256  = ''   # URL "evergreen": o hash muda a cada atualizacao da Microsoft
    }
}
