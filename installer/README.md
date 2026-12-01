# Instalador Windows completo — ESBOÇO

Gera um único `QueryAstra-Setup-<versão>.exe` que instala **tudo** numa máquina Windows sem
Docker: banco de persistência (PostgreSQL 16 + TimescaleDB), backend e frontend, rodando como
serviços do Windows. Hoje o `.exe` do [build.yml](../.github/workflows/build.yml) é só o
backend PyInstaller e depende de um TimescaleDB já existente.

> Status: esboço, **nunca executado de ponta a ponta**. Scripts com sintaxe validada; ver
> "Pendências" antes de publicar no site.

## O que é instalado

| Onde | O quê |
|---|---|
| `C:\Program Files\QueryAstra\backend\queryastra.exe` | Backend (PyInstaller) |
| `...\frontend\` + `...\node\node.exe` | Frontend Next.js `standalone` + runtime Node |
| `...\pgsql\` | PostgreSQL 16 (zip da EDB, sem pgAdmin) com as DLLs do TimescaleDB copiadas para dentro |
| `...\services\` | WinSW: `QueryAstraBackend.exe/.xml`, `QueryAstraFrontend.exe/.xml` |
| `%ProgramData%\QueryAstra\pgdata` | Cluster do banco |
| `%ProgramData%\QueryAstra\config\.env` | Configuração e segredos (ACL: SYSTEM, Administradores, LocalService) |
| `%ProgramData%\QueryAstra\logs` | Logs dos serviços e da instalação (`install-*.log`) |

| Serviço Windows | Conta | Porta | Depende de |
|---|---|---|---|
| `QueryAstraDB` (pg_ctl register) | NetworkService | 5433 (próxima livre se ocupada) | — |
| `QueryAstraBackend` | LocalService | 127.0.0.1:8124 | QueryAstraDB |
| `QueryAstraFrontend` | LocalService | 127.0.0.1:3001 | QueryAstraBackend |

Porta do banco: 5433, e não 5432, para não colidir com um PostgreSQL que o cliente já tenha
(comum em quem monitora PostgreSQL). Backend/frontend usam as portas fixas do projeto.

## Fluxo do setup

1. Assistente pede a senha do `admin` (só em instalação nova; mínimo 8, diferente de `admin`).
2. Atualização: para os 3 serviços antes de copiar os binários.
3. Copia o payload para `Program Files\QueryAstra`.
4. `scripts\configure.ps1` (oculto, log em `logs\install-*.log`):
   - instala o VC++ runtime se faltar;
   - **instalação nova**: `initdb` (superusuário `queryastra`, senha aleatória, scram-sha-256),
     `postgresql.conf` com `shared_preload_libraries=timescaledb`, `listen_addresses=localhost`,
     telemetria do Timescale desligada; registra `QueryAstraDB`; `CREATE DATABASE` +
     `CREATE EXTENSION timescaledb`; gera `CREDENTIAL_ENCRYPTION_KEY` (Fernet) e `JWT_SECRET_KEY`
     em PowerShell puro e grava o `.env`;
   - **atualização**: preserva banco e `.env`;
   - `queryastra.exe migrate` (novo subcomando do [_entry.py](../_entry.py): espera o banco e
     roda `alembic upgrade head` com os arquivos embutidos no executável);
   - registra (ou `refresh`) os serviços WinSW, sobe tudo e espera `/health` e a porta 3001.
5. Atalho "QueryAstra" no menu Iniciar abre `http://localhost:3001`.

Desinstalar remove os serviços e os binários; os dados em `%ProgramData%\QueryAstra` só são
apagados se o usuário responder "Sim" (padrão "Não"), para permitir reinstalar sem perder o
histórico nem as chaves que decifram as senhas das instâncias.

## Build

Pré-requisitos: Inno Setup 6, uv, Node 22, checkout do `queryastra-frontend`.

```powershell
powershell.exe -ExecutionPolicy Bypass -File installer\build-installer.ps1 -FrontendDir ..\queryastra-frontend
```

Saída: `installer\output\QueryAstra-Setup-<versão>.exe` (versão lida de `APP_VERSION`).
Componentes de terceiros fixados em [versions.psd1](versions.psd1), baixados em
`installer\.cache` e conferidos por SHA256. No CI: [installer.yml](../.github/workflows/installer.yml)
(só `workflow_dispatch` por enquanto; precisa do secret `FRONTEND_REPO_TOKEN`).

## Pendências (antes de publicar)

1. **Licença do TimescaleDB** — as migrations usam continuous aggregates, refresh policies e
   retention policies, que são da edição Community (Timescale License, TSL), não da Apache 2.
   A TSL permite uso gratuito mas restringe redistribuição/oferta como serviço; **validar com o
   jurídico** se embutir as DLLs TSL num produto comercial vendido é permitido.
2. **Build Windows do TimescaleDB** — confirmar que a versão escolhida ainda publica o zip
   Windows para PG 16 e preencher versões/SHA256 em `versions.psd1`.
3. **Teste de ponta a ponta** numa VM Windows 10/11 e Windows Server limpa: instalação nova,
   atualização sobre versão anterior, desinstalação com e sem dados, porta 5433 ocupada.
4. **PyInstaller** — confirmar que o `.exe` gerado contém todo o pacote `app` (agora importado
   explicitamente) e que as migrations, carregadas como arquivo, conseguem importar `app.*`.
5. **Auto-update** — o [update_checker](../app/workers/update_checker.py) troca o `.exe` no lugar;
   com o serviço como LocalService em Program Files isso falha. O `.env` instalado vem com
   `UPDATE_CHECK_ENABLED=false`; o updater precisa baixar o `QueryAstra-Setup-*.exe` da Release
   e rodá-lo com `/VERYSILENT` (o setup já trata atualização preservando dados).
6. **Acesso de outras máquinas** — tudo escuta só em localhost e `NEXT_PUBLIC_API_BASE_URL` é
   embutido no build como `http://localhost:8124`. Para servidor compartilhado: fazer o Next
   reencaminhar `/api` e o WebSocket ao backend (mesma origem), abrir só a 3001 e regra de firewall.
7. **Assinatura de código** — sem certificado o SmartScreen bloqueia o setup baixado do site
   (`SignTool` comentado no `.iss`).
8. **Upgrade de major do PostgreSQL** (16 → 17) não é tratado: exigiria `pg_upgrade` no setup.
9. Senha do admin continua no `.env` (o seed só cria o usuário se não existir) — avaliar limpar
   após o primeiro start sem disparar o aviso de senha padrão em `app/main.py`.
10. Substituir o `queryastra-windows-x64.exe` avulso do `build.yml` e o link do site pelo setup.
