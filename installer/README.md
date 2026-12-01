# Instalador Windows do QueryAstra

Um único `QueryAstra-Setup-<versão>.exe` instala **tudo** num servidor Windows, sem Docker:
banco (PostgreSQL 16 + TimescaleDB), backend, frontend e um proxy que publica o sistema na rede.
Depois da instalação, qualquer pessoa da rede abre o QueryAstra pelo navegador em
`http://nome-do-servidor` (ou `http://IP`).

Roteiro para validar numa máquina de teste: [ROTEIRO-DE-TESTE.md](ROTEIRO-DE-TESTE.md).

## Requisitos do servidor

- Windows 10/11 ou Windows Server 2016+ (x64), conta de administrador.
- **Internet durante a instalação**, com acesso a `get.enterprisedb.com` e `github.com`: o Setup
  baixa o PostgreSQL 16.16 (~360 MB) e o TimescaleDB 2.32.1 (~9 MB), confere o SHA256 de cada um e
  só então instala. (O TimescaleDB 2.32.1 exige PostgreSQL 16.16 ou superior: a DLL não carrega no
  16.13. Ao trocar uma das versões em `versions.psd1`, rode o smoke test.) Depois de instalado, o QueryAstra não precisa de internet para funcionar.
- ~2 GB livres em disco + espaço para o histórico coletado.
- Uma porta TCP livre para o acesso web (padrão 80).

## O que é instalado

| Serviço Windows | O que é | Escuta em | Conta |
|---|---|---|---|
| `QueryAstraDB` | PostgreSQL 16 + TimescaleDB, instância própria | `localhost:5433` | NetworkService |
| `QueryAstraBackend` | API e coletores (`queryastra.exe`) | `127.0.0.1:8124` | LocalService |
| `QueryAstraFrontend` | Interface (Next.js no `node.exe` embutido) | `127.0.0.1:3001` | LocalService |
| `QueryAstraProxy` | Caddy: **único componente exposto na rede** | `0.0.0.0:<porta HTTP>` | LocalService |

O proxy envia `/api/*` (inclui o WebSocket `/api/v1/ws/live`) ao backend e o resto ao frontend,
tudo na mesma origem — por isso o frontend do Setup é compilado **sem endereço fixo** de backend.
O banco é uma instância dedicada (não mexe em PostgreSQL que o servidor já tenha; usa 5433 e, se
ocupada, a próxima livre).

| Pasta | Conteúdo |
|---|---|
| `C:\Program Files\QueryAstra` | binários: `backend\`, `frontend\`, `node\`, `caddy\`, `pgsql\`, `services\`, `scripts\` |
| `%ProgramData%\QueryAstra\config\.env` | configuração e segredos (acesso só SYSTEM, Administradores e LocalService) |
| `%ProgramData%\QueryAstra\config\Caddyfile` | porta e rotas do proxy (preservado em atualizações) |
| `%ProgramData%\QueryAstra\pgdata` | dados do banco |
| `%ProgramData%\QueryAstra\logs` | logs dos serviços e `install-*.log` da instalação |

O instalador também cria a regra de firewall de entrada **TCP na porta HTTP, em todos os perfis de
rede** (grupo `QueryAstra`).

## Instalar

Interativo: executar o Setup como administrador. Ele pergunta a **porta HTTP** (testa se está
livre) e a **senha do `admin`** (mínimo 8 caracteres, diferente de `admin`), baixa o banco,
instala, sobe os serviços, confere tudo (backend, frontend, proxy, login do admin) e mostra na
última tela os endereços de acesso. Só então a senha do admin é removida do `.env`.

Silencioso (instalação nova):

```powershell
.\QueryAstra-Setup-0.2.5.exe /VERYSILENT /SUPPRESSMSGBOXES /HTTPPORT=80 /ADMINPASS=SenhaForte123
```

A linha de comando fica visível a outros processos; prefira o modo interativo em servidor
compartilhado.

**Aviso do Windows ("O Windows protegeu o computador")**: o Setup não é assinado digitalmente
(decisão: sem certificado de código). Clicar em **Mais informações → Executar assim mesmo**.
Assinar o Setup é só configurar o `SignTool` no `.iss` quando houver certificado.

## Atualizar

Rodar o Setup da versão nova sobre a instalação existente (interativo ou `/VERYSILENT`): ele para os
serviços, troca os binários, mantém banco, `.env`, `Caddyfile` e porta, atualiza a extensão
TimescaleDB e aplica as migrations. Não pede senha nem porta. O banner de atualização do próprio
QueryAstra (visível ao admin) aponta para o download do Setup novo — o serviço não consegue se
substituir sozinho (roda sem privilégio de administrador), por isso o passo final é rodar o Setup
no servidor.

Limite: atualização de **versão principal do PostgreSQL** (16 → 17) não é automática; o Setup
detecta e para com mensagem clara, sem alterar nada (exige `pg_upgrade`).

## Desinstalar

Painel de Controle → Aplicativos, ou o desinstalador na pasta de instalação. Remove serviços,
binários e regra de firewall. Pergunta se deve apagar também os **dados** (padrão: não); mantendo-os,
uma reinstalação reaproveita histórico, instâncias cadastradas e as chaves que decifram as senhas.

## Diagnóstico

Atalho **Diagnóstico do QueryAstra** (menu Iniciar): grava um `.txt` na área de trabalho com
serviços, portas, firewall, respostas HTTP, `.env` com segredos mascarados e o fim de cada log.
É o arquivo a mandar quando algo não funciona. O log completo da instalação fica em
`%ProgramData%\QueryAstra\logs\install-*.log`.

## Build

Pré-requisitos: Inno Setup 6.2+ (`ISCC.exe`), uv, Node 22, checkout do `queryastra-frontend`.

```powershell
powershell.exe -ExecutionPolicy Bypass -File installer\build-installer.ps1 -FrontendDir ..\queryastra-frontend
```

Saída: `installer\output\QueryAstra-Setup-<versão>.exe` (versão lida de `APP_VERSION`).
O frontend é compilado numa cópia limpa da pasta (sem `.env*`), para um `.env.local` de
desenvolvimento nunca embutir `localhost:8124`. Versões e SHA256 dos componentes ficam em
[versions.psd1](versions.psd1); o build falha se algum hash divergir.

CI: [installer.yml](../.github/workflows/installer.yml) — a cada tag `v*` gera o Setup e o anexa à
Release (o botão "baixar atualização" do banner procura o asset `*Setup*.exe`). Precisa do secret
`FRONTEND_REPO_TOKEN` (leitura do repositório do frontend).

### Smoke test (sem administrador)

```powershell
powershell.exe -ExecutionPolicy Bypass -File installer\build-installer.ps1 -FrontendDir ..\queryastra-frontend -PayloadOnly
powershell.exe -ExecutionPolicy Bypass -File installer\tests\smoke.ps1
```

Roda o `configure.ps1` de verdade (`-NoServices`: processos comuns, portas e pastas temporárias,
nada de serviço/firewall) e confere: instalação nova, acesso **pelo IP da máquina** (não
`localhost`), login com senha de caracteres especiais, WebSocket pelo proxy, bundle sem endereço
fixo, serviços escutando só em localhost, e uma segunda execução (caminho de atualização, com
reextração do PostgreSQL) que preserva dados. Não cobre o que exige administrador: registro dos
serviços, regra de firewall e a interface do Setup — esses passos estão no roteiro de teste.

## Licenças e origem dos componentes

| Componente | Licença | Como entra |
|---|---|---|
| PostgreSQL 16 (binários EDB) | PostgreSQL License | baixado na instalação, SHA256 conferido |
| TimescaleDB (build oficial Windows) | Apache 2.0 + Timescale License (TSL) | **baixado na instalação** do site oficial; o QueryAstra não o redistribui |
| Caddy | Apache 2.0 | embutido no Setup |
| WinSW | MIT | embutido no Setup |
| Node.js | MIT | embutido no Setup |
| Visual C++ Redistributable | Microsoft (redistribuível) | embutido, assinatura conferida no build |

As migrations usam recursos da edição Community do TimescaleDB (continuous aggregates, políticas
de retenção), cobertos pela TSL — uso gratuito pelo cliente; vale o jurídico revisar o termo ao
vender como serviço gerenciado.

## Limitações conhecidas

- **Sem TLS**: o acesso é HTTP puro (senhas de login trafegam em claro na rede). Adequado a rede
  interna/VPN. Para HTTPS, editar o `Caddyfile` (domínio + certificado) e reiniciar o serviço
  `QueryAstraProxy`; o Setup preserva esse arquivo nas atualizações.
- **IBM Db2** como banco monitorado não é garantido no Setup (o driver `ibm_db` depende de
  bibliotecas nativas do cliente Db2; mesma restrição do deploy nativo, ver DEPLOYMENT.md).
  Os demais engines (PostgreSQL, SQL Server, MySQL/MariaDB, Oracle, CockroachDB, Aurora, Redshift)
  não têm essa restrição.
- Auto-update de um clique não existe: o banner leva ao Setup novo, rodado no servidor.
- **Antivírus agressivo** (visto no 360 Total Security durante os testes): pode segurar por instantes
  arquivos recém-gravados (o `configure.ps1` tenta de novo por até 7 s) e apagar scripts depois da
  instalação (o Setup recopia tudo a cada instalação/atualização, então isso não afeta o
  funcionamento). Se um servidor de cliente bloquear a instalação, liberar a pasta
  `C:\Program Files\QueryAstra` e `%ProgramData%\QueryAstra` no antivírus.
- Não testado em Windows Server em produção: validado pelo smoke test (Windows 11) e pelo
  [roteiro de teste](ROTEIRO-DE-TESTE.md).
