; Instalador Windows completo do QueryAstra (Inno Setup 6.2+).
; Gerado por build-installer.ps1, que passa /DAppVersion, /DPayloadDir e URL/SHA256 do PostgreSQL
; e do TimescaleDB (/DPg*, /DTs*).
;
; Instala em {app} (Program Files\QueryAstra):
;   backend\queryastra.exe   backend PyInstaller         (servico QueryAstraBackend, 127.0.0.1:8124)
;   frontend\ + node\        Next.js standalone + Node   (servico QueryAstraFrontend, 127.0.0.1:3001)
;   caddy\caddy.exe          proxy reverso               (servico QueryAstraProxy, 0.0.0.0:<porta HTTP>)
;   pgsql\                   PostgreSQL 16 + TimescaleDB, BAIXADOS por este Setup durante a instalacao
;                            (servico QueryAstraDB, localhost:5433)
;   services\ scripts\       WinSW e scripts de configuracao
; Dados em %ProgramData%\QueryAstra (pgdata, config\.env, config\Caddyfile, logs) - preservados na
; desinstalacao salvo se o usuario pedir o contrario.
;
; Parametros de linha de comando (instalacao silenciosa):
;   /HTTPPORT=80   /ADMINPASS=<senha, minimo 8>   (so em instalacao nova; atualizacao nao pede nada)

#ifndef AppVersion
  #define AppVersion "0.0.0-dev"
#endif
#ifndef PayloadDir
  #define PayloadDir "build\payload"
#endif
#ifndef PgUrl
  #error "Defina /DPgVersion /DPgUrl /DPgSha256 /DTsVersion /DTsUrl /DTsSha256 (use build-installer.ps1)"
#endif

#define AppName "QueryAstra"

[Setup]
; AppId fixo: e o que faz a proxima versao reconhecer a instalacao existente (nunca trocar).
AppId={{6F4B2C1E-9A3D-4E7B-8C51-2D0A9F3E7B64}
AppName={#AppName}
AppVersion={#AppVersion}
AppPublisher=QueryAstra
AppPublisherURL=https://queryastra.com
DefaultDirName={autopf}\{#AppName}
DefaultGroupName={#AppName}
DisableProgramGroupPage=yes
PrivilegesRequired=admin
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
MinVersion=10.0
OutputBaseFilename=QueryAstra-Setup-{#AppVersion}
Compression=lzma2/max
SolidCompression=yes
WizardStyle=modern
SetupLogging=yes
CloseApplications=no
RestartApplications=no
UninstallDisplayName={#AppName} {#AppVersion}
; Sem certificado de assinatura: o Windows mostra o alerta do SmartScreen na primeira execucao
; ("Mais informacoes" > "Executar assim mesmo"). Ver README.md.

[Languages]
Name: "ptbr"; MessagesFile: "compiler:Languages\BrazilianPortuguese.isl"

[Files]
Source: "{#PayloadDir}\*"; DestDir: "{app}"; Flags: recursesubdirs createallsubdirs ignoreversion

[Icons]
Name: "{group}\{#AppName}"; Filename: "{app}\QueryAstra.url"
Name: "{group}\Diagnostico do {#AppName}"; Filename: "{sys}\WindowsPowerShell\v1.0\powershell.exe"; \
  Parameters: "-NoProfile -ExecutionPolicy Bypass -Command ""& '{app}\scripts\diagnose.ps1'; Read-Host 'Pressione Enter para fechar'"""
Name: "{group}\Logs do {#AppName}"; Filename: "{commonappdata}\QueryAstra\logs"
Name: "{autodesktop}\{#AppName}"; Filename: "{app}\QueryAstra.url"; Tasks: desktopicon

[Tasks]
Name: "desktopicon"; Description: "{cm:CreateDesktopIcon}"; GroupDescription: "{cm:AdditionalIcons}"

[Run]
Filename: "{code:LocalUrl}"; Description: "Abrir o QueryAstra no navegador"; Flags: postinstall shellexec nowait skipifsilent; Check: ConfigureSucceeded

[UninstallDelete]
Type: files; Name: "{app}\QueryAstra.url"
Type: dirifempty; Name: "{app}"

[Code]
const
  ComponentsMarker = 'pg={#PgVersion};ts={#TsVersion}';

var
  PortPage: TInputQueryWizardPage;
  AdminPage: TInputQueryWizardPage;
  DownloadPage: TDownloadWizardPage;
  PgZipPath, TsZipPath: String;
  ConfigureOk: Boolean;
  ConfigureRan: Boolean;

function DataDir(): String;
begin
  Result := ExpandConstant('{commonappdata}\QueryAstra');
end;

function PowerShellExe(): String;
begin
  Result := ExpandConstant('{sys}\WindowsPowerShell\v1.0\powershell.exe');
end;

function IsUpgrade(): Boolean;
begin
  // Atualizacao = ja existe .env E cluster do banco (mesma regra do configure.ps1).
  Result := FileExists(DataDir() + '\config\.env') and FileExists(DataDir() + '\pgdata\PG_VERSION');
end;

function ConfigureSucceeded(): Boolean;
begin
  Result := ConfigureOk;
end;

{ Porta HTTP em uso: a escolhida no assistente, a do .env (atualizacao) ou 80. }
function CurrentHttpPort(): String;
var
  Lines: TArrayOfString;
  I: Integer;
begin
  Result := '80';
  if IsUpgrade() then
  begin
    if LoadStringsFromFile(DataDir() + '\config\.env', Lines) then
      for I := 0 to GetArrayLength(Lines) - 1 do
        if Pos('QUERYASTRA_HTTP_PORT=', Lines[I]) = 1 then
          Result := Trim(Copy(Lines[I], Length('QUERYASTRA_HTTP_PORT=') + 1, 10));
  end
  else if PortPage <> nil then
    Result := Trim(PortPage.Values[0]);
end;

function LocalUrl(Param: String): String;
begin
  if CurrentHttpPort() = '80' then
    Result := 'http://localhost/'
  else
    Result := 'http://localhost:' + CurrentHttpPort() + '/';
end;

function PortInUse(Port: Integer): Boolean;
var
  Code: Integer;
begin
  Result := False;
  if Exec(PowerShellExe(), '-NoProfile -ExecutionPolicy Bypass -Command "if (Get-NetTCPConnection -LocalPort ' +
          IntToStr(Port) + ' -State Listen -ErrorAction SilentlyContinue) { exit 1 } else { exit 0 }"',
          '', SW_HIDE, ewWaitUntilTerminated, Code) then
    Result := (Code <> 0);
end;

function ValidatePort(var Msg: String): Boolean;
var
  P: Integer;
begin
  Result := False;
  P := StrToIntDef(Trim(PortPage.Values[0]), 0);
  if (P < 1) or (P > 65535) then
    Msg := 'Informe uma porta entre 1 e 65535.'
  else if (P = 8124) or (P = 3001) or ((P >= 5433) and (P <= 5453)) then
    Msg := 'A porta ' + IntToStr(P) + ' e usada internamente pelo QueryAstra (backend/frontend/banco). Escolha outra.'
  else if PortInUse(P) then
    Msg := 'A porta ' + IntToStr(P) + ' ja esta em uso neste servidor (IIS, outro servidor web...). ' +
           'Escolha outra porta (ex.: 8080) ou libere esta.'
  else
    Result := True;
end;

function ValidatePassword(var Msg: String): Boolean;
begin
  Result := False;
  if Length(AdminPage.Values[0]) < 8 then
    Msg := 'A senha precisa ter pelo menos 8 caracteres.'
  else if AdminPage.Values[0] <> AdminPage.Values[1] then
    Msg := 'As senhas nao conferem.'
  else if Lowercase(AdminPage.Values[0]) = 'admin' then
    Msg := 'Escolha uma senha diferente de "admin".'
  else
    Result := True;
end;

function OnDownloadProgress(const Url, FileName: String; const Progress, ProgressMax: Int64): Boolean;
begin
  Result := True;
end;

procedure InitializeWizard();
begin
  PortPage := CreateInputQueryPage(wpSelectDir,
    'Acesso pela rede',
    'Em qual porta as pessoas da rede vao abrir o QueryAstra no navegador?',
    'O instalador abre essa porta (TCP) no firewall do Windows. Na porta 80 o endereco e apenas ' +
    'http://nome-do-servidor; em outra porta, http://nome-do-servidor:porta.');
  PortPage.Add('Porta HTTP:', False);
  PortPage.Values[0] := ExpandConstant('{param:HTTPPORT|80}');

  AdminPage := CreateInputQueryPage(PortPage.ID,
    'Usuario administrador',
    'Defina a senha do usuario "admin" do QueryAstra.',
    'A senha precisa ter pelo menos 8 caracteres. Ela fica gravada apenas neste servidor.');
  AdminPage.Add('Senha:', True);
  AdminPage.Add('Confirme a senha:', True);
  AdminPage.Values[0] := ExpandConstant('{param:ADMINPASS|}');
  AdminPage.Values[1] := AdminPage.Values[0];

  DownloadPage := CreateDownloadPage(SetupMessage(msgWizardPreparing), SetupMessage(msgPreparingDesc),
                                     @OnDownloadProgress);
end;

function ShouldSkipPage(PageID: Integer): Boolean;
begin
  // Na atualizacao porta, banco e admin ja existem - as paginas nao se aplicam.
  Result := ((PageID = PortPage.ID) or (PageID = AdminPage.ID)) and IsUpgrade();
end;

function NextButtonClick(CurPageID: Integer): Boolean;
var
  Msg: String;
begin
  Result := True;
  if CurPageID = PortPage.ID then
  begin
    Result := ValidatePort(Msg);
    if not Result then MsgBox(Msg, mbError, MB_OK);
  end
  else if CurPageID = AdminPage.ID then
  begin
    Result := ValidatePassword(Msg);
    if not Result then MsgBox(Msg, mbError, MB_OK);
  end;
end;

function NeedsComponentDownload(): Boolean;
var
  Current: AnsiString;
begin
  Result := True;
  if LoadStringFromFile(ExpandConstant('{app}\pgsql\.components'), Current) then
    Result := (Trim(String(Current)) <> ComponentsMarker)
  else
    Result := True;
  if not FileExists(ExpandConstant('{app}\pgsql\bin\postgres.exe')) then
    Result := True;
end;

procedure StopServiceIfPresent(const Name: String);
var
  Code: Integer;
begin
  Exec(ExpandConstant('{sys}\net.exe'), 'stop ' + Name + ' /y', '', SW_HIDE, ewWaitUntilTerminated, Code);
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
var
  Msg: String;
begin
  Result := '';

  // Validacao tambem aqui: na instalacao silenciosa as paginas do assistente nao rodam.
  if not IsUpgrade() then
  begin
    if not ValidatePort(Msg) then begin Result := Msg; Exit; end;
    if not ValidatePassword(Msg) then
    begin
      Result := Msg + ' (instalacao silenciosa: use /ADMINPASS=<senha>)';
      Exit;
    end;
  end;

  PgZipPath := '';
  TsZipPath := '';
  if NeedsComponentDownload() then
  begin
    DownloadPage.Clear;
    DownloadPage.Add('{#PgUrl}', 'postgresql.zip', '{#PgSha256}');
    DownloadPage.Add('{#TsUrl}', 'timescaledb.zip', '{#TsSha256}');
    DownloadPage.Show;
    try
      try
        DownloadPage.Download;  // confere o SHA256 de cada arquivo; falha se divergir
        PgZipPath := ExpandConstant('{tmp}\postgresql.zip');
        TsZipPath := ExpandConstant('{tmp}\timescaledb.zip');
      except
        if DownloadPage.AbortedByUser then
          Result := 'Download cancelado.'
        else
          Result := 'Nao foi possivel baixar o PostgreSQL {#PgVersion} e o TimescaleDB {#TsVersion} ' +
                    '(sao baixados dos sites oficiais durante a instalacao).' + #13#10 +
                    'Verifique a conexao com a internet e o acesso a get.enterprisedb.com e ' +
                    'github.com deste servidor, e execute o instalador novamente.' + #13#10#13#10 +
                    'Detalhe: ' + GetExceptionMessage;
      end;
    finally
      DownloadPage.Hide;
    end;
  end;
  if Result <> '' then Exit;   // download falhou: aborta com o sistema atual ainda no ar

  // Os binarios (queryastra.exe, node.exe, caddy.exe, DLLs do PostgreSQL) estao em uso pelos
  // servicos: parar antes de sobrescrever (so depois do download, para uma falha de rede numa
  // atualizacao nao derrubar o sistema). O configure.ps1 sobe tudo de novo.
  StopServiceIfPresent('QueryAstraProxy');
  StopServiceIfPresent('QueryAstraFrontend');
  StopServiceIfPresent('QueryAstraBackend');
  StopServiceIfPresent('QueryAstraDB');
end;

procedure RunConfigure();
var
  SecretFile, Params: String;
  Code: Integer;
  Secret: TArrayOfString;
begin
  Params := '-NoProfile -ExecutionPolicy Bypass -File "' + ExpandConstant('{app}\scripts\configure.ps1') +
            '" -AppDir "' + ExpandConstant('{app}') + '" -HttpPort ' + CurrentHttpPort();
  if PgZipPath <> '' then
    Params := Params + ' -PgZip "' + PgZipPath + '" -TsZip "' + TsZipPath + '" -ComponentsMarker "' + ComponentsMarker + '"';
  if not IsUpgrade() then
  begin
    // Senha via arquivo em {tmp} (apagado pelo configure.ps1) em vez de linha de comando, que
    // fica visivel na lista de processos.
    SecretFile := ExpandConstant('{tmp}\admin.secret');
    SetArrayLength(Secret, 1);
    Secret[0] := AdminPage.Values[0];
    SaveStringsToUTF8File(SecretFile, Secret, False);
    Params := Params + ' -AdminSecretFile "' + SecretFile + '"';
  end;

  WizardForm.StatusLabel.Caption :=
    'Instalando banco de dados, servicos e firewall (pode levar alguns minutos)...';
  ConfigureRan := True;
  ConfigureOk := Exec(PowerShellExe(), Params, '', SW_HIDE, ewWaitUntilTerminated, Code) and (Code = 0);
  DeleteFile(ExpandConstant('{tmp}\admin.secret'));
  if not ConfigureOk then
    MsgBox('A configuracao do QueryAstra falhou.' + #13#10 + #13#10 +
           'Veja o log em ' + DataDir() + '\logs (arquivo install-*.log).' + #13#10 +
           'Depois de corrigir a causa, execute o instalador novamente: ele retoma de onde parou ' +
           'sem perder dados.', mbError, MB_OK);
end;

procedure CurStepChanged(CurStep: TSetupStep);
begin
  if CurStep = ssPostInstall then
  begin
    // Atalho com a porta escolhida (o .url e gerado aqui porque a porta e dinamica).
    SaveStringToFile(ExpandConstant('{app}\QueryAstra.url'),
      '[InternetShortcut]' + #13#10 + 'URL=' + LocalUrl('') + #13#10, False);
    RunConfigure();
  end;
end;

procedure CurPageChanged(CurPageID: Integer);
var
  Urls: TArrayOfString;
  Text: String;
  I: Integer;
begin
  if (CurPageID = wpFinished) and ConfigureRan and ConfigureOk then
  begin
    if LoadStringsFromFile(DataDir() + '\config\access-urls.txt', Urls) then
    begin
      Text := '';
      for I := 0 to GetArrayLength(Urls) - 1 do
        if Trim(Urls[I]) <> '' then Text := Text + #13#10 + '    ' + Trim(Urls[I]);
      WizardForm.FinishedLabel.Caption :=
        'O QueryAstra foi instalado e esta no ar.' + #13#10 + #13#10 +
        'Qualquer pessoa da rede abre pelo navegador em um destes enderecos:' + Text + #13#10 + #13#10 +
        'Usuario: admin  (a senha e a que voce definiu na instalacao).';
    end;
  end;
end;

procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);
var
  Params: String;
  Code: Integer;
begin
  if CurUninstallStep = usUninstall then
  begin
    Params := '-NoProfile -ExecutionPolicy Bypass -File "' + ExpandConstant('{app}\scripts\uninstall.ps1') +
              '" -AppDir "' + ExpandConstant('{app}') + '"';
    if MsgBox('Remover tambem os dados do QueryAstra (historico coletado, instancias cadastradas, ' +
              'chaves de criptografia e logs)?' + #13#10#13#10 +
              'Essa remocao NAO pode ser desfeita. Escolha "Nao" para manter os dados e ' +
              'reaproveita-los numa reinstalacao.', mbConfirmation, MB_YESNO or MB_DEFBUTTON2) = IDYES then
      Params := Params + ' -RemoveData';
    Exec(PowerShellExe(), Params, '', SW_HIDE, ewWaitUntilTerminated, Code);
  end;
end;
