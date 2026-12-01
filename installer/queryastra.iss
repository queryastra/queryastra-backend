; Instalador Windows completo do QueryAstra (Inno Setup 6).
; Gerado por build-installer.ps1, que passa /DAppVersion=x.y.z e /DPayloadDir=<payload montado>.
;
; Instala em {app} (Program Files\QueryAstra):
;   backend\queryastra.exe   backend PyInstaller
;   frontend\                Next.js standalone (server.js) + node\node.exe
;   pgsql\                   PostgreSQL 16 com TimescaleDB embutido
;   services\                WinSW (QueryAstraBackend / QueryAstraFrontend)
;   scripts\                 configure.ps1 / uninstall.ps1
; Dados em %ProgramData%\QueryAstra (pgdata, config\.env, logs) - preservados na desinstalacao
; salvo se o usuario pedir o contrario.

#ifndef AppVersion
  #define AppVersion "0.0.0-dev"
#endif
#ifndef PayloadDir
  #define PayloadDir "build\payload"
#endif

#define AppName "QueryAstra"
#define AppUrl "http://localhost:3001"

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
Compression=lzma2/ultra64
SolidCompression=yes
WizardStyle=modern
SetupLogging=yes
CloseApplications=no
UninstallDisplayName={#AppName} {#AppVersion}
; Assinatura de codigo (evita o alerta do SmartScreen) - configurar quando houver certificado:
; SignTool=signtool sign /fd sha256 /tr http://timestamp.digicert.com /td sha256 /f "$qcert.pfx$q" $f

[Languages]
Name: "ptbr"; MessagesFile: "compiler:Languages\BrazilianPortuguese.isl"
Name: "en"; MessagesFile: "compiler:Default.isl"

[Files]
Source: "{#PayloadDir}\*"; DestDir: "{app}"; Flags: recursesubdirs createallsubdirs ignoreversion

[INI]
Filename: "{app}\QueryAstra.url"; Section: "InternetShortcut"; Key: "URL"; String: "{#AppUrl}"

[Icons]
Name: "{group}\{#AppName}"; Filename: "{app}\QueryAstra.url"
Name: "{group}\Logs do {#AppName}"; Filename: "{commonappdata}\QueryAstra\logs"
Name: "{autodesktop}\{#AppName}"; Filename: "{app}\QueryAstra.url"; Tasks: desktopicon

[Tasks]
Name: "desktopicon"; Description: "{cm:CreateDesktopIcon}"; GroupDescription: "{cm:AdditionalIcons}"

[Run]
Filename: "{#AppUrl}"; Description: "Abrir o QueryAstra no navegador"; Flags: postinstall shellexec nowait skipifsilent

[UninstallDelete]
Type: files; Name: "{app}\QueryAstra.url"

[Code]
var
  AdminPage: TInputQueryWizardPage;
  ConfigureFailed: Boolean;

function DataDir(): String;
begin
  Result := ExpandConstant('{commonappdata}\QueryAstra');
end;

function IsUpgrade(): Boolean;
begin
  Result := FileExists(DataDir() + '\config\.env');
end;

procedure InitializeWizard();
begin
  AdminPage := CreateInputQueryPage(wpSelectDir,
    'Usuario administrador',
    'Defina a senha do usuario "admin" do QueryAstra.',
    'A senha precisa ter pelo menos 8 caracteres. Ela fica gravada apenas nesta maquina.');
  AdminPage.Add('Senha:', True);
  AdminPage.Add('Confirme a senha:', True);
end;

function ShouldSkipPage(PageID: Integer): Boolean;
begin
  // Na atualizacao o admin ja existe no banco - a pagina nao se aplica.
  Result := (PageID = AdminPage.ID) and IsUpgrade();
end;

function NextButtonClick(CurPageID: Integer): Boolean;
begin
  Result := True;
  if CurPageID = AdminPage.ID then
  begin
    if Length(AdminPage.Values[0]) < 8 then
    begin
      MsgBox('A senha precisa ter pelo menos 8 caracteres.', mbError, MB_OK);
      Result := False;
    end
    else if AdminPage.Values[0] <> AdminPage.Values[1] then
    begin
      MsgBox('As senhas nao conferem.', mbError, MB_OK);
      Result := False;
    end
    else if Lowercase(AdminPage.Values[0]) = 'admin' then
    begin
      MsgBox('Escolha uma senha diferente de "admin".', mbError, MB_OK);
      Result := False;
    end;
  end;
end;

procedure StopServiceIfPresent(const Name: String);
var
  Code: Integer;
begin
  Exec(ExpandConstant('{sys}\net.exe'), 'stop ' + Name, '', SW_HIDE, ewWaitUntilTerminated, Code);
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
begin
  // Atualizacao: os binarios (queryastra.exe, node.exe, DLLs do PostgreSQL) estao em uso pelos
  // servicos - parar antes de sobrescrever. O configure.ps1 sobe tudo de novo.
  StopServiceIfPresent('QueryAstraFrontend');
  StopServiceIfPresent('QueryAstraBackend');
  StopServiceIfPresent('QueryAstraDB');
  Result := '';
end;

function PowerShellExe(): String;
begin
  Result := ExpandConstant('{sys}\WindowsPowerShell\v1.0\powershell.exe');
end;

procedure RunConfigure();
var
  SecretFile, Params: String;
  Code: Integer;
begin
  Params := '-NoProfile -ExecutionPolicy Bypass -File "' + ExpandConstant('{app}\scripts\configure.ps1') +
            '" -AppDir "' + ExpandConstant('{app}') + '"';
  if not IsUpgrade() then
  begin
    // Senha via arquivo em {tmp} (apagado pelo configure.ps1 e pelo proprio Setup ao terminar)
    // em vez de linha de comando, que fica visivel na lista de processos.
    SecretFile := ExpandConstant('{tmp}\admin.secret');
    SaveStringToFile(SecretFile, AdminPage.Values[0], False);
    Params := Params + ' -AdminSecretFile "' + SecretFile + '"';
  end;

  WizardForm.StatusLabel.Caption := 'Configurando banco de dados e servicos (pode levar alguns minutos)...';
  if not Exec(PowerShellExe(), Params, '', SW_HIDE, ewWaitUntilTerminated, Code) or (Code <> 0) then
  begin
    ConfigureFailed := True;
    MsgBox('A configuracao do QueryAstra falhou.' + #13#10 +
           'Veja o log em ' + DataDir() + '\logs (install-*.log).', mbError, MB_OK);
  end;
end;

procedure CurStepChanged(CurStep: TSetupStep);
begin
  if CurStep = ssPostInstall then
    RunConfigure();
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
