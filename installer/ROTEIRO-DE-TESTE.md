# Roteiro de teste do instalador (máquina Windows limpa + 1 outro computador/celular da rede)

Tempo: ~30 min. Marque cada item. **Se algo falhar, pare, rode o atalho "Diagnóstico do QueryAstra"
(menu Iniciar) e guarde o arquivo gerado na área de trabalho + o `install-*.log` de
`C:\ProgramData\QueryAstra\logs`.** Esses dois arquivos bastam para diagnosticar.

## Antes

- Máquina de teste: Windows 10/11 ou Server 2016+, **sem** QueryAstra instalado, com internet
  (a instalação baixa ~370 MB: PostgreSQL e TimescaleDB). Se houver antivírus além do Defender,
  anote qual é: ele pode interferir (ver README, "Limitações conhecidas").
  Uma VM serve. Anote o nome e o IP dela (`ipconfig`).
- Um segundo dispositivo na mesma rede (outro PC, notebook ou celular no mesmo Wi-Fi/rede).
- O arquivo `QueryAstra-Setup-<versão>.exe` (saída de `build-installer.ps1` ou da Release).

## 1. Instalação nova

1. Executar o Setup. Se aparecer "O Windows protegeu o computador" → **Mais informações → Executar
   assim mesmo** (esperado: o Setup não é assinado).
2. Informar a porta (deixe **80**; se der "porta em uso", teste também o aviso trocando para 8080).
3. Informar a senha do admin: testar que recusa < 8 caracteres, senhas diferentes e `admin`.
   Use uma senha com espaço e símbolos (ex.: `Teste #1 forte`).
4. Aguardar o download (barra de progresso) e a configuração (alguns minutos).
5. Última tela mostra "no ar" e a lista de endereços. [ ] apareceu  [ ] o navegador abriu o login

## 2. No próprio servidor

- [ ] `services.msc`: `QueryAstraDB`, `QueryAstraBackend`, `QueryAstraFrontend`, `QueryAstraProxy`
  estão **Em execução**, tipo **Automático**.
- [ ] Login em `http://localhost/` com `admin` e a senha definida.
- [ ] Telas navegam (Instâncias, Alertas...) sem erro de conexão.
- [ ] `C:\ProgramData\QueryAstra\config\.env` **não** contém `ADMIN_PASSWORD`.

## 3. De outro computador/celular da rede (o teste que importa)

- [ ] Abrir `http://NOME-DO-SERVIDOR/` e depois `http://IP-DO-SERVIDOR/` → tela de login.
- [ ] Login com `admin`. Navegar por 3-4 telas.
- [ ] Atualização ao vivo funcionando (sino de notificações não mostra erro; é o WebSocket).
- [ ] Se **não abrir**: no servidor, `Get-NetFirewallRule -Group QueryAstra` deve listar a regra;
  confira também se a rede do servidor não é isolada (VLAN/Wi-Fi de convidados).

## 4. Cadastrar uma instância e coletar

- [ ] Cadastrar um SQL Server ou PostgreSQL de teste e ver a coleta começar (gráficos/valores
  aparecem em 1-2 minutos).

## 5. Reinício do servidor

- [ ] Reiniciar a máquina. Após ~2 min, sem logar nada: o outro computador abre o sistema
  (os serviços sobem sozinhos, na ordem banco → backend → frontend → proxy).

## 6. Atualização (rodar o mesmo Setup de novo)

1. Anote um dado visível (ex.: a instância cadastrada).
2. Executar de novo o mesmo Setup (**não pede porta nem senha**).
- [ ] Termina "no ar"; instância cadastrada e histórico continuam; login com a mesma senha.
- [ ] Tente também `/VERYSILENT` (prompt de administrador): `.\QueryAstra-Setup-x.y.z.exe /VERYSILENT`.

## 7. Desinstalação

1. Aplicativos → QueryAstra → Desinstalar → responder **Não** a "remover dados".
- [ ] Serviços sumiram; a regra de firewall some (`Get-NetFirewallRule -Group QueryAstra` vazio);
  `C:\ProgramData\QueryAstra` continua.
2. Instalar de novo o Setup (agora deve **retomar** os dados: não pede senha).
- [ ] Instância cadastrada de antes continua lá.
3. Desinstalar novamente respondendo **Sim** → `C:\ProgramData\QueryAstra` removida.

## 8. Cenários de falha (opcional, 10 min)

- [ ] Desconectar a internet e iniciar o Setup numa máquina limpa: deve **parar com mensagem clara**
  sobre o download, sem deixar nada instalado pela metade.
- [ ] Deixar outro serviço na porta 80 (ex.: IIS): o Setup deve recusar a porta e pedir outra.

## O que me mandar

Para cada item que não passou: o `.txt` do Diagnóstico + o `install-*.log` + o número do passo.
