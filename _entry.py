"""PyInstaller entry point — wraps uvicorn programmatically so the frozen executable works.

Subcomandos (usados pelo instalador Windows, ver `installer/README.md`):

    queryastra.exe --version              imprime a versao e sai
    queryastra.exe migrate                aguarda o banco e aplica `alembic upgrade head`
    queryastra.exe [--host H] [--port P]  sobe o servidor (default 127.0.0.1:8124)

A configuracao vem do `.env` do diretorio de trabalho (`SettingsConfigDict(env_file=".env")`);
o servico do Windows define o diretorio de trabalho como `%ProgramData%\\QueryAstra\\config`.
"""

import multiprocessing
import os
import sys
import time

import uvicorn

# Os imports de `app.*` ficam dentro das funcoes (o PyInstaller os enxerga do mesmo jeito) para
# `--version` e `migrate` nao carregarem a aplicacao inteira nem validarem configuracao de runtime.

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8124


def _bundle_dir() -> str:
    """Diretorio onde o PyInstaller extraiu os `datas` (alembic.ini, migrations/)."""
    return getattr(sys, "_MEIPASS", os.path.dirname(os.path.abspath(__file__)))


def _wait_for_db(attempts: int = 30, delay: float = 2.0) -> None:
    import asyncio

    import sqlalchemy as sa
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.core.config import get_settings

    async def probe() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as conn:
                await conn.execute(sa.text("SELECT 1"))
        finally:
            await engine.dispose()

    for attempt in range(1, attempts + 1):
        try:
            asyncio.run(probe())
            print(f"[migrate] Banco pronto (tentativa {attempt}).")
            return
        except Exception as exc:  # noqa: BLE001 - qualquer falha de conexao = tentar de novo
            reason = type(exc).__name__
            print(f"[migrate] Banco indisponivel (tentativa {attempt}/{attempts}): {reason}")
            time.sleep(delay)
    print("[migrate] Banco nao ficou disponivel. Abortando.", file=sys.stderr)
    sys.exit(1)


def _migrate() -> None:
    from alembic import command
    from alembic.config import Config

    _wait_for_db()
    base = _bundle_dir()
    cfg = Config(os.path.join(base, "alembic.ini"))
    cfg.set_main_option("script_location", os.path.join(base, "migrations"))
    command.upgrade(cfg, "head")
    print("[migrate] Migrations aplicadas.")


def main() -> None:
    args = sys.argv[1:]
    if "--version" in args:
        from app.workers.update_checker import APP_VERSION

        print(f"queryastra {APP_VERSION}")
        return
    if args and args[0] == "migrate":
        _migrate()
        return

    host = DEFAULT_HOST
    port = DEFAULT_PORT
    for i, arg in enumerate(args):
        if arg == "--host" and i + 1 < len(args):
            host = args[i + 1]
        if arg == "--port" and i + 1 < len(args):
            port = int(args[i + 1])

    from app.main import app as fastapi_app

    uvicorn.run(fastapi_app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
