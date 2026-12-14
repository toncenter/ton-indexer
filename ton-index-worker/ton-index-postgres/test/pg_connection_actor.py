"""Exercise PgConnectionActor using a temporary server or an explicit scratch DB."""
import asyncio
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile


async def run(binary, mode, env):
    proc = await asyncio.create_subprocess_exec(binary, mode, env=env)
    try:
        status = await asyncio.wait_for(proc.wait(), timeout=50)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise
    if status:
        raise RuntimeError(f"PgConnectionActor {mode} exited with status {status}")


async def fault(binary, env, mode):
    # A private Unix socket avoids opening any additional TCP listeners.
    port = int(env.get("PGPORT", "5432"))
    host = env["PGHOST"]
    injected = asyncio.Event()

    async def relay(reader, writer):
        upstream = None
        pump = None
        try:
            if mode == "connect-timeout":
                injected.set()
                await reader.read()
                return
            if host.startswith("/"):
                server, upstream = await asyncio.open_unix_connection(f"{host}/.s.PGSQL.{port}")
            else:
                server, upstream = await asyncio.open_connection(host, port)

            async def forward():
                while data := await reader.read(65536):
                    upstream.write(data)
                    await upstream.drain()
                upstream.close()

            pump = asyncio.create_task(forward())
            while True:
                # Inspect only framed server responses. Drop the connection just
                # before delivering the successful COMMIT command tag to libpq.
                header = await server.readexactly(5)
                body = await server.readexactly(int.from_bytes(header[1:], "big") - 4)
                if header[:1] == b"C" and body == b"COMMIT\0" and not injected.is_set():
                    injected.set()
                    return
                writer.write(header + body)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
            if pump:
                pump.cancel()
                await asyncio.gather(pump, return_exceptions=True)
            if upstream:
                upstream.close()

    with tempfile.TemporaryDirectory(prefix="pg-actor-") as root:
        async with await asyncio.start_unix_server(relay, path=f"{root}/.s.PGSQL.{port}"):
            client = dict(env, PGHOST=root, PGSSLMODE="disable", PGGSSENCMODE="disable")
            client.pop("PGHOSTADDR", None)
            await run(binary, mode, client)
            if not injected.is_set():
                raise AssertionError(f"{mode} fault was not reached")


async def suite(binary, env):
    await run(binary, "exercise", env)
    await fault(binary, env, "connect-timeout")
    await fault(binary, env, "lost-commit")


def main():
    if len(sys.argv) == 3 and sys.argv[2] == "--scratch-db":
        for key in ("PGHOST", "PGUSER", "PGDATABASE"):
            if not os.environ.get(key):
                raise ValueError(f"{key} must identify a scratch database")
        asyncio.run(suite(sys.argv[1], os.environ.copy()))
        return 0
    if os.geteuid() == 0:
        return 77
    binary, initdb, pg_ctl = sys.argv[1:]
    with tempfile.TemporaryDirectory(prefix="pg-actor-db-") as root:
        data = Path(root, "data")
        env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        env.update(PGHOST=root, PGPORT="5432", PGDATABASE="postgres", PGUSER="actor_test")
        subprocess.run([initdb, "-D", data, "-U", "actor_test", "-A", "trust", "--no-locale",
                        "-E", "UTF8"], check=True, env=env, stdout=subprocess.DEVNULL)
        options = f"-F -c listen_addresses='' -k {shlex.quote(root)}"
        subprocess.run([pg_ctl, "-D", data, "-l", Path(root, "postgres.log"), "-o", options,
                        "-w", "start"], check=True, env=env)
        try:
            asyncio.run(suite(binary, env))
        finally:
            subprocess.run([pg_ctl, "-D", data, "-m", "immediate", "-w", "stop"], check=True, env=env)
    return 0


if __name__ == "__main__":
    sys.exit(main())
