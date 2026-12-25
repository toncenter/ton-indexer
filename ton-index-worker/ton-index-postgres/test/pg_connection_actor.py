"""Exercise PgConnectionActor using a temporary server or an explicit scratch DB."""
import asyncio
from contextlib import contextmanager
import os
from pathlib import Path
import shlex
import socket
import subprocess
import sys
import tempfile


async def run(binary, mode, env, expected_error=None):
    options = dict(stderr=asyncio.subprocess.PIPE, cwd=env["PGHOST"]) if expected_error else {}
    proc = await asyncio.create_subprocess_exec(binary, mode, env=env, **options)
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=50)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise
    if expected_error:
        assert proc.returncode and expected_error in stderr, stderr
    elif proc.returncode:
        raise RuntimeError(f"PgConnectionActor {mode} exited with status {proc.returncode}")


async def fault(binary, env, mode, drop_count=1, *, client_mode=None, expected_error=None):
    # A private Unix socket avoids opening any additional TCP listeners.
    port = int(env.get("PGPORT", "5432"))
    host = env["PGHOST"]
    injected = asyncio.Event()
    drop_tag = {"lost-commit": b"COMMIT\0", "lost-insert": b"INSERT 0 1\0",
                "timeout-copy": b"COPY 1\0", "lost-oid": b"SELECT 1\0"}.get(mode)

    async def frame(server):
        header = await server.readexactly(5)
        return header + await server.readexactly(int.from_bytes(header[1:], "big") - 4)

    async def relay(reader, writer):
        nonlocal drop_count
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
                msg = await frame(server)
                if mode == "idle-disconnect" and msg[:1] == b"C" and msg[5:] == b"COMMIT\0" and not injected.is_set():
                    writer.write(msg)
                    while msg[:1] != b"Z":
                        msg = await frame(server)
                        writer.write(msg)
                    await writer.drain()
                    injected.set()
                    return
                if mode == "partial-error" and msg[:1] == b"E" and not injected.is_set():
                    writer.write(msg)
                    await writer.drain()
                    injected.set()
                    await pump  # hold ReadyForQuery until the client closes on timeout
                    return
                if not injected.is_set() and msg[:1] == b"C" and msg[5:] == drop_tag:
                    # ReadyForQuery confirms even an implicit transaction has ended.
                    while msg[:1] != b"Z":
                        msg = await frame(server)
                    drop_count -= 1
                    if not drop_count:
                        injected.set()
                    if mode == "timeout-copy":
                        await pump  # withhold the reply until the client's deadline
                    return
                if mode == "large-reply" and msg[:1] == b"D" and len(msg) > 16384:
                    # Deliver the whole result on one readiness edge.
                    writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 256 * 1024)
                    batch = bytearray(msg)
                    while msg[:1] != b"Z":
                        msg = await frame(server)
                        batch.extend(msg)
                    msg = batch
                    injected.set()
                writer.write(msg)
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
            await run(binary, client_mode or mode, client, expected_error)
            if not injected.is_set():
                raise AssertionError(f"{mode} fault was not reached")


async def suite(binary, env):
    await run(binary, "exercise", env)
    for mode in ("connect-timeout", "large-reply", "lost-commit", "lost-insert", "timeout-copy", "partial-error"):
        await fault(binary, env, mode)
    with tempfile.TemporaryDirectory(prefix="pg-actor-service-") as root:
        service_file = Path(root, "pg_service.conf")
        os.mkfifo(service_file)
        Path(root, "pg_service.conf.ready").write_text("[actor_test]\n")
        await run(binary, "blocked-connect", dict(env, PGSERVICE="actor_test", PGSERVICEFILE=str(service_file)))


@contextmanager
def temporary_server(initdb, pg_ctl):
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
            yield env
        finally:
            subprocess.run([pg_ctl, "-D", data, "-m", "immediate", "-w", "stop"], check=True, env=env)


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
    with temporary_server(initdb, pg_ctl) as env:
        asyncio.run(suite(binary, env))
    return 0


if __name__ == "__main__":
    sys.exit(main())
