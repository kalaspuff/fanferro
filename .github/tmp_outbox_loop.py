import asyncio, contextlib, sqlite3, tempfile, time
from fanferro.outbox import SqliteOutbox
from fanferro.testing import check_outbox_store


async def main() -> int:
    bad = 0
    for run in range(6):
        path = tempfile.mkdtemp() + "/a.db"
        await SqliteOutbox(path).create_table()

        def add(message: object) -> None:
            with contextlib.closing(sqlite3.connect(path, timeout=30)) as db, db:
                SqliteOutbox(path).add(db, message)

        started = time.monotonic()
        try:
            await check_outbox_store(lambda: SqliteOutbox(path, lease=5), lambda m: asyncio.to_thread(add, m), lease=5)
            result = "ok"
        except Exception as error:
            result = f"{type(error).__name__}: {error}"
            bad += "within 20 s" in result or "exclusive" in result
        print(f"run {run}: {time.monotonic() - started:.1f} s {result}", flush=True)
    return bad


raise SystemExit(asyncio.run(main()))
