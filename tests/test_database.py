import asyncio
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from hutaoapi.database import AsyncReadGate, ReadPool, ReaderBusy, RowLimitExceeded
from hutaoapi.sqlite import SQLiteReader


class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_sqlite_read_only_parameters_and_limits(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "data.db"
            with sqlite3.connect(path) as connection:
                connection.executescript("CREATE TABLE items (id INTEGER); INSERT INTO items VALUES (1), (2);")
            connection.close()
            async with SQLiteReader(path) as reader:
                self.assertEqual(await reader.fetch_all("select id from items where id=:id", {"id": 2}),
                                 [{"id": 2}])
                with self.assertRaises(RowLimitExceeded):
                    await reader.fetch_all("select id from items", max_rows=1)
                with self.assertRaises(sqlite3.DatabaseError):
                    await reader.fetch_all("delete from items returning id")
                with self.assertRaises(sqlite3.DatabaseError):
                    await reader.fetch_all("attach database ':memory:' as another")
                self.assertEqual(await reader.fetch_all("select count(*) as total from items"), [{"total": 2}])

    async def test_cancelled_client_does_not_free_an_active_blocking_read(self):
        entered, release = threading.Event(), threading.Event()
        creations = []

        def pause():
            entered.set()
            if not release.wait(3):
                raise RuntimeError("Fixture did not release")
            return 7

        def connect():
            creations.append(threading.get_ident())
            connection = sqlite3.connect(":memory:")
            connection.create_function("pause", 0, pause)
            return connection

        async with ReadPool(connect, workers=1, max_pending=1) as reader:
            client = asyncio.create_task(reader.fetch_all("select pause() as value"))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 2))
                client.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await client
                with self.assertRaises(ReaderBusy):
                    await reader.fetch_all("select 2 as value")
            finally:
                release.set()
            await asyncio.wait_for(reader._drained.wait(), timeout=2)
            self.assertEqual(await reader.fetch_all("select 2 as value"), [{"value": 2}])
        self.assertEqual(len(creations), 1)

    async def test_native_async_gate_limits_queued_and_running_work(self):
        gate = AsyncReadGate(concurrency=1, max_pending=2)
        running = asyncio.Event()
        release = asyncio.Event()

        async def read(value):
            running.set()
            await release.wait()
            return value

        first = asyncio.create_task(gate.run(read, 1))
        await running.wait()
        queued = asyncio.create_task(gate.run(read, 2))
        await asyncio.sleep(0)
        try:
            with self.assertRaises(ReaderBusy):
                await gate.run(read, 3)
            queued.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await queued
        finally:
            release.set()
        self.assertEqual(await first, 1)
        self.assertEqual(await gate.run(read, 4), 4)
