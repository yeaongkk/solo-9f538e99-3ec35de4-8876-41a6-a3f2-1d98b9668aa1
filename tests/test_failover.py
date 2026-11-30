"""In-process integration tests: gateway core + FastAPI app + two receivers.

Run:  python3 -m unittest discover -s tests -v   (from the repo root)
"""

from __future__ import annotations

import asyncio
import hashlib
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402

from gateway.app import create_app  # noqa: E402
from gateway.core import GatewayCore  # noqa: E402
from receiver.server import ArchiveReceiver  # noqa: E402

KiB = 1024


async def wait_for(cond, timeout=5.0, interval=0.02):
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if cond():
            return True
        await asyncio.sleep(interval)
    return False


class Fixture:
    """Two receivers + one gateway core sharing the test event loop."""

    def __init__(self, cap=64 * KiB, old_delay_ms=0):
        self.cap = cap
        self.old_delay_ms = old_delay_ms

    async def __aenter__(self):
        self.old = ArchiveReceiver("receiver-old",
                                   process_delay_ms=self.old_delay_ms)
        self.new = ArchiveReceiver("receiver-new")
        self.old.start_worker()
        self.new.start_worker()
        self.srv_old = await asyncio.start_server(
            self.old.handle_connection, "127.0.0.1", 0)
        self.srv_new = await asyncio.start_server(
            self.new.handle_connection, "127.0.0.1", 0)
        port_old = self.srv_old.sockets[0].getsockname()[1]
        port_new = self.srv_new.sockets[0].getsockname()[1]
        self.core = GatewayCore(
            endpoints=[("receiver-old", "127.0.0.1", port_old),
                       ("receiver-new", "127.0.0.1", port_new)],
            staging_cap_bytes=self.cap)
        await self.core.start()
        return self

    async def __aexit__(self, *exc):
        await self.core.close()
        for srv in (self.srv_old, self.srv_new):
            srv.close()
            await srv.wait_closed()

    def submit_many(self, specs):
        """specs: list of (doc_id, body) -> {doc_id: Task}."""
        return {doc_id: asyncio.create_task(self.core.submit(doc_id, body))
                for doc_id, body in specs}

    def rec_by_id(self, doc_id):
        for rec in self.core.records.values():
            if rec.doc_id == doc_id:
                return rec
        raise KeyError(doc_id)


def bodies(prefix, n, size):
    out = []
    for i in range(1, n + 1):
        tag = f"{prefix}{i}-".encode()
        out.append((f"{prefix}{i}", (tag * (size // len(tag) + 1))[:size]))
    return out


class GatewayTests(unittest.IsolatedAsyncioTestCase):

    async def test_happy_path_archived_at_old(self):
        async with Fixture() as fx:
            specs = bodies("p", 3, 1500) + [("empty", b"")]
            tasks = fx.submit_many(specs)
            results = dict(zip(tasks, await asyncio.gather(*tasks.values())))
            for doc_id, res in results.items():
                self.assertEqual(res["status"], "archived", res)
                self.assertEqual(res["endpoint"], "receiver-old", res)
                self.assertFalse(res["retransmitted"])
            for doc_id, body in specs:
                self.assertEqual(fx.old.archives[doc_id]["count"], 1)
                self.assertEqual(fx.old.archives[doc_id]["sha256"],
                                 [hashlib.sha256(body).hexdigest()])
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertGreaterEqual(fx.core.peak_bytes, 1500)

    async def test_quota_wait_for_new_packages(self):
        # Cap fits one 6 KiB package, not two: the second must wait.
        async with Fixture(cap=10 * KiB) as fx:
            await fx.old.set_withhold(True)
            t1 = asyncio.create_task(fx.core.submit("a", b"a" * (6 * KiB)))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 6 * KiB))
            t2 = asyncio.create_task(fx.core.submit("b", b"b" * (6 * KiB)))
            await asyncio.sleep(0.3)
            self.assertFalse(t2.done(), "second package must wait for quota")
            self.assertEqual(fx.core.staged_bytes, 6 * KiB)
            # Release receipts: "a" resolves, quota frees, "b" proceeds.
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            r1, r2 = await asyncio.gather(t1, t2)
            self.assertEqual(r1["status"], "archived")
            self.assertEqual(r2["status"], "archived")
            self.assertEqual(fx.old.archives["a"]["count"], 1)
            self.assertEqual(fx.old.archives["b"]["count"], 1)
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertEqual(fx.core.peak_bytes, 6 * KiB)

    async def test_goaway_retransmits_only_above_last_stream(self):
        async with Fixture(old_delay_ms=250) as fx:
            await fx.old.set_withhold(True)
            specs = bodies("g", 6, 1 * KiB)
            tasks = fx.submit_many(specs)
            # Wait until all six are in flight on the old connection.
            self.assertTrue(await wait_for(
                lambda: len(fx.core.records) == 6 and all(
                    r.state == "inflight" for r in fx.core.records.values())))
            self.assertEqual(fx.core.staged_bytes, 6 * KiB)

            # GOAWAY at the second-lowest stream id: streams <= it were
            # processed by the old endpoint; the rest must be retransmitted.
            by_stream = sorted(fx.core.records.values(),
                               key=lambda r: r.stream_id)
            cut = by_stream[1].stream_id
            old_set = {r.doc_id for r in by_stream if r.stream_id <= cut}
            moved_set = {r.doc_id for r in by_stream if r.stream_id > cut}
            self.assertEqual(len(old_set), 2)
            await fx.old.send_goaway(last_stream_id=cut)
            # Wait for the failover to finish, then a new package with
            # available quota goes straight to the new endpoint, even
            # before the old streams' receipts arrive.
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and fx.core.active.endpoint_name == "receiver-new"))
            t_new = asyncio.create_task(fx.core.submit("fresh", b"x" * 512))
            done, _ = await asyncio.wait(
                [tasks[d] for d in moved_set] + [t_new], timeout=5)
            for t in done:
                self.assertEqual(t.result()["status"], "archived")
            self.assertEqual(t_new.result()["endpoint"], "receiver-new")
            for doc_id in moved_set:
                self.assertTrue(tasks[doc_id].result()["retransmitted"])
                self.assertEqual(tasks[doc_id].result()["endpoint"],
                                 "receiver-new")
            # Old streams still wait for their withheld receipts.
            for doc_id in old_set:
                self.assertFalse(tasks[doc_id].done())

            # Release the withheld receipts on the old connection.
            await fx.old.set_withhold(False)
            await fx.old.release_receipts()
            for doc_id in old_set:
                res = await asyncio.wait_for(tasks[doc_id], 5)
                self.assertEqual(res["status"], "archived")
                self.assertEqual(res["endpoint"], "receiver-old")
                self.assertFalse(res["retransmitted"])

            # Exactly one archive per package across both endpoints.
            for doc_id, _ in specs:
                total = fx.old.archives.get(doc_id, {}).get("count", 0) \
                    + fx.new.archives.get(doc_id, {}).get("count", 0)
                self.assertEqual(total, 1, doc_id)
            for doc_id in old_set:
                self.assertIn(doc_id, fx.old.archives)
            for doc_id in moved_set | {"fresh"}:
                self.assertIn(doc_id, fx.new.archives)
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertEqual(fx.core.peak_bytes, 6 * KiB)

    async def test_disconnect_marks_inflight_unknown_then_fails_over(self):
        async with Fixture() as fx:
            await fx.old.set_withhold(True)
            specs = bodies("d", 3, 2 * KiB)
            tasks = fx.submit_many(specs)
            self.assertTrue(await wait_for(
                lambda: len(fx.old.archives) == 3))
            closed = await fx.old.disconnect_all()
            self.assertEqual(closed, 1)
            for doc_id, t in tasks.items():
                res = await asyncio.wait_for(t, 5)
                self.assertEqual(res["status"], "unknown", res)
            # The packages really were archived at the old endpoint; the
            # gateway simply cannot know -> "unknown" is the honest answer.
            for doc_id, _ in specs:
                self.assertEqual(fx.old.archives[doc_id]["count"], 1)
            self.assertEqual(fx.core.staged_bytes, 0)
            # Failover: new packages go to the new endpoint.
            res = await fx.core.submit("after", b"y" * 100)
            self.assertEqual(res["status"], "archived")
            self.assertEqual(res["endpoint"], "receiver-new")
            self.assertEqual(fx.core.active.endpoint_name, "receiver-new")

    async def test_app_endpoints(self):
        async with Fixture() as fx:
            app = create_app(fx.core)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://gw") as client:
                # Oversized single package: rejected.
                resp = await client.post("/docs", json={
                    "id": "big", "body": "z" * (8 * KiB + 1)})
                self.assertEqual(resp.status_code, 413)
                # Exactly at the limit: accepted and archived.
                resp = await client.post("/docs", json={
                    "id": "max", "body": "z" * (8 * KiB)})
                self.assertEqual(resp.status_code, 200, resp.text)
                data = resp.json()
                self.assertEqual(data["status"], "archived")
                self.assertEqual(data["endpoint"], "receiver-old")
                # base64 body
                import base64
                resp = await client.post("/docs", json={
                    "id": "b64", "body": base64.b64encode(b"\x00\x01").decode(),
                    "body_base64": True})
                self.assertEqual(resp.json()["status"], "archived")
                self.assertEqual(
                    fx.old.archives["b64"]["sha256"],
                    [hashlib.sha256(b"\x00\x01").hexdigest()])
                # stats endpoint exposes the staging peak
                resp = await client.get("/gateway/stats")
                stats = resp.json()
                self.assertEqual(stats["staging"]["cap_bytes"], 64 * KiB)
                self.assertIn("peak_bytes", stats["staging"])
                self.assertEqual(stats["active_endpoint"], "receiver-old")


if __name__ == "__main__":
    unittest.main()
