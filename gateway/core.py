"""Gateway core: admission quota, single shared h2 connection, failover.

Staging policy (bodies retained for possible retransmission):
  * A body is staged at admission, bounded by `staging_cap_bytes`. If the cap
    cannot fit it right now the *new* package waits; an oversized single
    package is rejected before this (see app layer).
  * While a package is in flight on a connection that could still fail over
    (i.e. not the final endpoint) its body stays staged.
  * The body is released as soon as retransmission is no longer needed:
      - a receipt arrived (archived), or
      - GOAWAY says stream_id <= last_stream_id (already processed by the
        old endpoint; we only keep waiting for its receipt), or
      - the package's final allowed attempt has been sent (it was sent to
        the last endpoint, or its one retransmission is done), or
      - the package is resolved "unknown" (connection lost, no receipt).
  * `peak_bytes` is the high-water mark of staged bytes.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from contextlib import suppress
from dataclasses import dataclass, field

from .h2client import H2ClientConnection

log = logging.getLogger("gateway.core")


class GatewayClosed(Exception):
    """The core was shut down before the package could be admitted."""


class GatewayUnavailable(RuntimeError):
    """No receiver endpoint is left (all drilled / failed over)."""


@dataclass
class PackageRecord:
    seq: int
    doc_id: str
    body: bytes
    future: asyncio.Future
    size: int = 0
    sha256: str = ""
    state: str = "queued"          # queued|inflight|archived|unknown
    staged: bool = False
    retransmitted: bool = False
    endpoint: str | None = None
    stream_id: int | None = None
    conn: H2ClientConnection | None = None
    receipt: dict | None = None
    receipt_buf: bytearray = field(default_factory=bytearray)
    note: str | None = None

    def describe(self) -> dict:
        return {
            "seq": self.seq,
            "id": self.doc_id,
            "size": self.size,
            "sha256": self.sha256,
            "state": self.state,
            "staged": self.staged,
            "retransmitted": self.retransmitted,
            "endpoint": self.endpoint,
            "stream_id": self.stream_id,
            "note": self.note,
        }


class GatewayCore:
    def __init__(self, endpoints: list[tuple[str, str, int]],
                 staging_cap_bytes: int, entry: str = "regular"):
        if not endpoints:
            raise ValueError("at least one endpoint required")
        self.endpoints = endpoints
        self.endpoint_index = 0
        self.cap = staging_cap_bytes
        # Upload entry label sent to the receivers as `x-entry`; the
        # receivers count archives separately per entry. "regular" is the
        # baseline entry, a drill round uses its round id.
        self.entry = entry

        self.staged_bytes = 0
        self.peak_bytes = 0
        self._cond = asyncio.Condition()
        # Bytes of `cap` already reserved for other entries (e.g. a drill
        # round's own quota). Regular admissions must leave them free so the
        # two entries never wait on each other's bodies.
        self._reserved = 0

        self.active: H2ClientConnection | None = None
        self.conns: list[H2ClientConnection] = []
        self._active_ready = asyncio.Event()
        self._failover_task: asyncio.Task | None = None
        self._pending_retransmit: list[PackageRecord] = []
        self.closed = False

        self.records: dict[int, PackageRecord] = {}
        self._seq = 0
        self.exhausted = False

    # ------------------------------------------------------------ lifecycle
    async def start(self):
        await self._connect_current()

    async def _connect_current(self):
        name, host, port = self.endpoints[self.endpoint_index]
        conn = H2ClientConnection(
            self, name, host, port, self.endpoint_index,
            is_final_endpoint=(self.endpoint_index == len(self.endpoints) - 1),
            entry=self.entry)
        try:
            await conn.connect()
        except BaseException:
            # Half-open resources must not leak when startup fails.
            await conn.close()
            raise
        self.conns.append(conn)
        self.active = conn
        self._active_ready.set()

    async def close(self, settle_inflight: bool = True):
        """Tear down every resource of this core: failover task, h2
        connections/readers, staged quota and pending waiters.

        With `settle_inflight`, every accepted package that has not resolved
        yet is settled first: never streamed -> cancelled; a stream was
        opened but no receipt arrived -> unknown. Callers are never left
        hanging, and `close()` returns only when the tasks/listeners are
        really gone.
        """
        self.closed = True
        async with self._cond:
            self._cond.notify_all()

        if self._failover_task is not None and not self._failover_task.done():
            self._failover_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._failover_task
        self._failover_task = None

        if settle_inflight:
            for rec in list(self.records.values()):
                if rec.future.done():
                    continue
                if rec.state == "queued":
                    self._mark_cancelled(rec, "gateway shut down before send")
                else:
                    self._resolve_unknown(
                        rec, "gateway shut down before receipt")
        self._pending_retransmit.clear()

        for conn in list(self.conns):
            conn.streams.clear()
            await conn.close()
        self.conns.clear()
        self.active = None
        self._active_ready.set()   # release any waiter; they see `closed`
        self.staged_bytes = 0
        async with self._cond:
            self._cond.notify_all()

    @property
    def usable(self) -> bool:
        return not self.closed and not self.exhausted

    async def reset(self):
        """Drill aid: drop all connections, resolve everything in flight as
        unknown, forget the ledger/peak, and reconnect to the first endpoint.
        """
        if self.closed:
            raise GatewayClosed("gateway is shut down")
        if self._failover_task is not None and not self._failover_task.done():
            self._failover_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._failover_task
        self._failover_task = None
        for rec in self._pending_retransmit:
            self._resolve_unknown(rec, "gateway reset")
        self._pending_retransmit.clear()
        for conn in self.conns:
            for rec in list(conn.streams.values()):
                self._resolve_unknown(rec, "gateway reset")
            conn.streams.clear()
            await conn.close()
        self.conns.clear()
        self.active = None
        self._active_ready.clear()
        self.endpoint_index = 0
        self.exhausted = False
        self.records.clear()
        self._seq = 0
        self.staged_bytes = 0
        self.peak_bytes = 0
        self._reserved = 0
        async with self._cond:
            self._cond.notify_all()
        await self._connect_current()

    async def _stage(self, rec: PackageRecord):
        async with self._cond:
            while True:
                if self.closed:
                    raise GatewayClosed("gateway is shut down")
                if self.staged_bytes + rec.size + self._reserved <= self.cap:
                    break
                # Temporarily insufficient quota: new packages wait here.
                await self._cond.wait()
            self.staged_bytes += rec.size
            rec.staged = True
            if self.staged_bytes > self.peak_bytes:
                self.peak_bytes = self.staged_bytes

    # ---------------------------------------------------- shared quota pool
    async def reserve_quota(self, size: int):
        """Lazily hand part of this entry's cap to another entry (a drill
        round). Waits until in-flight bodies are released if needed.
        """
        async with self._cond:
            while (not self.closed
                   and self.staged_bytes + self._reserved + size > self.cap):
                await self._cond.wait()
            if self.closed:
                raise GatewayClosed("gateway is shut down")
            self._reserved += size
            log.info("%s reserved %d staging bytes (reserved=%d)",
                     self.entry, size, self._reserved)

    async def release_quota(self, size: int):
        async with self._cond:
            self._reserved = max(0, self._reserved - size)
            self._cond.notify_all()

    def _release(self, rec: PackageRecord):
        if rec.staged:
            rec.staged = False
            self.staged_bytes -= rec.size
            asyncio.create_task(self._notify())

    async def _notify(self):
        async with self._cond:
            self._cond.notify_all()

    # -------------------------------------------------------------- submit
    async def submit(self, doc_id: str, body: bytes) -> dict:
        async with self._cond:
            if self.closed:
                raise GatewayClosed("gateway is shut down")
            self._seq += 1
            rec = PackageRecord(
                seq=self._seq, doc_id=doc_id, body=body,
                future=asyncio.get_running_loop().create_future(),
                size=len(body), sha256=hashlib.sha256(body).hexdigest())
            self.records[rec.seq] = rec

        try:
            await self._stage(rec)
            while True:
                conn = await self._wait_active()
                try:
                    await conn.send_package(rec)
                    break
                except RuntimeError:
                    # Connection turned unusable just before the send; the
                    # package never touched a stream, so try the new one.
                    continue
            rec.state = "inflight"
            rec.endpoint = conn.endpoint_name
            if conn.is_final_endpoint:
                # No retransmission will ever happen, so the body no longer
                # needs to be retained.
                self._release(rec)
            return await rec.future
        except GatewayClosed:
            # Shut down before a stream could be opened -> cancelled.
            self._mark_cancelled(rec, "gateway shut down before send")
            return self._result(rec)
        except GatewayUnavailable:
            raise
        except Exception as exc:
            self._release(rec)
            rec.state = "unknown"
            rec.note = f"send failed: {exc}"
            if not rec.future.done():
                rec.future.set_result(self._result(rec))
            return rec.future.result()

    async def _wait_active(self) -> H2ClientConnection:
        while True:
            if self.closed:
                raise GatewayClosed("gateway is shut down")
            if self.exhausted:
                raise GatewayUnavailable("no receiver endpoint available")
            conn = self.active
            if conn is not None and conn.usable:
                return conn
            self._active_ready.clear()
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())
            await self._active_ready.wait()

    # ------------------------------------------------------------- failover
    async def _failover(self):
        conn = self.active
        if conn is None or not conn.usable:
            if self.closed:
                return
            if self.endpoint_index + 1 >= len(self.endpoints):
                # Nowhere to fail over to: queued retransmissions -> unknown.
                for rec in self._pending_retransmit:
                    self._resolve_unknown(rec, "no further endpoint")
                self._pending_retransmit.clear()
                self.exhausted = True
                self._active_ready.set()
                return
            self.endpoint_index += 1
            try:
                await self._connect_current()
            except Exception as exc:
                log.warning("connect to next endpoint failed: %s", exc)
                self.exhausted = True
                for rec in self._pending_retransmit:
                    self._resolve_unknown(rec, f"next endpoint unreachable: {exc}")
                self._pending_retransmit.clear()
                self._active_ready.set()
                return
            conn = self.active
        pending, self._pending_retransmit = self._pending_retransmit, []
        for rec in pending:
            if self.closed:
                # Never (re)streamed on this new connection -> cancelled.
                self._mark_cancelled(rec, "gateway shut down before resend")
                continue
            try:
                await conn.send_package(rec)
                rec.state = "inflight"
                rec.endpoint = conn.endpoint_name
                self._release(rec)  # the one allowed retransmission is done
                log.info("retransmitted seq=%d id=%s -> %s stream=%d",
                         rec.seq, rec.doc_id, conn.endpoint_name,
                         rec.stream_id)
            except Exception as exc:
                self._resolve_unknown(rec, f"retransmit failed: {exc}")

    # ----------------------------------------------- callbacks from h2client
    def on_receipt(self, conn: H2ClientConnection, stream_id: int,
                   payload: bytes | None):
        rec = conn.streams.pop(stream_id, None)
        if rec is None:
            log.warning("receipt for unknown stream %d from %s",
                        stream_id, conn.endpoint_name)
            return
        if payload is None:
            # Stream reset by the receiver: nothing definitive known.
            self._resolve_unknown(rec, "stream reset by receiver")
            return
        try:
            rec.receipt = json.loads(payload.decode())
        except (ValueError, UnicodeDecodeError):
            rec.receipt = {"raw": payload[:64].hex()}
        rec.state = "archived"
        rec.endpoint = conn.endpoint_name
        self._release(rec)
        if not rec.future.done():
            rec.future.set_result(self._result(rec))

    def on_goaway(self, conn: H2ClientConnection, last_stream_id: int):
        conn.draining = True
        conn.goaway_last = last_stream_id
        log.info("GOAWAY from %s last_stream_id=%d",
                 conn.endpoint_name, last_stream_id)
        can_retransmit = self.endpoint_index + 1 < len(self.endpoints)
        for sid, rec in list(conn.streams.items()):
            if sid > last_stream_id and not rec.retransmitted \
                    and can_retransmit:
                # In flight but not processed by the old endpoint:
                # retransmit once, with the original body, to the new one.
                rec.retransmitted = True
                conn.streams.pop(sid, None)
                self._pending_retransmit.append(rec)
            else:
                # stream_id <= last_stream_id: already processed, only the
                # receipt is pending -> body no longer needed for a resend.
                # (Also covers streams we may not retransmit again.)
                self._release(rec)
        if conn is self.active:
            self.active = None
            self._active_ready.clear()
        if self._pending_retransmit or self.active is None:
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())

    def on_disconnect(self, conn: H2ClientConnection):
        conn.closed = True
        for sid, rec in list(conn.streams.items()):
            # Connection lost and no receipt: archive result is unknown.
            self._resolve_unknown(
                rec, f"connection to {conn.endpoint_name} lost before receipt")
        conn.streams.clear()
        if conn is self.active:
            self.active = None
            self._active_ready.clear()
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())

    # -------------------------------------------------------------- resolve
    def _mark_cancelled(self, rec: PackageRecord, note: str):
        """Never streamed, so nothing can be archived: a clean cancel."""
        rec.state = "cancelled"
        rec.note = note
        self._release(rec)
        if not rec.future.done():
            rec.future.set_result(self._result(rec))

    def _resolve_unknown(self, rec: PackageRecord, note: str):
        rec.state = "unknown"
        rec.note = note
        self._release(rec)
        if not rec.future.done():
            rec.future.set_result(self._result(rec))

    @staticmethod
    def _result(rec: PackageRecord) -> dict:
        out = {
            "id": rec.doc_id,
            "seq": rec.seq,
            "status": rec.state,
            "sha256": rec.sha256,
            "size": rec.size,
            "retransmitted": rec.retransmitted,
        }
        if rec.state == "archived":
            out["endpoint"] = rec.endpoint
            out["stream_id"] = rec.stream_id
            out["receipt"] = rec.receipt
        if rec.note:
            out["note"] = rec.note
        return out

    # --------------------------------------------------------------- stats
    def stats(self) -> dict:
        return {
            "staging": {
                "current_bytes": self.staged_bytes,
                "peak_bytes": self.peak_bytes,
                "reserved_bytes": self._reserved,
                "cap_bytes": self.cap,
            },
            "active_endpoint": (self.active.endpoint_name
                                if self.active else None),
            "endpoint_index": self.endpoint_index,
            "connections": [c.describe() for c in self.conns],
            "packages": {str(seq): rec.describe()
                         for seq, rec in self.records.items()},
        }
