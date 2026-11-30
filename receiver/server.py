"""Archive receiver: cleartext HTTP/2 (h2c) archive server + HTTP/1.1 control app.

Data port (h2c, prior knowledge):
  POST /archive   headers: x-doc-id; body = payload. Archived on END_STREAM
                  (via a serial processing queue, optional per-item delay).
                  Receipt (200 JSON) is sent back on the same stream, unless
                  receipts are withheld by the drill control.

Control app (HTTP/1.1, separate port):
  POST /control/withhold   {"enabled": bool}   hold / stop holding receipts
  POST /control/release                        flush all withheld receipts
  POST /control/goaway     {"last_stream_id": int|null}
        send GOAWAY once per live connection; default last_stream_id is the
        highest stream id fully processed on that connection so far.
  POST /control/disconnect                     drop all connections abruptly
  POST /control/reset                          clear archives/drill state
  GET  /stats                                  per-package count + sha256
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
from dataclasses import dataclass, field

import h2.config
import h2.connection
import h2.events
import h2.exceptions
from hyperframe.frame import GoAwayFrame
from fastapi import FastAPI
from pydantic import BaseModel

log = logging.getLogger("receiver")


@dataclass(eq=False)
class ConnState:
    """Per-TCP-connection server state."""

    conn: h2.connection.H2Connection
    writer: asyncio.StreamWriter
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    streams: dict = field(default_factory=dict)  # stream_id -> {"id", "buf"}
    max_processed: int = 0
    goaway_last: int | None = None
    closed: bool = False

    def label(self) -> str:
        peer = self.writer.get_extra_info("peername")
        return str(peer)


class ArchiveReceiver:
    def __init__(self, name: str, process_delay_ms: int = 0):
        self.name = name
        self.process_delay = process_delay_ms / 1000.0
        self.archives: dict[str, dict] = {}  # doc_id -> {"count", "sha256": [...]}
        self.withhold = False
        self.pending_receipts: list[tuple[ConnState, int, bytes]] = []
        self.connections: set[ConnState] = set()
        self.connection_tasks: set[asyncio.Task] = set()
        self._queue: asyncio.Queue = asyncio.Queue()
        self._worker_task: asyncio.Task | None = None
        self.shutdown_done = False

    # ------------------------------------------------------------------ util
    def _record_archive(self, doc_id: str, body: bytes) -> dict:
        digest = hashlib.sha256(body).hexdigest()
        entry = self.archives.setdefault(doc_id, {"count": 0, "sha256": []})
        entry["count"] += 1
        entry["sha256"].append(digest)
        return {"count": entry["count"], "sha256": digest}

    # ------------------------------------------------------- processing queue
    def start_worker(self):
        if self._worker_task is None:
            self._worker_task = asyncio.create_task(self._worker())

    async def _worker(self):
        while True:
            item = await self._queue.get()
            if item is None:  # shutdown sentinel
                return
            state, stream_id, doc_id, body = item
            if state.closed:
                continue
            # After GOAWAY, streams above last_stream_id are never processed:
            # the gateway is expected to retransmit them elsewhere.
            if state.goaway_last is not None and stream_id > state.goaway_last:
                log.info("[%s] drop stream %d (> goaway last %d)",
                         self.name, stream_id, state.goaway_last)
                continue
            if self.process_delay:
                await asyncio.sleep(self.process_delay)
            # Re-check after the delay: a GOAWAY may have arrived while this
            # item was waiting, in which case it must not be archived here
            # (the gateway is retransmitting it to the new endpoint).
            if state.goaway_last is not None and stream_id > state.goaway_last:
                log.info("[%s] drop stream %d (> goaway last %d)",
                         self.name, stream_id, state.goaway_last)
                continue
            info = self._record_archive(doc_id, body)
            state.max_processed = max(state.max_processed, stream_id)
            receipt = json.dumps({
                "status": "archived",
                "id": doc_id,
                "receiver": self.name,
                "stream_id": stream_id,
                "count": info["count"],
                "sha256": info["sha256"],
            }).encode()
            if self.withhold:
                self.pending_receipts.append((state, stream_id, receipt))
                log.info("[%s] receipt withheld stream=%d id=%s",
                         self.name, stream_id, doc_id)
            else:
                await self._send_receipt(state, stream_id, receipt)

    async def _send_receipt(self, state: ConnState, stream_id: int, receipt: bytes):
        if state.closed:
            return
        try:
            async with state.lock:
                state.conn.send_headers(stream_id, [
                    (":status", "200"),
                    ("content-type", "application/json"),
                    ("content-length", str(len(receipt))),
                ], end_stream=False)
                state.conn.send_data(stream_id, receipt, end_stream=True)
                state.writer.write(state.conn.data_to_send())
                await state.writer.drain()
        except (ConnectionError, RuntimeError, h2.exceptions.H2Error) as exc:
            log.warning("[%s] receipt send failed stream=%d: %s",
                        self.name, stream_id, exc)

    # ------------------------------------------------------------ h2c server
    async def handle_connection(self, reader: asyncio.StreamReader,
                                writer: asyncio.StreamWriter):
        task = asyncio.current_task()
        if task is not None:
            self.connection_tasks.add(task)
        config = h2.config.H2Configuration(client_side=False,
                                           header_encoding="utf-8")
        conn = h2.connection.H2Connection(config=config)
        state = ConnState(conn=conn, writer=writer)
        self.connections.add(state)
        conn.initiate_connection()
        writer.write(conn.data_to_send())
        await writer.drain()
        log.info("[%s] connection from %s", self.name, state.label())
        try:
            while True:
                data = await reader.read(65535)
                if not data:
                    break
                async with state.lock:
                    events = conn.receive_data(data)
                    for event in events:
                        self._on_event(state, event)
                    out = conn.data_to_send()
                    if out:
                        writer.write(out)
                        await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except h2.exceptions.ProtocolError as exc:
            log.warning("[%s] protocol error from %s: %s",
                        self.name, state.label(), exc)
        finally:
            state.closed = True
            self.connections.discard(state)
            # Withheld receipts for this connection can never be delivered.
            self.pending_receipts = [p for p in self.pending_receipts
                                     if p[0] is not state]
            try:
                writer.close()
                await writer.wait_closed()
            except (ConnectionError, asyncio.CancelledError):
                pass
            if task is not None:
                self.connection_tasks.discard(task)
            log.info("[%s] connection closed %s", self.name, state.label())

    def _on_event(self, state: ConnState, event):
        sid = getattr(event, "stream_id", None)
        if isinstance(event, h2.events.RequestReceived):
            headers = dict(event.headers)
            state.streams[sid] = {"id": headers.get("x-doc-id", "?"),
                                  "path": headers.get(":path", ""),
                                  "buf": bytearray()}
        elif isinstance(event, h2.events.DataReceived):
            st = state.streams.get(sid)
            if st is not None:
                st["buf"].extend(event.data)
            state.conn.acknowledge_received_data(event.flow_controlled_length, sid)
        elif isinstance(event, h2.events.StreamEnded):
            st = state.streams.pop(sid, None)
            if st is None:
                return
            if st["path"] != "/archive":
                receipt = json.dumps({"error": "unknown path"}).encode()
                asyncio.create_task(self._send_error(state, sid, receipt))
                return
            self._queue.put_nowait((state, sid, st["id"], bytes(st["buf"])))
        elif isinstance(event, h2.events.StreamReset):
            state.streams.pop(sid, None)

    async def _send_error(self, state: ConnState, stream_id: int, body: bytes):
        if state.closed:
            return
        async with state.lock:
            state.conn.send_headers(stream_id, [
                (":status", "404"), ("content-length", str(len(body)))],
                end_stream=False)
            state.conn.send_data(stream_id, body, end_stream=True)
            state.writer.write(state.conn.data_to_send())
            await state.writer.drain()

    # --------------------------------------------------------- drill controls
    async def set_withhold(self, enabled: bool):
        self.withhold = enabled

    async def release_receipts(self) -> int:
        pending, self.pending_receipts = self.pending_receipts, []
        delivered = 0
        for state, stream_id, receipt in pending:
            if not state.closed:
                await self._send_receipt(state, stream_id, receipt)
                delivered += 1
        return delivered

    async def send_goaway(self, last_stream_id: int | None = None) -> dict:
        """Send GOAWAY once per live connection.

        The frame is written directly (not via conn.close_connection()) so
        the h2 state machine stays usable: streams <= last_stream_id must
        still be able to finish and receive their (possibly withheld)
        receipts, and late frames from the client must not kill the conn.
        """
        results = {}
        for state in list(self.connections):
            if state.closed or state.goaway_last is not None:
                continue  # only once per connection
            last = state.max_processed if last_stream_id is None else last_stream_id
            state.goaway_last = last
            try:
                frame = GoAwayFrame(stream_id=0)
                frame.last_stream_id = last
                frame.error_code = 0
                async with state.lock:
                    state.writer.write(frame.serialize())
                    out = state.conn.data_to_send()
                    if out:
                        state.writer.write(out)
                    await state.writer.drain()
                results[state.label()] = last
                log.info("[%s] GOAWAY sent last_stream_id=%d", self.name, last)
            except (ConnectionError, RuntimeError, h2.exceptions.H2Error) as exc:
                log.warning("[%s] GOAWAY failed: %s", self.name, exc)
        return results

    async def disconnect_all(self) -> int:
        """Abruptly drop every live connection (simulates a crash)."""
        n = 0
        for state in list(self.connections):
            try:
                state.writer.transport.abort()  # RST, no clean shutdown
                n += 1
            except ConnectionError:
                pass
        return n

    async def reset(self):
        self.archives.clear()
        self.pending_receipts.clear()
        self.withhold = False
        for state in list(self.connections):
            state.max_processed = 0
            state.goaway_last = None

    async def shutdown(self):
        """Stop the worker and every live connection; wait until all
        connection-handler tasks have finished. Idempotent.
        """
        if self.shutdown_done:
            return
        self.shutdown_done = True
        # 1. Abort connections so readers/handlers wake up and exit.
        for state in list(self.connections):
            try:
                state.writer.transport.abort()
            except (ConnectionError, RuntimeError):
                pass
        # 2. Cancel any handler still alive (e.g. mid-await).
        me = asyncio.current_task()
        for task in list(self.connection_tasks):
            if task is not me and not task.done():
                task.cancel()
        for task in list(self.connection_tasks):
            try:
                await asyncio.wait_for(asyncio.shield(task), 5)
            except (asyncio.CancelledError, asyncio.TimeoutError,
                    ConnectionError):
                pass
        self.connection_tasks.clear()
        self.connections.clear()
        # 3. Stop the archive worker.
        if self._worker_task is not None:
            self._queue.put_nowait(None)
            try:
                await asyncio.wait_for(self._worker_task, 5)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                self._worker_task.cancel()
            self._worker_task = None
        while not self._queue.empty():
            self._queue.get_nowait()
        self.pending_receipts.clear()

    def stats(self) -> dict:
        return {
            "receiver": self.name,
            "withhold": self.withhold,
            "withheld_receipts": len(self.pending_receipts),
            "connections": len(self.connections),
            "max_processed_stream": max(
                (s.max_processed for s in self.connections), default=0),
            "packages": self.archives,
        }


# --------------------------------------------------------------- control app
class WithholdIn(BaseModel):
    enabled: bool


class GoawayIn(BaseModel):
    last_stream_id: int | None = None


def make_control_app(receiver: ArchiveReceiver) -> FastAPI:
    app = FastAPI(title=f"control:{receiver.name}", docs_url=None,
                  redoc_url=None)

    @app.post("/control/withhold")
    async def withhold(body: WithholdIn):
        await receiver.set_withhold(body.enabled)
        return {"withhold": receiver.withhold}

    @app.post("/control/release")
    async def release():
        return {"released": await receiver.release_receipts()}

    @app.post("/control/goaway")
    async def goaway(body: GoawayIn | None = None):
        last = body.last_stream_id if body else None
        return {"goaway": await receiver.send_goaway(last)}

    @app.post("/control/disconnect")
    async def disconnect():
        return {"closed": await receiver.disconnect_all()}

    @app.post("/control/reset")
    async def reset():
        await receiver.reset()
        return {"reset": True}

    @app.get("/stats")
    async def stats():
        return receiver.stats()

    return app


# --------------------------------------------------------------------- main
async def _serve():
    import uvicorn

    name = os.environ.get("RECEIVER_NAME", "receiver")
    host = os.environ.get("HOST", "0.0.0.0")
    data_port = int(os.environ.get("DATA_PORT", "9001"))
    control_port = int(os.environ.get("CONTROL_PORT", "19001"))
    delay_ms = int(os.environ.get("ARCHIVE_PROCESS_DELAY_MS", "0"))

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(name)s %(message)s")
    receiver = ArchiveReceiver(name, process_delay_ms=delay_ms)
    receiver.start_worker()
    server = await asyncio.start_server(receiver.handle_connection,
                                        host, data_port)
    log.info("[%s] h2c data port %d, control port %d, delay %dms",
             name, data_port, control_port, delay_ms)
    config = uvicorn.Config(make_control_app(receiver), host=host,
                            port=control_port, log_level="warning")
    uvi = uvicorn.Server(config)
    async with server:
        await asyncio.gather(server.serve_forever(), uvi.serve())


def main():
    asyncio.run(_serve())


if __name__ == "__main__":
    main()
