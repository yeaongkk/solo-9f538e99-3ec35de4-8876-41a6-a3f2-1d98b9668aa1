"""Dual-entry upload plane: the regular (baseline) gateway plus drill rounds.

Regular uploads keep flowing through the baseline `GatewayCore` (one shared
h2c connection to receiver-old, failover to receiver-new) at all times; a
drill never touches them.

A drill round is opened on demand through the API and gets:

  * a round id (`drill-<uuid hex>`), one round at a time;
  * a *dedicated pair* of h2c connections to the same two receivers;
  * its *own staging quota* (separate from the baseline cap): archive
    accounting is per receiver anyway, so the same package id may be
    uploaded once in the regular flow and once in a drill without either
    side counting the other.

Lifecycle of a round:
  open  -> active -> shutting down -> closed
  `shutdown` rejects new uploads and control requests for the round at once,
  settles accepted packages (never streamed -> cancelled, stream opened but
  no receipt -> unknown), releases the dedicated connections/tasks and only
  then reports the round closed. A new round cannot open until the previous
  one is fully reclaimed; old round ids stay rejected forever.

Startup is transactional: if anything fails while creating the round
(staging quota reservation, first connection, ...) the resources already
created are reclaimed and the manager stays openable -> a retry works.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass
from enum import Enum

from .core import GatewayClosed, GatewayCore, GatewayUnavailable, PackageRecord

log = logging.getLogger("gateway.drill")


class RoundClosed(Exception):
    """The round exists but is shutting down / already closed."""


class RoundState(str, Enum):
    OPENING = "opening"
    ACTIVE = "active"
    SHUTTING_DOWN = "shutting_down"
    CLOSED = "closed"


class RoundBusy(Exception):
    """A round is already opening/active; retry once it is reclaimed."""


class UnknownRound(Exception):
    """No round with this id (never opened, or already reclaimed)."""


@dataclass
class DrillRound:
    round_id: str
    core: GatewayCore
    staged_reserved: int = 0

    def __post_init__(self):
        self.state = RoundState.OPENING
        self.close_task: asyncio.Task | None = None
        self.started = asyncio.get_running_loop().time()

    # ------------------------------------------------------------ inspection
    def describe(self) -> dict:
        stats = self.core.stats()
        return {
            "round_id": self.round_id,
            "state": self.state.value,
            "endpoints": [name for name, _, _ in self.core.endpoints],
            "staging": stats["staging"],
            "active_endpoint": stats["active_endpoint"],
            "connections": stats["connections"],
            "packages": stats["packages"],
        }

    # --------------------------------------------------------------- control
    def require_open(self):
        if self.state is not RoundState.ACTIVE:
            raise RoundClosed(f"round {self.round_id} is {self.state.value}")

    async def submit(self, doc_id: str, body: bytes) -> dict:
        # The check and the core call are synchronous in this task, so a
        # shutdown that starts after this line still settles the package
        # (never streamed -> cancelled / streamed -> unknown).
        self.require_open()
        return await self.core.submit(doc_id, body)

    def records(self) -> list[PackageRecord]:
        return list(self.core.records.values())


class DrillManager:
    """Owns the single possible open drill round."""

    def __init__(self, endpoints: list[tuple[str, str, int]],
                 control_urls: dict[str, str],
                 baseline: GatewayCore,
                 round_staging_cap_bytes: int):
        self.endpoints = endpoints
        self.control_urls = control_urls
        self.baseline = baseline
        self.round_cap = round_staging_cap_bytes

        self.current: DrillRound | None = None
        self._lock = asyncio.Lock()   # serialises open / reclaim
        self.closed = False

    # ------------------------------------------------------------- lifecycle
    async def open_round(self) -> DrillRound:
        async with self._lock:
            if self.closed:
                raise GatewayClosed("gateway is shut down")
            if self.current is not None:
                # Includes closing rounds: their resources are not reclaimed
                # yet, so a new round must not start.
                raise RoundBusy(
                    f"round {self.current.round_id} is "
                    f"{self.current.state.value}; wait for it to close")
            rnd = DrillRound(round_id=f"drill-{uuid.uuid4().hex}",
                             core=GatewayCore(self.endpoints, self.round_cap),
                             staged_reserved=0)
            self.current = rnd
            try:
                # Reserve the round's staging budget before any connection
                # exists: the baseline core must never be able to block it.
                await self._reserve_baseline_from_round(rnd)
                await rnd.core.start()
            except BaseException:
                await self._reclaim_failed(rnd)
                raise
            rnd.state = RoundState.ACTIVE
            log.info("drill round %s opened (staging cap %d bytes)",
                     rnd.round_id, self.round_cap)
            return rnd

    async def _reserve_baseline_from_round(self, rnd: DrillRound):
        """Take the round's quota out of the shared staging pool so the two
        entries cannot deadlock on each other's bodies."""
        await self.baseline.reserve_quota(self.round_cap)
        rnd.staged_reserved = self.round_cap

    async def _reclaim_failed(self, rnd: DrillRound):
        rnd.state = RoundState.CLOSED
        try:
            await rnd.core.close()
        except Exception as exc:  # pragma: no cover - defensive
            log.warning("failed to close half-open round core: %s", exc)
        finally:
            if rnd.staged_reserved:
                await self.baseline.release_quota(rnd.staged_reserved)
                rnd.staged_reserved = 0
            if self.current is rnd:
                self.current = None

    def get(self, round_id: str) -> DrillRound:
        rnd = self.current
        if rnd is None or rnd.round_id != round_id:
            raise UnknownRound(f"unknown drill round {round_id!r}")
        return rnd

    # --------------------------------------------------------------- shutdown
    async def shutdown_round(self, round_id: str,
                             timeout: float | None = None) -> dict:
        rnd = self.get(round_id)
        rnd.require_open()
        return await self._shutdown(rnd, timeout)

    async def _shutdown(self, rnd: DrillRound, timeout: float | None = None,
                        wait: bool = True) -> dict:
        if rnd.state is RoundState.ACTIVE:
            rnd.state = RoundState.SHUTTING_DOWN
        if rnd.close_task is None:
            rnd.close_task = asyncio.create_task(self._close_round(rnd))
        if wait:
            if timeout is None:
                await asyncio.shield(rnd.close_task)
            else:
                await asyncio.wait_for(asyncio.shield(rnd.close_task), timeout)
        return rnd.describe()

    async def _close_round(self, rnd: DrillRound):
        # Close the round core: settles in-flight packages (cancelled or
        # unknown), then cancels the failover task and waits for the
        # connections/readers to be gone.
        await rnd.core.close()
        rnd.state = RoundState.CLOSED
        if rnd.staged_reserved:
            await self.baseline.release_quota(rnd.staged_reserved)
            rnd.staged_reserved = 0
        async with self._lock:
            if self.current is rnd:
                self.current = None
        log.info("drill round %s closed and reclaimed", rnd.round_id)

    async def close_all(self):
        self.closed = True
        rnd = self.current
        if rnd is not None:
            await self._shutdown(rnd, timeout=10.0, wait=False)
            if rnd.close_task is not None:
                try:
                    await asyncio.wait_for(asyncio.shield(rnd.close_task), 10)
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    pass
