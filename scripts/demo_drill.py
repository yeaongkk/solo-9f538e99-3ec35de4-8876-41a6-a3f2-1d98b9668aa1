#!/usr/bin/env python3
"""End-to-end drill driver. Assumes the three services are up, either via
`scripts/run_local.sh` or `docker compose up` (same published ports).

Phase 1 (GOAWAY):  old endpoint withholds receipts, 6 packages upload
                   concurrently over the single shared h2 connection, then
                   the old endpoint sends one GOAWAY with the last processed
                   stream id. In-flight streams above it are retransmitted
                   once to the new endpoint; the rest keep waiting and are
                   completed when the withheld receipts are released.
Phase 2 (drop):    the now-active endpoint withholds, then drops the
                   connection: unreceipted packages come back "unknown".

Usage:  python3 scripts/demo_drill.py [--gateway URL] [--old URL] [--new URL]
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sys
import time

import httpx

KiB = 1024


def make_body(tag: str, size: int) -> str:
    return (tag * (size // len(tag) + 1))[:size]


async def post_doc(client, base, doc_id, body):
    resp = await client.post(f"{base}/docs",
                             json={"id": doc_id, "body": body}, timeout=60)
    return resp.status_code, resp.json()


async def wait_until(fn, what, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await fn():
            return
        await asyncio.sleep(0.1)
    raise TimeoutError(f"timed out waiting for: {what}")


def show(title, obj):
    print(f"\n=== {title} ===")
    print(json.dumps(obj, indent=2, ensure_ascii=False))


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gateway", default="http://127.0.0.1:8000")
    ap.add_argument("--old", default="http://127.0.0.1:19001")
    ap.add_argument("--new", default="http://127.0.0.1:19002")
    args = ap.parse_args()
    run = str(int(time.time()))[-6:]

    async with httpx.AsyncClient() as client:
        await client.post(f"{args.gateway}/gateway/reset")
        for url in (args.old, args.new):
            await client.post(f"{url}/control/reset")

        # ------------------------------------------------ phase 1: GOAWAY
        print(f"\n########## phase 1: GOAWAY drill (run id {run}) ##########")
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": True})
        specs = [(f"p{run}-{i}", make_body(f"pkg{i}-", 4 * KiB))
                 for i in range(1, 7)]
        tasks = {doc_id: asyncio.create_task(post_doc(client, args.gateway,
                                                      doc_id, body))
                 for doc_id, body in specs}

        async def six_inflight():
            s = (await client.get(f"{args.gateway}/gateway/stats")).json()
            return sum(1 for p in s["packages"].values()
                       if p["state"] == "inflight") >= 6

        await wait_until(six_inflight, "6 packages in flight")
        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        print("6 packages in flight on the shared h2 connection, "
              f"staged={stats['staging']['current_bytes']}B "
              f"(receipts withheld at receiver-old)")
        await asyncio.sleep(0.5)  # let receiver-old process a few streams

        resp = await client.post(f"{args.old}/control/goaway", json={})
        print("GOAWAY sent by receiver-old:", resp.json())

        # A fresh package with quota available goes to the new endpoint
        # even while the old streams' receipts are still pending.
        fresh = asyncio.create_task(
            post_doc(client, args.gateway, f"p{run}-fresh",
                     make_body("fresh-", 1 * KiB)))
        await asyncio.sleep(1.0)
        print("fresh package result:", (await fresh)[1])

        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": False})
        released = await client.post(f"{args.old}/control/release")
        print("released withheld receipts:", released.json())

        results = {doc_id: (await t)[1] for doc_id, t in tasks.items()}
        show("upload results", results)

        # --------------------------------------------- phase 2: disconnect
        print("\n########## phase 2: connection drop drill ##########")
        await client.post(f"{args.new}/control/withhold",
                          json={"enabled": True})
        specs2 = [(f"q{run}-{i}", make_body(f"drop{i}-", 2 * KiB))
                  for i in range(1, 3)]
        tasks2 = {doc_id: asyncio.create_task(post_doc(client, args.gateway,
                                                       doc_id, body))
                  for doc_id, body in specs2}
        await asyncio.sleep(0.5)
        closed = await client.post(f"{args.new}/control/disconnect")
        print("active endpoint dropped its connections:", closed.json())
        results2 = {doc_id: (await t)[1] for doc_id, t in tasks2.items()}
        show("upload results after drop", results2)

        # ------------------------------------------------------ verification
        overview = (await client.get(f"{args.gateway}/gateway/overview")).json()
        show("gateway + receivers overview", overview)

        ok = True
        archives = {}
        for name, url in (("receiver-old", args.old), ("receiver-new", args.new)):
            s = (await client.get(f"{url}/stats")).json()
            for doc_id, info in s["packages"].items():
                archives.setdefault(doc_id, []).append(
                    (name, info["count"], info["sha256"]))
        for doc_id, body in specs + specs2:
            entries = archives.get(doc_id, [])
            total = sum(c for _, c, _ in entries)
            want = hashlib.sha256(body.encode()).hexdigest()
            good = total == 1 and all(want in hashes for _, _, hashes in entries)
            ok &= good
            print(f"  {doc_id}: archived {total}x -> "
                  f"{[(n, c) for n, c, _ in entries]} "
                  f"sha256 {'OK' if good else 'MISMATCH'}")
        peak = overview["gateway"]["staging"]["peak_bytes"]
        cur = overview["gateway"]["staging"]["current_bytes"]
        print(f"\ngateway staging peak={peak}B current={cur}B")
        unknown = [d for d, r in (results | results2).items()
                   if r["status"] == "unknown"]
        print(f"unknown results (expected: the 2 dropped): {sorted(unknown)}")
        if not ok or cur != 0 or len(unknown) != 2:
            print("\nDRILL FAILED")
            sys.exit(1)
        print("\nDRILL OK")


if __name__ == "__main__":
    asyncio.run(main())
