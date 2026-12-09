"""Sleigh Relay starter client.

Python 3.10+, standard library only. You may rewrite it in any language: the
relay speaks HTTP(S) + JSON. API.md documents what Silent Night needs. Notes for
each later shift are released when you clear the one before it:

  python relay_client.py --url https://<relay-host> --launch-key DR1-... --stage 1
  python relay_client.py --url https://<relay-host> --launch-key DR1-... --notes
"""
from __future__ import annotations

import aiohttp
import argparse
import asyncio
import asynciolimiter
import datetime
import hashlib
import json
import os
import time
import uuid

if os.path.isfile(".env"):
    from dotenv import load_dotenv
    load_dotenv()

class Relay:
    def __init__(self, base: str, launch_key: str) -> None:
        self.base = base.rstrip("/")
        self.launch_key = launch_key
        self.access_token = ""
        self.refresh_token = ""
        self.limiter = asynciolimiter.Limiter(4)

    async def request(self, method: str, path: str, body: dict | None = None, headers: dict | None = None):
        data = json.dumps(body).encode() if body is not None else None
        initial_headers = headers.copy() if headers is not None else {}
        while True:
            headers = initial_headers.copy()
            headers["Content-Type"] = "application/json"
            if self.access_token:
                headers["Authorization"] = f"Bearer {self.access_token}"
            try:
                await self.limiter.wait()
                timeout = aiohttp.ClientTimeout(total=30)
                status = 200
                out = {}
                async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                    if method == "POST":
                        async with session.post(self.base + path, data=data) as r:
                            status, out = r.status, json.loads(await r.read() or b"{}")
                    elif method == "GET":
                        async with session.get(self.base + path) as r:
                            status, out = r.status, json.loads(await r.read() or b"{}")
                    else:
                        raise ValueError(f"Unsupported method: {method}")
                if status == 401 and out["error"] == "token_expired":
                    await self.refresh()
                else:
                    return status, out
            except aiohttp.ClientResponseError as e:
                return e.code, e.read()

    async def login(self) -> None:
        status, out = await self.request("POST", "/v1/auth/login", {"launch_key": self.launch_key})
        if status != 200:
            raise SystemExit(f"login failed: {out}")
        self.access_token = out["access_token"]
        self.refresh_token = out["refresh_token"]

    async def refresh(self) -> None:
        status, out = await self.request("POST", "/v1/auth/refresh", {"refresh_token": self.refresh_token})
        if status == 400 and out["error"] == "refresh_too_early":
            print("Refreshed too early")
            return
        if status != 200:
            raise SystemExit(f"{status} refresh failed: {out}")
        print("refresh", out)
        self.access_token = out["access_token"]
        self.refresh_token = out["refresh_token"]


def checksum(nonce: str, item_id: str, payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(f"{nonce}:{item_id}:{canonical}".encode()).hexdigest()


async def process_delivery(delivery, run_id, nonce, relay):
    # wait until the delivery may be acknowledged
    wait = delivery["not_before"] - time.time()
    if wait > 0:
        await asyncio.sleep(wait)
    body = {"item_id": delivery["id"], "checksum": checksum(nonce, delivery["id"], delivery["payload"])}
    status, out = await relay.request("POST", f"/v1/runs/{run_id}/acks", body,
                                {"Idempotency-Key": str(uuid.uuid4())})

    print("ack", delivery["id"], delivery["seq"], status, out, ts_to_datetime(out["server_time"]) if "server_time" in out else "")


def ts_to_datetime(ts):
    dt = datetime.datetime.fromtimestamp(ts)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", type=int, default=1)
    ap.add_argument("--notes", action="store_true", help="print the notes for every shift you have unlocked")
    args = ap.parse_args()

    url = "https://mini-ctf-relay.csit-events.sg"
    launch_key = os.getenv("LAUNCH_KEY")

    relay = Relay(url, launch_key)
    if args.notes:                      # read with the launch key: no login, so no running session is disturbed
        status, guide = await relay.request("GET", "/v1/guide", headers={"X-Launch-Key": launch_key})
        notes = guide.get("notes", []) if status == 200 else []
        print("\n\n".join(n["markdown"] for n in notes) or "No shift notes yet: clear Silent Night first.")
        return
    await relay.login()

    status, run = await relay.request("POST", "/v1/runs", {"stage": args.stage})
    if status != 201:
        raise SystemExit(f"could not start stage: {run}")
    run_id, nonce = run["run_id"], run["nonce"]
    print(f"run {run_id} started, ends at {ts_to_datetime(run["ends_at"])}")

    cursor = 0
    async with asyncio.TaskGroup() as tg:
        while True:
            status, feed = await relay.request("GET", f"/v1/runs/{run_id}/feed?cursor={cursor}")

            if status != 200:
                print("feed error:", status, feed)
                break

            for delivery in feed["items"]:
                print("recv", delivery["id"], delivery["seq"], ts_to_datetime(delivery["not_before"]), ts_to_datetime(delivery["due_by"]))
                tg.create_task(process_delivery(delivery, run_id, nonce, relay))

            cursor = feed["next_cursor"]

            status, state = await relay.request("GET", f"/v1/runs/{run_id}")
            if status == 200 and state.get("status") != "running":
                print("run finished:", state)
                break


if __name__ == "__main__":
    asyncio.run(main())
