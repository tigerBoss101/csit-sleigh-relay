import aiohttp
import asyncio
import asynciolimiter
import json
import jwt
import time
import uuid
from utils import checksum, ts_to_time

class Relay:

    DISPATCH_JITTER = 0.2

    def __init__(self, base: str, launch_key: str, stage: int) -> None:
        self.base = base.rstrip("/")
        self.launch_key = launch_key
        self.stage = stage

        self.access_token = ""
        self.refresh_token = ""

        self.clock_offset = 0.0
        self.refresh_at = 0.0
        self.closed_until = 0.0
        self.refresh_lock = asyncio.Lock()
        self.limiter = asynciolimiter.StrictLimiter(3)

    def now(self):
        return time.time() + self.clock_offset

    async def send(self, method: str, path: str, body: dict | None = None, headers: dict | None = None, token: str | None = None):
        headers = dict(headers or {})
        data = json.dumps(body).encode() if body is not None else None

        if token is not None:
            headers["Authorization"] = f"Bearer {token}"

        while True:
            await asyncio.sleep(self.closed_until - self.now())
            await self.limiter.wait()
            if self.now() >= self.closed_until:
                break

        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            async with session.request(method, self.base + path, data=data) as r:
                status, out = r.status, json.loads(await r.read() or b"{}")
                if status in (429, 503):
                    retry_after = int(r.headers.get("Retry-After"))
                    self.closed_until = self.now() + retry_after
                    print("line closed", ts_to_time(self.now()), ts_to_time(self.closed_until))
        if "server_time" in out:
            self.clock_offset = out["server_time"] - time.time()
        return status, out

    async def request(self, method: str, path: str, body: dict | None = None, headers: dict | None = None):
        if self.now() >= self.refresh_at and not self.refresh_lock.locked():
            await self.refresh(self.access_token)

        while True:
            status, out = await self.send(method, path, body, headers, self.access_token)
            if status == 401 and out.get("error") == "token_expired":
                await self.refresh(self.access_token)
                continue
            elif status in (429, 503):
                continue
            return status, out

    def decode_token(self, token: str) -> dict:
        return jwt.decode(token.encode(), options={"verify_signature": False})

    def store_tokens(self, out) -> None:
        self.access_token = out["access_token"]
        self.refresh_token = out["refresh_token"]
        access_token_data = self.decode_token(self.access_token)
        self.refresh_at = access_token_data["exp"] - 0.1 * (access_token_data["exp"] - access_token_data["iat"])

    def display_tokens(self) -> None:
        access_token_data = self.decode_token(self.access_token)
        refresh_token_data = self.decode_token(self.refresh_token)
        print("Access Token:", {"iat": ts_to_time(access_token_data["iat"]), "exp": ts_to_time(access_token_data["exp"])})
        print("Refresh Token:", {"iat": ts_to_time(refresh_token_data["iat"]), "exp": ts_to_time(refresh_token_data["exp"])})

    async def login(self) -> None:
        status, out = await self.send("POST", "/v1/auth/login", {"launch_key": self.launch_key})
        if status != 200:
            raise SystemExit(f"login failed: {out}")
        self.store_tokens(out)

        print("login", ts_to_time(out["server_time"]))
        self.display_tokens()

    async def refresh(self, old_token: str) -> None:
        if self.access_token != old_token:
            return

        # For subsequent coroutines
        if self.refresh_lock.locked():
            async with self.refresh_lock:
                pass
            return

        # For first coroutine
        async with self.refresh_lock:
            status, out = await self.request("POST", "/v1/auth/refresh", {"refresh_token": self.refresh_token})

            if status == 400 and out["error"] == "refresh_too_early" or status == 429 or status >= 500:
                print("Refreshed too early", ts_to_time(self.now()))
            elif status != 200:
                raise SystemExit(f"{status} refresh failed: {out}")
            else:
                self.store_tokens(out)
                print("refresh", ts_to_time(out["server_time"]))
                self.display_tokens()

    async def abandon(self):
        status, out = await self.request("DELETE", f"/v1/runs/{self.run_id}")
        print(status, out)
        print("abandoning run", self.run_id)

    async def process_delivery(self, delivery):
        # wait until the delivery may be acknowledged
        wait = delivery["not_before"] - self.now()
        if delivery["due_by"] - self.now() > Relay.DISPATCH_JITTER:
            wait += Relay.DISPATCH_JITTER
        if wait > 0:
            await asyncio.sleep(wait)
        body = {"item_id": delivery["id"], "checksum": checksum(self.nonce, delivery["id"], delivery["payload"])}
        status, out = await self.request("POST", f"/v1/runs/{self.run_id}/acks", body,
                                    {"Idempotency-Key": str(uuid.uuid4())})
        server_time = ts_to_time(out["server_time"] if "server_time" in out else self.now())

        print("ack", server_time, delivery["id"], delivery["seq"], status, out)

    async def get_notes(self) -> str:
        status, guide = await self.send("GET", "/v1/guide", headers={"X-Launch-Key": self.launch_key})
        notes = guide.get("notes", []) if status == 200 else []
        return "\n\n".join(n["markdown"] for n in notes) or "No shift notes yet: clear Silent Night first."

    async def start_run(self) -> None:    
        status, run = await self.request("POST", "/v1/runs", {"stage": self.stage})
        if status != 201:
            raise SystemExit(f"could not start stage: {run}")
        self.run_id, self.nonce = run["run_id"], run["nonce"]
        print(f"run {self.run_id} started at {ts_to_time(self.now())}, ends at {ts_to_time(run["ends_at"])}")

        cursor = 0
        errored = False
        async with asyncio.TaskGroup() as tg:
            while True:
                status, feed = await self.request("GET", f"/v1/runs/{self.run_id}/feed?cursor={cursor}")

                if "server_time" in feed:
                    self.clock_offset = time.time() - feed["server_time"]

                if status != 200:
                    errored = True
                    if feed.get("error") != "run_complete":
                        print("feed error:", status, feed)
                    break

                for delivery in feed["items"]:
                    print("recv", ts_to_time(self.now()), delivery["id"], delivery["seq"], ts_to_time(delivery["not_before"]), ts_to_time(delivery["due_by"]))
                    tg.create_task(self.process_delivery(delivery))

                cursor = feed["next_cursor"]

        if not errored and self.now() < run["ends_at"]:
            await asyncio.sleep(run["ends_at"] - self.now())

        code, state = await self.request("GET", f"/v1/runs/{self.run_id}")
        status = state["status"]
        if code != 200 or status == "failed":
            print("run failed:", state)
        elif status == "running":
            print("run unfinished:", state)
            await self.abandon()
        elif state["status"] == "passed":
            print("run finished:", state)
