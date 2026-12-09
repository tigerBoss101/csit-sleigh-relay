import datetime
import hashlib
import json


def checksum(nonce: str, item_id: str, payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(f"{nonce}:{item_id}:{canonical}".encode()).hexdigest()


def ts_to_datetime(ts):
    dt = datetime.datetime.fromtimestamp(ts)
    return dt.strftime("%Y-%m-%d %H:%M:%S")
