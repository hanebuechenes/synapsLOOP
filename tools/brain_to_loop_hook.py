import json
import os
import re
import urllib.request
from typing import Optional

LOOP_API_URL = os.environ.get("SYNAPSLOOP_API_URL", "http://127.0.0.1:8098").rstrip("/")

def map_category(raw: Optional[str]) -> str:
    s = (raw or "").lower()
    if re.search(r"(chord|dub|harm)", s):
        return "dub_chord"
    if re.search(r"(melod|lead|arp)", s):
        return "melody"
    if re.search(r"(bass|sub)", s):
        return "bass"
    if re.search(r"(cv|mod|lfo|ctrl)", s):
        return "cv_mod"
    return "rhythm"

def enqueue_loop_job(
    request_key: str,
    seed: int,
    category: Optional[str] = None,
    bars: int = 4,
    ppqn: int = 96,
    source_schema: str = "synapsBrain",
    source_brain_id: Optional[str] = None,
    timeout_sec: float = 3.0,
) -> bool:
    payload = {
        "request_key": request_key,
        "source_schema": source_schema,
        "source_brain_id": source_brain_id,
        "category": map_category(category),
        "seed": int(seed),
        "ppqn": int(ppqn),
        "bars": max(1, min(64, int(bars))),
    }
    req = urllib.request.Request(
        f"{LOOP_API_URL}/api/jobs",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        return 200 <= resp.status < 300
