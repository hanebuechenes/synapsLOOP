import hashlib
import json
import math
import os
import random
from typing import Any, Dict

def build_control_bundle(bundle_dir: str, category: str, seed: int, ppqn: int = 96, bars: int = 4) -> Dict[str, Any]:
    os.makedirs(bundle_dir, exist_ok=True)
    rng = random.Random(seed)

    steps = bars * 16
    gate_lane = [
        1 if (i % 4 == 0 or (category in ("rhythm", "bass") and rng.random() < 0.28)) else 0
        for i in range(steps)
    ]
    cv_pitch = [round(rng.uniform(-2.0, 2.0), 4) if g else 0.0 for i, g in enumerate(gate_lane)]
    cv_mod = [
        round(0.5 + 0.5 * math.sin((i / max(1, steps)) * 6.2831853 + (seed % 7)), 4)
        for i in range(steps)
    ]

    midi_events = []
    for i, g in enumerate(gate_lane):
        if g:
            tick = i * (ppqn // 4)
            note = 36 + (rng.choice([0, 3, 5, 7, 10, 12]) if category != "rhythm" else 0)
            midi_events.append({"tick": tick, "type": "note_on", "ch": 1, "note": note, "vel": rng.randint(70, 120)})
            midi_events.append({"tick": tick + (ppqn // 8), "type": "note_off", "ch": 1, "note": note, "vel": 0})

    control_payload = {
        "schema": "synapsloop.control.v1",
        "category": category,
        "seed": seed,
        "ppqn": ppqn,
        "bars": bars,
        "lanes": {
            "gate": gate_lane,
            "cv_1v_oct": cv_pitch,
            "cv_mod": cv_mod,
        },
        "midi_events": midi_events,
    }

    payload_path = os.path.join(bundle_dir, "control_bundle.json")
    with open(payload_path, "w", encoding="utf-8") as f:
        json.dump(control_payload, f, indent=2, sort_keys=True)

    h = hashlib.sha256()
    with open(payload_path, "rb") as f:
        h.update(f.read())
    digest = h.hexdigest()

    signals = ["midi", "cv_1v_oct", "cv_mod", "gate"]
    manifest = {
        "bundle_uid": os.path.basename(bundle_dir),
        "payload": "control_bundle.json",
        "sha256": digest,
        "contains_audio": False,
        "signals": signals,
    }
    with open(os.path.join(bundle_dir, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, sort_keys=True)

    return {"sha256": digest, "signals": signals, "manifest": manifest}
