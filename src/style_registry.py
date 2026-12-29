from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

DEFAULT_STYLES_DIR = Path("/opt/synapsLOOP/config/styles")
FALLBACK_PROFILES = ("hypnotic", "kinetic", "chaotic")


def styles_dir() -> Path:
    env_dir = os.environ.get("SYNAPS_STYLES_DIR", "").strip()
    return Path(env_dir) if env_dir else DEFAULT_STYLES_DIR


def load_styles() -> list[dict[str, Any]]:
    path = styles_dir() / "styles.json"
    if not path.is_file():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    rows = data.get("styles", []) if isinstance(data, dict) else data
    return sorted(
        [r for r in rows if isinstance(r, dict) and r.get("id")],
        key=lambda r: int(r.get("rank", 9999)),
    )


def load_quarantine() -> dict[str, dict[str, Any]]:
    path = styles_dir() / "quarantine.json"
    if not path.is_file():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {}


def active_styles(loop_profile: str | None = None) -> list[dict[str, Any]]:
    qmap = load_quarantine()
    rows = [s for s in load_styles() if s["id"] not in qmap and s.get("enabled", True)]
    if loop_profile:
        lp = loop_profile.strip().lower()
        filtered = [s for s in rows if str(s.get("loop_profile", "")).lower() == lp]
        if filtered:
            return filtered
    return rows


def resolve_style(preferred_id: str | None = None, loop_profile: str | None = None) -> dict[str, Any]:
    qmap = load_quarantine()
    all_rows = load_styles()
    by_id = {s["id"]: s for s in all_rows}

    if preferred_id and preferred_id in by_id:
        cand = by_id[preferred_id]
        if preferred_id not in qmap and cand.get("enabled", True):
            return cand

    pool = active_styles(loop_profile=loop_profile)
    if pool:
        return pool[0]

    any_active = active_styles()
    if any_active:
        return any_active[0]

    fallback_lp = (loop_profile or "hypnotic").lower()
    if fallback_lp not in FALLBACK_PROFILES:
        fallback_lp = "hypnotic"
    return {
        "id": "deep_techno",
        "label": "Deep Techno (Fallback)",
        "rank": 9999,
        "enabled": True,
        "loop_profile": fallback_lp,
        "roles": ["synth", "dub_chord", "rhythm"],
        "dsp_projection": {"roles": ["synth", "dub_chord", "rhythm"], "allow_fx_fallback": False},
    }


def is_quarantined(style_id: str) -> bool:
    return style_id in load_quarantine()
