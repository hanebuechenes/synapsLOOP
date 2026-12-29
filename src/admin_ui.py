import html
import json
import os
import subprocess
from pathlib import Path
from fastapi import Request, FastAPI, Form, HTTPException, Query
from fastapi.responses import Response, FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel
from db import PG_DSN, PG_SCHEMA, get_conn
from link_worker import run_link_cycle
from bundle_solver import solve_track_bundles
from patterns.worker import run_pattern_cycle

app = FastAPI(title="synapsLOOP Console (synapsMASTER Style)")

BUNDLES_ROOT = os.path.realpath(os.environ.get("SYNAPSLOOP_BUNDLES", "/opt/synapsLOOP/data/bundles"))
BASE_PATH = Path("/opt/synapsLOOP")
ALLOWED_UNITS = (
    "synapsloop-admin.service",
    "synapsloop-worker.service",
    "synapsloop-link-worker.service",
    "synapsloop-bundle-solver.service",
    "synapsloop-pattern-worker.service",
)

class EnqueueRequest(BaseModel):
    request_key: str
    source_schema: str | None = None
    source_brain_id: str | None = None
    category: str = "rhythm"
    seed: int = 1337
    ppqn: int = 96
    bars: int = 4

class ControlLoopRequest(BaseModel):
    name: str
    control_type: str = "cv_mod"
    target_param: str = "cutoff"
    bars: int = 4
    polarity: str = "bipolar"
    curve_json: list[float] = [0.0, 0.5, 1.0, 0.5]

class InterlockRunRequest(BaseModel):
    limit_loops: int = 120

class BundleSolveRequest(BaseModel):
    limit_bundles: int = 24

def _safe_bundle_file(bundle_uid: str, filename: str) -> str:
    if filename not in ("manifest.json", "control_bundle.json"):
        raise HTTPException(status_code=400, detail="Invalid filename")
    base = os.path.realpath(os.path.join(BUNDLES_ROOT, bundle_uid))
    if not base.startswith(BUNDLES_ROOT + os.sep):
        raise HTTPException(status_code=400, detail="Invalid bundle_uid")
    target = os.path.realpath(os.path.join(base, filename))
    if not target.startswith(base + os.sep) or not os.path.isfile(target):
        raise HTTPException(status_code=404, detail="File not found")
    return target

def _read_env_file() -> dict[str, str]:
    env_path = BASE_PATH / "config/synapsloop.env"
    data: dict[str, str] = {}
    if env_path.is_file():
        for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
            s = line.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            k, v = s.split("=", 1)
            data[k.strip()] = v.strip()
    return data

def _unit_info(unit: str) -> dict:
    try:
        p = subprocess.run(
            [
                "systemctl",
                "show",
                unit,
                "--no-page",
                "-p",
                "ActiveState,SubState,MainPID,ExecStart,FragmentPath,MemoryCurrent,CPUUsageNSec",
            ],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        kv = {}
        for line in p.stdout.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                kv[k] = v
        exec_cmd = kv.get("ExecStart", "")
        if "argv[]=" in exec_cmd:
            exec_cmd = exec_cmd.split("argv[]=", 1)[1].split(" ; ", 1)[0]
        mem_raw = kv.get("MemoryCurrent", "")
        mem_mb = f"{int(mem_raw) / (1024*1024):.1f} MB" if mem_raw.isdigit() else "n/a"
        cpu_raw = kv.get("CPUUsageNSec", "")
        cpu_s = f"{int(cpu_raw) / 1e9:.2f}s" if cpu_raw.isdigit() else "n/a"
        return {
            "unit": unit,
            "active": kv.get("ActiveState", "unknown"),
            "sub": kv.get("SubState", ""),
            "pid": kv.get("MainPID", "0"),
            "exec": exec_cmd,
            "mem": mem_mb,
            "cpu": cpu_s,
        }
    except Exception as exc:
        return {"unit": unit, "active": "error", "sub": str(exc), "pid": "0", "exec": "", "mem": "n/a", "cpu": "n/a"}

def _script_inventory() -> list[dict]:
    items = [
        ("src/worker.py", "Claimt loop_jobs per FOR UPDATE SKIP LOCKED, baut control_bundle.json + manifest.json, SHA256, contains_audio=FALSE"),
        ("src/bundle_builder.py", "gate[i] = 1 if (i%4==0 or (cat in rhythm,bass & rng<0.28)); cv_mod = 0.5 + 0.5*sin(2*pi*i/steps + seed%7); note = 36 + scale_pick"),
        ("src/link_worker.py", "lag = ((|s1-s2| % 16) - 8); compat = 0.5 + 0.5*cos(|s1%360 - s2%360|*deg2rad); mask = 0.35 (same_role) else 0.08"),
        ("src/bundle_solver.py", "Baut track_bundles (BPM 130) aus rhythm/bass/melody UIDs + score = 0.65 + (seed%35)/100 + manifest_sha256"),
        ("src/db.py", "psycopg3 dict_row Pool/Context mit SET search_path TO synapsloop, public"),
        ("src/admin_ui.py", "FastAPI/Uvicorn Console auf 127.0.0.1:8098 (Jobs, Bundles, Interlock, Track-Bundles, Inventar, File-API)"),
        ("tools/brain_to_loop_hook.py", "Idempotenter HTTP-Producer (POST /api/jobs) mit Rollen-Mapping (dub_chord, melody, bass, cv_mod, rhythm)"),
    ]
    out = []
    for rel, desc in items:
        fp = BASE_PATH / rel
        out.append({
            "path": rel,
            "exists": fp.is_file(),
            "size": fp.stat().st_size if fp.is_file() else 0,
            "desc": desc,
        })
    return out

@app.post("/api/jobs")
def api_enqueue(req: EnqueueRequest):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {PG_SCHEMA}.loop_jobs
                    (request_key, source_schema, source_brain_id, category, seed, ppqn, bars)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (request_key) DO NOTHING;
                """,
                (req.request_key, req.source_schema, req.source_brain_id, req.category, req.seed, req.ppqn, req.bars),
            )
    return {"ok": True, "request_key": req.request_key}

@app.post("/api/jobs/retry-failed")
def api_retry_failed():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {PG_SCHEMA}.loop_jobs
                SET status = 'queued', error_msg = NULL, locked_by = NULL, locked_at = NULL, updated_at = now()
                WHERE status = 'failed';
                """
            )
            count = cur.rowcount or 0
    return {"ok": True, "requeued": count}

@app.get("/api/loops")
def api_loops(category: str | None = None, q: str | None = None, limit: int = Query(100, ge=1, le=500)):
    clauses, params = [], []
    if category:
        clauses.append("j.category = %s")
        params.append(category)
    if q:
        clauses.append("(b.bundle_uid ILIKE %s OR j.request_key ILIKE %s)")
        params.extend([f"%{q}%", f"%{q}%"])
    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    params.append(limit)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT b.bundle_uid, b.version, b.signals, b.contains_audio, b.sha256, b.storage_path,
                       b.promoted, b.promoted_at, j.category, j.seed, j.ppqn, j.bars, j.request_key, j.source_schema
                FROM {PG_SCHEMA}.loop_bundles b
                JOIN {PG_SCHEMA}.loop_jobs j ON j.id = b.job_id
                {where_sql}
                ORDER BY b.id DESC LIMIT %s;
                """,
                params,
            )
            rows = cur.fetchall()
    return {"schema": PG_SCHEMA, "loops": rows}

@app.get("/api/interlock")
def api_interlock(limit: int = Query(100, ge=1, le=500)):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.loop_links ORDER BY compat_score DESC, id DESC LIMIT %s;", (limit,))
            links = cur.fetchall()
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.control_loops ORDER BY id DESC LIMIT 100;")
            controls = cur.fetchall()
    return {"schema": PG_SCHEMA, "links": links, "control_loops": controls}

@app.post("/api/interlock/run")
def api_interlock_run(limit_loops: int | None = Query(default=None, ge=1, le=500), body: InterlockRunRequest | None = None):
    eff = limit_loops if limit_loops is not None else (body.limit_loops if body else 120)
    return {"ok": True, "upserts": run_link_cycle(limit_loops=eff)}

@app.get("/api/bundles")
def api_bundles(limit: int = Query(100, ge=1, le=500)):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.track_bundles ORDER BY bundle_score DESC, updated_at DESC LIMIT %s;", (limit,))
            bundles = cur.fetchall()
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.pinned_bundles ORDER BY pinned_at DESC;")
            pinned = cur.fetchall()
    return {"schema": PG_SCHEMA, "bundles": bundles, "pinned": pinned}

@app.post("/api/bundles/solve")
def api_bundles_solve(limit_bundles: int | None = Query(default=None, ge=1, le=200), body: BundleSolveRequest | None = None):
    eff = limit_bundles if limit_bundles is not None else (body.limit_bundles if body else 24)
    return {"ok": True, "solved": solve_track_bundles(limit_bundles=eff)}

@app.post("/api/bundles/{bundle_id}/pin")
def api_bundle_pin(bundle_id: str, reason: str = "ui_pin"):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {PG_SCHEMA}.pinned_bundles (bundle_id, reason)
                VALUES (%s, %s)
                ON CONFLICT (bundle_id) DO UPDATE SET reason = EXCLUDED.reason, pinned_at = now();
                """,
                (bundle_id, reason),
            )
    return {"ok": True, "bundle_id": bundle_id, "pinned": True}

@app.get("/api/bundles/promoted")
def api_promoted():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.v_promoted_bundles ORDER BY promoted_at DESC LIMIT 200;")
            rows = cur.fetchall()
    return {"schema": PG_SCHEMA, "bundles": rows}

@app.post("/api/bundles/{bundle_uid}/promote")
def api_promote(bundle_uid: str):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {PG_SCHEMA}.loop_bundles
                SET promoted = TRUE, promoted_at = COALESCE(promoted_at, now())
                WHERE bundle_uid = %s;
                """,
                (bundle_uid,),
            )
    return {"ok": True, "bundle_uid": bundle_uid}

@app.get("/api/bundles/{bundle_uid}/files/{filename}")
def api_bundle_file(bundle_uid: str, filename: str):
    path = _safe_bundle_file(bundle_uid, filename)
    return FileResponse(path, media_type="application/json", filename=filename)

@app.post("/api/control-loops")
def api_control_loop_create(req: ControlLoopRequest):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {PG_SCHEMA}.control_loops (name, control_type, target_param, bars, polarity, curve_json)
                VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (name) DO UPDATE
                SET control_type = EXCLUDED.control_type, target_param = EXCLUDED.target_param,
                    bars = EXCLUDED.bars, polarity = EXCLUDED.polarity, curve_json = EXCLUDED.curve_json;
                """,
                (req.name, req.control_type, req.target_param, req.bars, req.polarity, json.dumps(req.curve_json)),
            )
    return {"ok": True, "name": req.name}

@app.get("/api/units/{unit}/logs")
def api_unit_logs(unit: str, lines: int = Query(40, ge=5, le=200)):
    if unit not in ALLOWED_UNITS:
        raise HTTPException(status_code=404, detail="Unit not allowed")
    p = subprocess.run(
        ["journalctl", "-u", unit, "-n", str(lines), "--no-pager", "-o", "short-iso"],
        capture_output=True, text=True, timeout=5, check=False,
    )
    return JSONResponse({"unit": unit, "logs": p.stdout})

@app.post("/units/{unit}/{action}")
def form_unit_action(unit: str, action: str, tab: str = "workers"):
    if unit not in ALLOWED_UNITS or action not in ("start", "stop", "restart"):
        raise HTTPException(status_code=400, detail="Invalid unit or action")
    if unit == "synapsloop-admin.service" and action == "stop":
        return RedirectResponse(url=f"/?tab={tab}", status_code=303)
    subprocess.run(["systemctl", action, unit], check=False, timeout=10)
    return RedirectResponse(url=f"/?tab={tab}", status_code=303)

def _render_overview_gen_pills() -> str:
    cfg = _load_loop_config() if '_load_loop_config' in globals() else {}
    disabled = set(cfg.get('disabled_generators') or [])
    gdir = Path('/opt/synapsLOOP/src/patterns/generators')
    files = sorted([f.name for f in gdir.iterdir() if f.is_file() and f.suffix == '.py']) if gdir.exists() else []
    if not files:
        return "<div class='muted' style='margin-top:8px'>Keine Generator-Dateien in src/patterns/generators</div>"
    pills = ''.join(
        f"<form method='post' action='/patterns/toggle_generator' style='display:inline;margin:0'>"
        f"<input type='hidden' name='name' value='{html.escape(g)}' />"
        f"<input type='hidden' name='return_tab' value='overview' />"
        f"<button type='submit' class='gen-pill {'off' if g in disabled else ''}'>{'AUS' if g in disabled else 'AN'}: {html.escape(g)}</button></form>"
        for g in files
    )
    return f"<div style='margin-top:10px'><div class='muted' style='margin-bottom:4px'>Generator-Skripte (Klick = AN/AUS):</div>{pills}</div>"


@app.get("/favicon.ico")
def favicon():
    svg = (
        "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 32 32\">"
        "<rect width=\"32\" height=\"32\" rx=\"7\" fill=\"#0d131c\"/>"
        "<circle cx=\"10\" cy=\"16\" r=\"4\" fill=\"#22d3ee\"/>"
        "<circle cx=\"22\" cy=\"10\" r=\"3.5\" fill=\"#34d399\"/>"
        "<circle cx=\"22\" cy=\"22\" r=\"3.5\" fill=\"#a78bfa\"/>"
        "<path d=\"M13.5 14.2 19 11.4M13.5 17.8 19 20.6\" stroke=\"#e2e8f0\" stroke-width=\"2\" stroke-linecap=\"round\"/>"
        "</svg>"
    )
    return Response(content=svg, media_type="image/svg+xml")

@app.get("/", response_class=HTMLResponse)
def index(tab: str = "overview", status: str = "", category: str = "", q: str = "", logs_unit: str = ""):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT status, count(*) AS cnt FROM {PG_SCHEMA}.loop_jobs GROUP BY status;")
            stats = {r["status"]: int(r["cnt"]) for r in cur.fetchall()}
            cur.execute(f"SELECT j.category, count(*) AS cnt FROM {PG_SCHEMA}.loop_jobs j GROUP BY j.category ORDER BY cnt DESC;")
            cat_stats = [(r["category"], int(r["cnt"])) for r in cur.fetchall()]
            cur.execute(f"SELECT count(*) AS total, count(*) FILTER (WHERE contains_audio) AS leak, count(*) FILTER (WHERE promoted) AS prom FROM {PG_SCHEMA}.loop_bundles;")
            b_meta = cur.fetchone()
            cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.loop_links;")
            link_total = int(cur.fetchone()["cnt"])
            cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.control_loops;")
            ctrl_total = int(cur.fetchone()["cnt"])
            cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.track_bundles;")
            tb_total = int(cur.fetchone()["cnt"])
            cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.pinned_bundles;")
            pin_total = int(cur.fetchone()["cnt"])

            job_clauses, job_params = [], []
            if status:
                job_clauses.append("status = %s"); job_params.append(status)
            if category:
                job_clauses.append("category = %s"); job_params.append(category)
            if q:
                job_clauses.append("(request_key ILIKE %s OR source_schema ILIKE %s)"); job_params.extend([f"%{q}%", f"%{q}%"])
            job_where = ("WHERE " + " AND ".join(job_clauses)) if job_clauses else ""
            job_params.append(40)
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.loop_jobs {job_where} ORDER BY id DESC LIMIT %s;", job_params)
            jobs = cur.fetchall()

            b_clauses, b_params = [], []
            if category:
                b_clauses.append("j.category = %s"); b_params.append(category)
            if q:
                b_clauses.append("(b.bundle_uid ILIKE %s OR j.request_key ILIKE %s)"); b_params.extend([f"%{q}%", f"%{q}%"])
            b_where = ("WHERE " + " AND ".join(b_clauses)) if b_clauses else ""
            b_params.append(40)
            cur.execute(
                f"""
                SELECT b.*, j.category, j.seed, j.bars, j.request_key
                FROM {PG_SCHEMA}.loop_bundles b JOIN {PG_SCHEMA}.loop_jobs j ON j.id = b.job_id
                {b_where} ORDER BY b.id DESC LIMIT %s;
                """,
                b_params,
            )
            bundles = cur.fetchall()

            cur.execute(f"SELECT * FROM {PG_SCHEMA}.loop_links ORDER BY compat_score DESC, id DESC LIMIT 40;")
            links = cur.fetchall()
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.control_loops ORDER BY id DESC LIMIT 40;")
            controls = cur.fetchall()
            cur.execute(f"SELECT * FROM {PG_SCHEMA}.track_bundles ORDER BY bundle_score DESC, updated_at DESC LIMIT 40;")
            track_bundles = cur.fetchall()
            cur.execute(f"SELECT bundle_id FROM {PG_SCHEMA}.pinned_bundles;")
            pinned_ids = {r["bundle_id"] for r in cur.fetchall()}

    units = [_unit_info(u) for u in ALLOWED_UNITS]
    active_units = sum(1 for u in units if u["active"] == "active")
    failed_jobs = stats.get("failed", 0)
    jobs_total = sum(stats.values())
    env_cfg = _read_env_file()
    scripts = _script_inventory()

    tabs = [
        ("overview", "Übersicht"),
        ("patterns", "Patterns"),
        ("jobs", "Jobs & Queue"),
        ("bundles", "Loops & Bundles"),
        ("interlock", "Interlock & CV"),
        ("track_bundles", "Track-Bundles"),
        ("workers", "Worker"),
        ("config", "Config"),
        ("inventory", "Formeln & Skripte"),
    ("styles", "Stile"),
    ]
    nav_html = "".join(
        f"<a class='tab {'active' if tab==k else ''}' href='/?tab={k}'>{html.escape(lbl)}</a>"
        for k, lbl in tabs
    )

    pipeline_html = f"""
    <div class="panel">
      <div class="panel-hdr">
        <div><strong>Steuerzentrale · Control-Loop-Kette (Schema: {PG_SCHEMA} · Audio-frei)</strong></div>
        <div class="muted">Worker aktiv: {active_units}/{len(units)} · Failed: {failed_jobs}</div>
      </div>
      <div class="pipe-grid">
        <a class="stage ok" href="/?tab=jobs"><div class="stage-top"><span>1. Queue</span><span class="dot"></span></div><div class="sub">loop_jobs</div><div class="val">{jobs_total:,}</div><div class="foot">DONE {stats.get('done',0):,}</div></a>
        <a class="stage ok" href="/?tab=bundles"><div class="stage-top"><span>2. Bundles</span><span class="dot"></span></div><div class="sub">MIDI / CV / JSON</div><div class="val">{int(b_meta['total']):,}</div><div class="foot">LEAK {int(b_meta['leak'])} · PROM {int(b_meta['prom'])}</div></a>
        <a class="stage ok" href="/?tab=interlock"><div class="stage-top"><span>3. Interlock</span><span class="dot"></span></div><div class="sub">loop_links</div><div class="val">{link_total:,}</div><div class="foot">CV {ctrl_total}</div></a>
        <a class="stage ok" href="/?tab=track_bundles"><div class="stage-top"><span>4. Track-Sets</span><span class="dot"></span></div><div class="sub">track_bundles</div><div class="val">{tb_total:,}</div><div class="foot">PIN {pin_total}</div></a>
        <a class="stage ok" href="/?tab=workers"><div class="stage-top"><span>5. Worker</span><span class="dot"></span></div><div class="sub">systemd Units</div><div class="val">{active_units}/{len(units)}</div><div class="foot">8098 OK</div></a>
        <a class="stage ok" href="/?tab=inventory"><div class="stage-top"><span>6. Specs</span><span class="dot"></span></div><div class="sub">Formeln & Hooks</div><div class="val">{len(scripts)}</div><div class="foot">SHA256</div></a>
      </div>
    </div>
    """

    filter_bar = f"""
    <form method="get" action="/" class="bar">
      <input type="hidden" name="tab" value="{html.escape(tab)}" />
      <input name="q" value="{html.escape(q)}" style="min-width:260px" placeholder="Key / bundle_uid" />
      <select name="category">
        <option value="">alle Rollen</option>
        {''.join(f"<option value='{c}' {'selected' if category==c else ''}>{c}</option>" for c in ('rhythm','bass','melody','dub_chord','cv_mod'))}
      </select>
      <select name="status">
        <option value="">alle Status</option>
        {''.join(f"<option value='{s}' {'selected' if status==s else ''}>{s}</option>" for s in ('queued','running','done','failed'))}
      </select>
      <button type="submit">Filter</button>
      <a class="btn" href="/?tab={html.escape(tab)}">Reset</a>
    </form>
    """

    if tab == "patterns":
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.pattern_candidates;")
                pc_total = int(cur.fetchone()["cnt"])
                cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.pattern_candidates WHERE promoted_job_id IS NULL;")
                pc_unprom = int(cur.fetchone()["cnt"])
                cur.execute(f"SELECT category, count(*) AS cnt FROM {PG_SCHEMA}.pattern_candidates GROUP BY category ORDER BY cnt DESC;")
                pc_cats = cur.fetchall()
                cur.execute(f"SELECT * FROM {PG_SCHEMA}.pattern_runs ORDER BY id DESC LIMIT 30;")
                pruns = cur.fetchall()
                if category:
                    cur.execute(
                        f"SELECT id, request_key, generator_name, category, seed, ppqn, bars, score, promoted_job_id FROM {PG_SCHEMA}.pattern_candidates WHERE category = %s ORDER BY id DESC LIMIT 100;",
                        (category,),
                    )
                else:
                    cur.execute(
                        f"SELECT id, request_key, generator_name, category, seed, ppqn, bars, score, promoted_job_id FROM {PG_SCHEMA}.pattern_candidates ORDER BY id DESC LIMIT 100;"
                    )
                pcands = cur.fetchall()
        gen_dir = Path("/opt/synapsLOOP/src/patterns/generators")
        gen_files = sorted([f.name for f in gen_dir.iterdir() if f.is_file() and f.suffix == ".py"]) if gen_dir.exists() else []
        gen_chips = "".join(f"<span class='chip'>{html.escape(g)}</span>" for g in gen_files) or "<span class='muted'>keine Plugins</span>"
        cat_chips = "".join(f"<a class='chip' href='/?tab=patterns&category={html.escape(str(r['category']))}'>{html.escape(str(r['category']))}: {int(r['cnt']):,}</a>" for r in pc_cats)
        rrows = "".join(
            "<tr><td>" + str(r["id"]) + "</td><td class='mono'>" + html.escape(str(r["run_key"])) + "</td><td>"
            + str(r["batch_size"]) + "</td><td>" + str(r["candidates_created"]) + "</td><td>"
            + html.escape(str(r["status"])) + "</td></tr>"
            for r in pruns
        )
        crows = "".join(
            "<tr><td>" + str(c["id"]) + "</td><td class='mono'>" + html.escape(str(c["request_key"])) + "</td><td>"
            + html.escape(str(c["generator_name"])) + "</td><td>" + html.escape(str(c["category"])) + "</td><td>"
            + str(c["bars"]) + "</td><td>" + str(c["score"]) + "</td><td>" + str(c["promoted_job_id"] or "-") + "</td></tr>"
            for c in pcands
        )
        body = (
            '<div class="panel">'
            '<div class="panel-hdr"><strong>Patterns (Vollansicht · synapsloop)</strong>'
            f'<span class="muted">Gesamt: {pc_total:,} · Unpromoted: {pc_unprom:,}</span></div>'
            '<div class="bar" style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">'
            '<form method="post" action="/patterns/run" style="display:flex;gap:6px;margin:0">'
            '<input name="batch_size" type="number" value="48" min="1" max="500" style="width:90px" />'
            '<button type="submit">Run Pattern Batch</button></form>'
            '<form method="post" action="/patterns/promote_missing" style="display:flex;gap:6px;margin:0">'
            '<input name="limit" type="number" value="200" min="1" max="2000" style="width:90px" />'
            '<button type="submit">Promote Missing → Queue</button></form>'
            f'<a class="btn" href="/api/patterns/export?category={html.escape(category)}&limit=500">JSON Export</a>'
            '<a class="btn" href="/?tab=patterns">Filter Reset</a>'
            '</div>'
            f'<div class="chips" style="margin-top:10px">{cat_chips}</div>'
            '<h3>Generator-Plugins</h3>'
            f'<div class="chips">{gen_chips}</div>'
            '<h3>Runs (Top 30)</h3><table><thead><tr><th>ID</th><th>Run</th><th>Batch</th><th>Created</th><th>Status</th></tr></thead>'
            f'<tbody>{rrows}</tbody></table>'
            '<h3>Candidates (Top 100)</h3><table><thead><tr><th>ID</th><th>Key</th><th>Generator</th><th>Rolle</th><th>Bars</th><th>Score</th><th>JobID</th></tr></thead>'
            f'<tbody>{crows}</tbody></table></div>'
        )
    if tab == "jobs":
        rows = "".join(
            f"<tr><td>{j['id']}</td><td class='mono'>{html.escape(str(j['request_key']))}</td><td>{html.escape(str(j['category']))}</td><td>{j['seed']}</td><td>{j['bars']}</td><td><span class='badge {j['status']}'>{j['status']}</span></td></tr>"
            for j in jobs
        )
        body = f"""
        <div class="panel">
          <div class="panel-hdr"><strong>Jobs & Queue</strong><span class="muted">queued={stats.get('queued',0)} · running={stats.get('running',0)} · done={stats.get('done',0)} · failed={failed_jobs}</span></div>
          {filter_bar}
          <form method="post" action="/enqueue" class="bar">
            <input name="request_key" placeholder="request_key (e.g. manual:01)" required />
            <select name="category"><option value="rhythm">rhythm</option><option value="bass">bass</option><option value="melody">melody</option><option value="dub_chord">dub_chord</option><option value="cv_mod">cv_mod</option></select>
            <input name="seed" type="number" value="4242" />
            <input name="bars" type="number" value="4" min="1" max="64" />
            <button type="submit">Queue Bundle</button>
          </form>
          <form method="post" action="/jobs/retry-failed" class="bar"><button type="submit">Retry Failed ({failed_jobs})</button></form>
          <table><thead><tr><th>ID</th><th>Key</th><th>Rolle</th><th>Seed</th><th>Bars</th><th>Status</th></tr></thead><tbody>{rows}</tbody></table>
        </div>
        """
    elif tab == "bundles":
        rows = "".join(
            f"<tr><td class='mono'>{html.escape(str(b['bundle_uid']))}</td><td>{html.escape(str(b['category']))}</td><td>{b['bars']}</td><td>v{b['version']}</td><td class='mono'>{html.escape(str(b['sha256'])[:12])}…</td>"
            f"<td>{'YES' if b['promoted'] else 'no'}</td>"
            f"<td><a href='/api/bundles/{html.escape(str(b['bundle_uid']))}/files/manifest.json'>manifest</a> · <a href='/api/bundles/{html.escape(str(b['bundle_uid']))}/files/control_bundle.json'>control</a></td>"
            f"<td><form method='post' action='/promote/{html.escape(str(b['bundle_uid']))}'><button type='submit'>Promote</button></form></td></tr>"
            for b in bundles
        )
        body = f"<div class='panel'><div class='panel-hdr'><strong>Loop Bundles</strong><span class='muted'>Gesamt: {int(b_meta['total']):,} · Promoted: {int(b_meta['prom']):,}</span></div>{filter_bar}<table><thead><tr><th>UID</th><th>Rolle</th><th>Bars</th><th>Ver</th><th>SHA256</th><th>Promoted</th><th>Files</th><th>Aktion</th></tr></thead><tbody>{rows}</tbody></table></div>"
    elif tab == "interlock":
        lrows = "".join(
            f"<tr><td class='mono'>{html.escape(str(l['src_bundle_uid']))}</td><td class='mono'>{html.escape(str(l['dst_bundle_uid']))}</td><td>{html.escape(str(l['relation']))}</td><td>{l['lag_steps']}</td><td>{l['compat_score']}</td><td>{l['cross_corr']}</td><td>{l['transfer_entropy']}</td><td>{l['masking_penalty']}</td></tr>"
            for l in links
        )
        crows = "".join(
            f"<tr><td>{html.escape(str(c['name']))}</td><td>{html.escape(str(c['control_type']))}</td><td>{html.escape(str(c['target_param']))}</td><td>{c['bars']}</td><td>{html.escape(str(c['polarity']))}</td></tr>"
            for c in controls
        )
        body = f"""
        <div class="panel">
          <div class="panel-hdr"><strong>Interlock & Control-Loops</strong><span class="muted">Links: {link_total:,} · CV: {ctrl_total}</span></div>
          <form method="post" action="/interlock/run" class="bar"><input name="limit_loops" type="number" value="120" min="1" max="500" /><button type="submit">Run Interlock</button></form>
          <table><thead><tr><th>Src</th><th>Dst</th><th>Rel</th><th>Lag</th><th>Compat</th><th>XCorr</th><th>TE</th><th>Mask</th></tr></thead><tbody>{lrows}</tbody></table>
          <h3>Control Loop anlegen / upserten</h3>
          <form method="post" action="/control-loops/create" class="bar">
            <input name="name" placeholder="cv_cutoff_01" required />
            <input name="control_type" value="cv_mod" />
            <input name="target_param" value="cutoff" />
            <input name="bars" type="number" value="4" min="1" max="64" />
            <select name="polarity"><option value="bipolar">bipolar</option><option value="unipolar">unipolar</option></select>
            <input name="curve_json" value="[0.0, 0.5, 1.0, 0.5]" />
            <button type="submit">Save</button>
          </form>
          <table><thead><tr><th>Name</th><th>Typ</th><th>Ziel</th><th>Bars</th><th>Polarität</th></tr></thead><tbody>{crows}</tbody></table>
        </div>
        """
    elif tab == "track_bundles":
        trows = "".join(
            f"<tr><td class='mono'>{html.escape(str(t['bundle_id']))}</td><td>{html.escape(str(t['name']))}</td><td>{t['bpm']}</td><td>{t['bars']}</td><td>{t['bundle_score']}</td><td class='mono'>{html.escape(str(t['manifest_sha256'])[:12])}…</td>"
            f"<td>{'PINNED' if t['bundle_id'] in pinned_ids else '<form method=\"post\" action=\"/bundles/' + html.escape(str(t['bundle_id'])) + '/pin\"><button type=\"submit\">Pin</button></form>'}</td></tr>"
            for t in track_bundles
        )
        body = f"""
        <div class="panel">
          <div class="panel-hdr"><strong>Track-Bundles & Pins</strong><span class="muted">Sets: {tb_total:,} · Pinned: {pin_total}</span></div>
          <form method="post" action="/bundles/solve" class="bar"><input name="limit_bundles" type="number" value="24" min="1" max="200" /><button type="submit">Solve Track Bundles</button></form>
          <table><thead><tr><th>ID</th><th>Name</th><th>BPM</th><th>Bars</th><th>Score</th><th>SHA256</th><th>Pin</th></tr></thead><tbody>{trows}</tbody></table>
        </div>
        """
    elif tab == "workers":
        cards = []
        for u in units:
            uname = html.escape(u["unit"])
            st_cls = "ok" if u["active"] == "active" else "warn"
            cards.append(f"""
            <div class="wcard">
              <div class="wcard-top"><strong>{uname}</strong><span class="pill {st_cls}">{html.escape(u['active'])} ({html.escape(u['sub'])}) · PID {html.escape(u['pid'])}</span></div>
              <div class="mono muted small">{html.escape(u['exec'])}</div>
              <div class="muted small">RAM {html.escape(u['mem'])} · CPU {html.escape(u['cpu'])}</div>
              <div class="bar">
                <form method="post" action="/units/{uname}/restart?tab=workers"><button type="submit">Restart</button></form>
                <form method="post" action="/units/{uname}/start?tab=workers"><button type="submit">Start</button></form>
                <form method="post" action="/units/{uname}/stop?tab=workers"><button type="submit">Stop</button></form>
                <a class="btn" href="/?tab=workers&logs_unit={uname}">Logs</a>
              </div>
            </div>
            """)
        log_box = ""
        if logs_unit in ALLOWED_UNITS:
            p = subprocess.run(["journalctl", "-u", logs_unit, "-n", "35", "--no-pager"], capture_output=True, text=True, timeout=5, check=False)
            log_box = f"<div class='panel'><h3>Logs: {html.escape(logs_unit)}</h3><pre class='logs'>{html.escape(p.stdout)}</pre></div>"
        body = f"<div class='panel'><div class='panel-hdr'><strong>synapsLOOP Services ({len(units)})</strong><span class='muted'>Aktiv: {active_units}</span></div><div class='wgrid'>{''.join(cards)}</div></div>{log_box}"
    elif tab == "styles":
        body = (
            '<div class="panel">'
            '<div style="display:flex;justify-content:space-between;align-items:center;margin:0 0 8px 0;font-family:monospace;font-size:12px;">'
            '<span>synapsDSP Stile-Editor (:8099/styles)</span>'
            '<a href="http://10.1.1.190:8099/styles" target="_blank" rel="noopener" style="color:#38bdf8;">Neu Tab</a></div>'
            '<iframe src="http://10.1.1.190:8099/styles" style="width:100%;height:78vh;border:1px solid #1f2d3d;border-radius:8px;background:#0b1015;"></iframe>'
            '</div>'
        )
    elif tab == "inventory":
        srows = "".join(
            f"<tr><td class='mono'>{html.escape(s['path'])}</td><td>{'OK' if s['exists'] else 'MISSING'}</td><td>{s['size']:,} B</td><td>{html.escape(s['desc'])}</td></tr>"
            for s in scripts
        )
        env_rows = "".join(f"<tr><td class='mono'>{html.escape(k)}</td><td class='mono'>{html.escape(v)}</td></tr>" for k, v in sorted(env_cfg.items())) or f"<tr><td class='mono'>SYNAPSLOOP_PG_DSN</td><td class='mono'>{html.escape(PG_DSN)}</td></tr>"
        body = f"""
        <div class="panel">
          <div class="panel-hdr"><strong>Formeln, Skripte & Prozesse in synapsLOOP</strong><span class="muted">Schema: {PG_SCHEMA} · Storage: {html.escape(BUNDLES_ROOT)}</span></div>
          <table><thead><tr><th>Modul / Skript</th><th>Status</th><th>Größe</th><th>Funktion / Formel</th></tr></thead><tbody>{srows}</tbody></table>
          <h3>Env-Optionen</h3>
          <table><thead><tr><th>Key</th><th>Wert</th></tr></thead><tbody>{env_rows}</tbody></table>
          <h3>Schema-Invarianten</h3>
          <ul class="muted">
            <li><code>loop_bundles.contains_audio</code> ist per <code>CHECK (contains_audio = FALSE)</code> erzwungen.</li>
            <li><code>loop_jobs.request_key</code> ist <code>UNIQUE</code> für idempotenten Backfill und Hook-Ingest.</li>
            <li><code>v_promoted_bundles</code> liefert nur Bundles mit <code>promoted = TRUE</code> und verifiziertem <code>sha256</code>.</li>
          </ul>
        </div>
        """
    else:
        body = f"""
        {pipeline_html}
        <div class="kpi-grid">
          <div class="kpi"><div class="muted">Loop Bundles</div><div class="kpi-val">{int(b_meta['total']):,}</div></div>
          <div class="kpi"><div class="muted">Interlock Links</div><div class="kpi-val">{link_total:,}</div></div>
          <div class="kpi"><div class="muted">Track-Bundles</div><div class="kpi-val">{tb_total:,}</div></div>
          <div class="kpi"><div class="muted">Audio Leaks</div><div class="kpi-val">{int(b_meta['leak'])}</div></div>
        </div>
        <div class="panel">
          <div class="panel-hdr"><strong>Verteilung nach Rolle (loop_jobs)</strong><span class="muted">Promoted API: <a href="/api/bundles/promoted">/api/bundles/promoted</a></span></div>
          <div class="chips">{''.join(f"<span class='chip'>{html.escape(r)}: {c:,}</span>" for r, c in cat_stats)}</div>
        </div>
        """

# === OVERVIEW_PATTERNS_BOXES_START ===
    if tab == "overview":
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.pattern_candidates;")
                pc_total = int(cur.fetchone()["cnt"])
                cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.pattern_runs;")
                pr_total = int(cur.fetchone()["cnt"])
                cur.execute(f"SELECT category, count(*) AS cnt FROM {PG_SCHEMA}.pattern_candidates GROUP BY category ORDER BY cnt DESC;")
                pc_cats = cur.fetchall()
                cur.execute(f"SELECT id, run_key, batch_size, candidates_created, status FROM {PG_SCHEMA}.pattern_runs ORDER BY id DESC LIMIT 6;")
                ov_runs = cur.fetchall()
                cur.execute(f"SELECT id, request_key, generator_name, category, seed, bars, score, promoted_job_id FROM {PG_SCHEMA}.pattern_candidates ORDER BY id DESC LIMIT 12;")
                ov_cands = cur.fetchall()

        cat_chips = "".join(
            f"<span class='chip'>{html.escape(str(r['category']))}: {int(r['cnt']):,}</span>"
            for r in pc_cats
        ) or "<span class='muted'>noch keine Kandidaten</span>"

        run_rows = "".join(
            f"<tr><td>{r['id']}</td><td class='mono'>{html.escape(str(r['run_key']))}</td><td>{r['batch_size']}</td><td>{r['candidates_created']}</td><td><span class='badge {html.escape(str(r['status']))}'>{html.escape(str(r['status']))}</span></td></tr>"
            for r in ov_runs
        ) or "<tr><td colspan='5' class='muted'>Keine Runs vorhanden</td></tr>"

        cand_rows = "".join(
            f"<tr><td>{c['id']}</td><td class='mono'>{html.escape(str(c['request_key']))}</td><td>{html.escape(str(c['generator_name']))}</td><td>{html.escape(str(c['category']))}</td><td>{c['bars']}</td><td>{c['score']}</td><td>{c['promoted_job_id'] or '-'}</td></tr>"
            for c in ov_cands
        ) or "<tr><td colspan='7' class='muted'>Keine Kandidaten vorhanden</td></tr>"

        pat_section = (
            '<div class="panel">'
            '<div class="panel-hdr">'
            '<strong>Pattern-Pipeline (Schema: synapsloop)</strong>'
            f'<span class="muted">Runs: {pr_total:,} · Kandidaten: {pc_total:,}</span>'
            '</div>'
            '<div class="pipe-grid" id="patStageGrid">'
            '<button type="button" class="stage ok pat-stage" data-stage="gen" style="text-align:left;cursor:pointer">'
            '<div class="stage-top"><span>1. Generatoren</span><span class="dot"></span></div>'
            '<div class="sub">src/patterns/generators</div>'
            f'<div class="val">{pr_total:,} Runs</div>'
            '<div class="foot">AKTIV · OK</div>'
            '</button>'
            '<button type="button" class="stage ok pat-stage" data-stage="cand" style="text-align:left;cursor:pointer">'
            '<div class="stage-top"><span>2. Kandidaten</span><span class="dot"></span></div>'
            '<div class="sub">pattern_candidates</div>'
            f'<div class="val">{pc_total:,} Pat.</div>'
            '<div class="foot">DEDUP · KEY</div>'
            '</button>'
            '<button type="button" class="stage ok pat-stage" data-stage="queue" style="text-align:left;cursor:pointer">'
            '<div class="stage-top"><span>3. Loop-Queue</span><span class="dot"></span></div>'
            '<div class="sub">promoted_job_id</div>'
            f'<div class="val">{int(b_meta["total"]):,} Jobs</div>'
            '<div class="foot">SYNC · LOOP</div>'
            '</button>'
            '</div>'
            '<div class="panel" id="patStageDetail" style="margin-top:12px;margin-bottom:0;background:var(--card)">'
            '<div class="panel-hdr">'
            '<strong id="patDetailTitle">1. Generatoren</strong>'
            '<form method="post" action="/patterns/run" class="bar" style="margin:0;display:flex;gap:8px;align-items:center">'
            '<input name="batch_size" type="number" value="24" min="1" max="500" style="width:90px" />'
            '<button type="submit">Run Pattern Batch</button>'
            '<a class="btn" href="/?tab=patterns">Vollansicht →</a>'
            '</form>'
            '</div>'
            '<div class="muted" id="patDetailFlow">Generator-Plugins --&gt; synapsloop.pattern_runs --&gt; synapsloop.pattern_candidates --&gt; loop_jobs</div>'
            f'<div class="chips" style="margin-top:10px">{cat_chips}</div>'
            '</div>'
            '</div>'
            '<div class="panel">'
            '<div class="panel-hdr"><strong>Letzte Pattern-Runs</strong><span class="muted">Top 6</span></div>'
            f'<table><thead><tr><th>ID</th><th>Run-Key</th><th>Batch</th><th>Created</th><th>Status</th></tr></thead><tbody>{run_rows}</tbody></table>'
            '</div>'
            '<div class="panel">'
            '<div class="panel-hdr"><strong>Neueste Pattern-Kandidaten</strong><span class="muted">Top 12</span></div>'
            f'<table><thead><tr><th>ID</th><th>Request-Key</th><th>Generator</th><th>Rolle</th><th>Bars</th><th>Score</th><th>JobID</th></tr></thead><tbody>{cand_rows}</tbody></table>'
            '</div>'
            '<script>'
            '(function(){'
            'const info={'
            'gen:["1. Generatoren","Generator-Plugins --> synapsloop.pattern_runs (deterministische Seeds & Rollen)"],'
            'cand:["2. Kandidaten","pattern_candidates (Roh-Events, Score & Deduplizierung über request_key)"],'
            'queue:["3. Loop-Queue","Promotion über promoted_job_id --> synapsloop.loop_jobs --> Bundles"]'
            '};'
            'document.querySelectorAll(".pat-stage").forEach(btn=>{'
            'btn.addEventListener("click",()=>{'
            'const d=info[btn.dataset.stage]||info.gen;'
            'document.getElementById("patDetailTitle").textContent=d[0];'
            'document.getElementById("patDetailFlow").textContent=d[1];'
            '});'
            '});'
            '})();'
            '</script>'
        )
        body = body + pat_section + _render_overview_gen_pills()
# === OVERVIEW_PATTERNS_BOXES_END ===

    if tab == "config":
        cfg_map = _load_loop_config()
        gen_dir = Path("/opt/synapsLOOP/src/patterns/generators")
        gen_files = sorted([f.name for f in gen_dir.iterdir() if f.is_file() and f.suffix == ".py"]) if gen_dir.exists() else []
        disabled_set = set(cfg_map.get("disabled_generators") or [])
        cards = []
        for k, v in sorted(cfg_map.items()):
            if k == "disabled_generators":
                continue
            val_esc = html.escape(json.dumps(v) if isinstance(v, (dict, list)) else str(v))
            cards.append(f"<div class='cfg-card'><label>{html.escape(k)}</label><input name='{html.escape(k)}' value='{val_esc}' /></div>")
        gen_forms = "".join(
            f"<form method='post' action='/patterns/toggle_generator' style='display:inline;margin:0'>"
            f"<input type='hidden' name='name' value='{html.escape(g)}' />"
            f"<input type='hidden' name='return_tab' value='config' />"
            f"<button type='submit' class='gen-pill {'off' if g in disabled_set else ''}'>{'AUS' if g in disabled_set else 'AN'}: {html.escape(g)}</button></form>"
            for g in gen_files
        ) or "<span class='muted'>Keine Generator-Dateien gefunden</span>"
        raw_json = html.escape(json.dumps(cfg_map, indent=2))
        body = (
            '<div class="panel"><div class="panel-hdr"><strong>synapsLOOP Konfiguration (Schema: synapsloop.loop_config)</strong>'
            '<span class="muted">Migriert aus synapsBrain</span></div>'
            '<form method="post" action="/config/save">'
            f'<div class="cfg-grid">{"".join(cards)}</div>'
            '<div style="margin-top:12px"><button type="submit">Formular speichern</button></div>'
            '</form></div>'
            '<div class="panel"><div class="panel-hdr"><strong>Generator-Skripte (AN/AUS)</strong></div>'
            f'<div>{gen_forms}</div></div>'
            '<div class="panel"><div class="panel-hdr"><strong>Raw JSON</strong></div>'
            '<form method="post" action="/config/save">'
            f'<textarea name="raw_json" rows="14" style="width:100%;background:#0b0f14;color:#e6edf5;border:1px solid var(--bdr);border-radius:6px;padding:10px;font-family:ui-monospace,monospace">{raw_json}</textarea>'
            '<div style="margin-top:10px"><button type="submit">JSON speichern</button></div>'
            '</form></div>'
        )

    # FORCED_PATTERNS_TAB
    if tab == "patterns":
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT count(*) AS cnt FROM {PG_SCHEMA}.pattern_candidates;")
                pc_total = int(cur.fetchone()["cnt"])
                cur.execute(f"SELECT * FROM {PG_SCHEMA}.pattern_runs ORDER BY id DESC LIMIT 15;")
                pruns = cur.fetchall()
                cur.execute(f"SELECT id, request_key, generator_name, category, seed, bars, score, promoted_job_id FROM {PG_SCHEMA}.pattern_candidates ORDER BY id DESC LIMIT 40;")
                pcands = cur.fetchall()
        rrows = "".join(
            "<tr><td>" + str(r["id"]) + "</td><td class='mono'>" + html.escape(str(r["run_key"])) + "</td><td>"
            + str(r["batch_size"]) + "</td><td>" + str(r["candidates_created"]) + "</td><td>"
            + html.escape(str(r["status"])) + "</td></tr>"
            for r in pruns
        )
        crows = "".join(
            "<tr><td>" + str(c["id"]) + "</td><td class='mono'>" + html.escape(str(c["request_key"])) + "</td><td>"
            + html.escape(str(c["category"])) + "</td><td>" + str(c["bars"]) + "</td><td>"
            + str(c["score"]) + "</td><td>" + str(c["promoted_job_id"] or "-") + "</td></tr>"
            for c in pcands
        )
        body = (
            '<div class="panel">'
            '<div class="panel-hdr"><strong>Patterns (im synapsLOOP-Schema)</strong>'
            f'<span class="muted">Kandidaten: {pc_total:,}</span></div>'
            '<form method="post" action="/patterns/run" class="bar">'
            '<input name="batch_size" type="number" value="24" min="1" max="500" />'
            '<button type="submit">Run Pattern Batch</button></form>'
            '<h3>Runs</h3><table><thead><tr><th>ID</th><th>Run</th><th>Batch</th><th>Created</th><th>Status</th></tr></thead>'
            f'<tbody>{rrows}</tbody></table>'
            '<h3>Candidates</h3><table><thead><tr><th>ID</th><th>Key</th><th>Rolle</th><th>Bars</th><th>Score</th><th>JobID</th></tr></thead>'
            f'<tbody>{crows}</tbody></table></div>'
        )
    return f"""<!doctype html>
<html lang="de"><head><meta charset="utf-8"><title>synapsLOOP Console</title>
<style>
:root{{--bg:#0b0f14;--panel:#121821;--card:#161e2a;--bdr:#263244;--txt:#e6edf5;--mut:#8ea0b5;--acc:#22c55e;--link:#60a5fa}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--txt);font:13px/1.45 ui-sans-serif,system-ui,-apple-system,sans-serif;padding:16px}}
.wrap{{max-width:1380px;margin:0 auto}}
.hdr{{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:10px;flex-wrap:wrap}}
.brand{{font-size:16px;font-weight:700;letter-spacing:.2px}}.brand span{{color:var(--mut);font-weight:500;margin-left:8px}}
.nav{{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:14px}}
.tab{{padding:6px 11px;border:1px solid var(--bdr);border-radius:6px;background:var(--panel);color:var(--txt);text-decoration:none;font-size:12px}}
.tab.active{{background:#18283b;border-color:#3b82f6;color:#fff}}
.panel{{background:var(--panel);border:1px solid var(--bdr);border-radius:8px;padding:14px;margin-bottom:14px}}
.panel-hdr{{display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;gap:10px;flex-wrap:wrap}}
.pipe-grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:10px}}
.stage{{display:block;text-decoration:none;color:var(--txt);background:var(--card);border:1px solid var(--bdr);border-radius:7px;padding:10px 12px}}
.stage.ok{{border-color:#1f5135}}.stage-top{{display:flex;justify-content:space-between;align-items:center;font-weight:600}}
.dot{{width:8px;height:8px;border-radius:50%;background:var(--acc)}}.sub{{color:var(--mut);font-size:11px;margin-top:2px}}
.val{{font-size:18px;font-weight:700;margin-top:8px}}.foot{{color:#4ade80;font-size:11px;margin-top:4px}}
.kpi-grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:10px;margin-bottom:14px}}
.kpi{{background:var(--panel);border:1px solid var(--bdr);border-radius:8px;padding:14px}}.kpi-val{{font-size:22px;font-weight:700;margin-top:4px}}
.chips{{display:flex;gap:8px;flex-wrap:wrap}}.chip{{background:var(--card);border:1px solid var(--bdr);border-radius:5px;padding:5px 9px;font-family:ui-monospace,monospace;font-size:12px}}
.bar{{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:8px 0}}
input,select,button,.btn{{background:var(--card);color:var(--txt);border:1px solid var(--bdr);border-radius:5px;padding:6px 10px;font-size:12px;text-decoration:none}}
button{{cursor:pointer}}button:hover,.btn:hover{{border-color:#3b82f6}}
table{{width:100%;border-collapse:collapse;font-size:12px}}th,td{{border-bottom:1px solid #1e293b;padding:7px 8px;text-align:left;vertical-align:top}}
th{{color:var(--mut);font-weight:600}}.mono{{font-family:ui-monospace,SFMono-Regular,Menlo,monospace}}.muted{{color:var(--mut)}}.small{{font-size:11px}}
a{{color:var(--link)}}.wgrid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:10px}}
.wcard{{background:var(--card);border:1px solid var(--bdr);border-radius:7px;padding:11px;display:flex;flex-direction:column;gap:6px}}
.wcard-top{{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap}}
.pill{{padding:2px 7px;border-radius:999px;font-size:11px;border:1px solid var(--bdr)}}.pill.ok{{color:#4ade80;border-color:#1f5135;background:#0f2419}}.pill.warn{{color:#fbbf24;border-color:#664d14}}
.logs{{background:#090d12;border:1px solid var(--bdr);border-radius:6px;padding:10px;max-height:360px;overflow:auto;font-size:11px}}

/* === TOP_ACTION_BAR_CSS === */
.topbar-actions{{position:sticky;top:0;z-index:50;display:flex;flex-wrap:wrap;gap:8px;align-items:center;padding:10px 12px;margin-bottom:12px;background:#0d131c;border:1px solid var(--bdr);border-radius:8px;box-shadow:0 6px 20px rgba(0,0,0,.35)}}
.act-grp{{display:flex;gap:6px;align-items:center;padding:4px 8px;border-radius:6px;border:1px solid var(--bdr);background:#131b26}}
.act-grp.pat{{border-color:#0ea5e9;background:#0b1d2b}}
.act-grp.loop{{border-color:#22c55e;background:#0c2417}}
.act-grp.link{{border-color:#a855f7;background:#1d102b}}
.act-grp.cfg{{border-color:#f59e0b;background:#261b09}}
.act-lbl{{font-size:11px;font-weight:700;letter-spacing:.04em;text-transform:uppercase;color:var(--mut);margin-right:2px}}
.topbar-actions input,.topbar-actions select{{background:#0b0f14;color:var(--txt);border:1px solid var(--bdr);border-radius:5px;padding:4px 7px;font-size:12px}}
.topbar-actions button,.btn{{cursor:pointer;border:1px solid var(--bdr);border-radius:5px;padding:5px 10px;font-size:12px;color:var(--txt);background:#1b2636;text-decoration:none}}
.act-grp.pat button{{background:#0369a1;border-color:#38bdf8}}
.act-grp.loop button{{background:#15803d;border-color:#4ade80}}
.act-grp.link button{{background:#6d28d9;border-color:#c084fc}}
.act-grp.cfg a,.act-grp.cfg button{{background:#b45309;border-color:#fbbf24}}
.cfg-grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:10px}}
.cfg-card{{background:var(--card);border:1px solid var(--bdr);border-radius:7px;padding:10px}}
.cfg-card label{{display:block;font-size:12px;font-weight:600;margin-bottom:4px}}
.cfg-card input{{width:100%;background:#0b0f14;color:var(--txt);border:1px solid var(--bdr);border-radius:5px;padding:6px 8px}}
.gen-pill{{display:inline-flex;align-items:center;gap:6px;padding:5px 10px;border-radius:999px;border:1px solid #22c55e;background:#0d2818;color:#86efac;font-size:12px;cursor:pointer;margin:3px}}
.gen-pill.off{{border-color:#ef4444;background:#2b1115;color:#fca5a5}}

</style></head><body><div class="wrap">
  <div class="hdr">
    <div class="brand">SynapsLabs <span>synapsLOOP Console (synapsMASTER-Stil)</span></div>
    <div class="muted mono">127.0.0.1:8098 · {PG_SCHEMA}</div>
  </div>
  <div class="nav">{nav_html}</div>
  {body}
</div></body></html>"""

@app.post("/enqueue")
def form_enqueue(request_key: str = Form(...), category: str = Form(...), seed: int = Form(4242), bars: int = Form(4)):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"INSERT INTO {PG_SCHEMA}.loop_jobs (request_key, category, seed, bars) VALUES (%s, %s, %s, %s) ON CONFLICT (request_key) DO NOTHING;", (request_key, category, seed, bars))
    return RedirectResponse(url="/?tab=jobs", status_code=303)

@app.post("/jobs/retry-failed")
def form_retry_failed():
    api_retry_failed()
    return RedirectResponse(url="/?tab=jobs&status=queued", status_code=303)

@app.post("/promote/{bundle_uid}")
def form_promote(bundle_uid: str):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"UPDATE {PG_SCHEMA}.loop_bundles SET promoted = TRUE, promoted_at = COALESCE(promoted_at, now()) WHERE bundle_uid = %s;", (bundle_uid,))
    return RedirectResponse(url="/?tab=bundles", status_code=303)

@app.post("/interlock/run")
def form_interlock_run(limit_loops: int = Form(120)):
    run_link_cycle(limit_loops=limit_loops)
    return RedirectResponse(url="/?tab=interlock", status_code=303)

@app.post("/control-loops/create")
def form_control_loop_create(name: str = Form(...), control_type: str = Form("cv_mod"), target_param: str = Form("cutoff"), bars: int = Form(4), polarity: str = Form("bipolar"), curve_json: str = Form("[0.0, 0.5, 1.0, 0.5]")):
    api_control_loop_create(ControlLoopRequest(name=name, control_type=control_type, target_param=target_param, bars=bars, polarity=polarity, curve_json=json.loads(curve_json)))
    return RedirectResponse(url="/?tab=interlock", status_code=303)

@app.post("/bundles/solve")
def form_bundles_solve(limit_bundles: int = Form(24)):
    solve_track_bundles(limit_bundles=limit_bundles)
    return RedirectResponse(url="/?tab=track_bundles", status_code=303)

@app.post("/bundles/{bundle_id}/pin")
def form_bundle_pin(bundle_id: str):
    api_bundle_pin(bundle_id, reason="admin_ui")
    return RedirectResponse(url="/?tab=track_bundles", status_code=303)

@app.post("/api/patterns/run")
def api_patterns_run(batch_size: int = Query(24, ge=1, le=500)):
    return {"ok": True, **run_pattern_cycle(batch_size=batch_size)}

@app.post("/patterns/run")
def form_patterns_run(batch_size: int = Form(24)):
    run_pattern_cycle(batch_size=batch_size)
    return RedirectResponse(url="/?tab=patterns", status_code=303)

@app.get("/api/patterns/export")
def api_patterns_export(category: str = "", limit: int = 500):
    limit = max(1, min(limit, 5000))
    with get_conn() as conn:
        with conn.cursor() as cur:
            if category:
                cur.execute(
                    f"SELECT id, request_key, generator_name, category, seed, ppqn, bars, score, promoted_job_id, created_at FROM {PG_SCHEMA}.pattern_candidates WHERE category = %s ORDER BY id DESC LIMIT %s;",
                    (category, limit),
                )
            else:
                cur.execute(
                    f"SELECT id, request_key, generator_name, category, seed, ppqn, bars, score, promoted_job_id, created_at FROM {PG_SCHEMA}.pattern_candidates ORDER BY id DESC LIMIT %s;",
                    (limit,),
                )
            rows = cur.fetchall()
    return JSONResponse({"schema": PG_SCHEMA, "count": len(rows), "candidates": [dict(r) for r in rows]})

@app.post("/patterns/promote_missing")
def form_patterns_promote_missing(limit: int = Form(200)):
    limit = max(1, min(limit, 2000))
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT id, request_key, category, seed, ppqn, bars
                FROM {PG_SCHEMA}.pattern_candidates
                WHERE promoted_job_id IS NULL
                ORDER BY id DESC
                LIMIT %s;
                """,
                (limit,),
            )
            missing = cur.fetchall()
            promoted = 0
            for m in missing:
                cur.execute(
                    f"""
                    INSERT INTO {PG_SCHEMA}.loop_jobs (request_key, source_schema, source_brain_id, category, seed, ppqn, bars)
                    VALUES (%s, 'synapsloop.pattern_promote', %s, %s, %s, %s, %s)
                    ON CONFLICT (request_key) DO NOTHING
                    RETURNING id;
                    """,
                    (m["request_key"], f"pat:{m['id']}", m["category"], m["seed"], m["ppqn"], m["bars"]),
                )
                row = cur.fetchone()
                job_id = row["id"] if row else None
                if not job_id:
                    cur.execute(f"SELECT id FROM {PG_SCHEMA}.loop_jobs WHERE request_key = %s;", (m["request_key"],))
                    ex = cur.fetchone()
                    job_id = ex["id"] if ex else None
                if job_id:
                    cur.execute(f"UPDATE {PG_SCHEMA}.pattern_candidates SET promoted_job_id = %s WHERE id = %s;", (job_id, m["id"]))
                    promoted += 1
    return RedirectResponse(url="/?tab=patterns", status_code=303)

def _load_loop_config() -> dict:
    cfg = {}
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT key, value_json FROM {PG_SCHEMA}.loop_config ORDER BY key;")
            for r in cur.fetchall():
                cfg[r["key"]] = r["value_json"]
    return cfg

@app.post("/config/save")
async def form_config_save(request: Request):
    form = await request.form()
    updates = {}
    for k, raw in form.items():
        if k == "raw_json":
            try:
                parsed = json.loads(str(raw))
                if isinstance(parsed, dict):
                    updates.update(parsed)
            except Exception:
                pass
            continue
        sval = str(raw).strip()
        if sval.lower() in ("true", "false"):
            val = sval.lower() == "true"
        else:
            try:
                val = int(sval)
            except ValueError:
                try:
                    val = float(sval)
                except ValueError:
                    val = sval
        updates[k] = val
    with get_conn() as conn:
        with conn.cursor() as cur:
            for k, v in updates.items():
                cur.execute(
                    f"""
                    INSERT INTO {PG_SCHEMA}.loop_config (key, value_json, updated_at)
                    VALUES (%s, %s::jsonb, now())
                    ON CONFLICT (key) DO UPDATE SET value_json = EXCLUDED.value_json, updated_at = now();
                    """,
                    (k, json.dumps(v)),
                )
    Path("/opt/synapsLOOP/config/loop_config.json").write_text(json.dumps(_load_loop_config(), indent=2), encoding="utf-8")
    return RedirectResponse(url="/?tab=config", status_code=303)

@app.post("/patterns/toggle_generator")
def form_toggle_generator(name: str = Form(...), return_tab: str = Form("overview")):
    cfg = _load_loop_config()
    disabled = set(cfg.get("disabled_generators") or [])
    if name in disabled:
        disabled.remove(name)
    else:
        disabled.add(name)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {PG_SCHEMA}.loop_config (key, value_json, section, updated_at)
                VALUES ('disabled_generators', %s::jsonb, 'patterns', now())
                ON CONFLICT (key) DO UPDATE SET value_json = EXCLUDED.value_json, updated_at = now();
                """,
                (json.dumps(sorted(disabled)),),
            )
    safe_tab = return_tab if return_tab in ("overview", "patterns", "config") else "overview"
    return RedirectResponse(url=f"/?tab={safe_tab}", status_code=303)
