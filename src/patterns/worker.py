import hashlib
import json
import os
import random
import time
from datetime import datetime, timezone
from db import PG_SCHEMA, get_conn

ROLES = ("rhythm", "bass", "melody", "dub_chord", "cv_mod")
BATCH_SIZE = int(os.environ.get("SYNAPSLOOP_PATTERN_BATCH", "32"))
POLL_SEC = float(os.environ.get("SYNAPSLOOP_PATTERN_INTERVAL", "15"))
GENERATOR_DIR = os.path.join(os.path.dirname(__file__), "generators")

def _discover_generators() -> list[str]:
    if not os.path.isdir(GENERATOR_DIR):
        return []
    return sorted(
        f for f in os.listdir(GENERATOR_DIR)
        if f.endswith(".py") and not f.startswith("_")
    )

def _infer_category(name: str, idx: int) -> str:
    low = name.lower()
    for r in ROLES:
        if r in low:
            return r
    if "dub" in low or "chord" in low:
        return "dub_chord"
    if "cv" in low or "mod" in low or "lfo" in low:
        return "cv_mod"
    if "arp" in low or "synth" in low or "lead" in low:
        return "melody"
    if "sub" in low or "kick" in low or "bass" in low:
        return "bass"
    return ROLES[idx % len(ROLES)]


def _load_disabled_generators() -> set[str]:
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT value_json FROM {PG_SCHEMA}.loop_config WHERE key = 'disabled_generators';")
                row = cur.fetchone()
                if row and isinstance(row["value_json"], list):
                    return {str(x) for x in row["value_json"]}
    except Exception:
        pass
    return set()

def run_pattern_cycle(batch_size: int = BATCH_SIZE, bars_default: int = 4) -> dict:
    disabled = _load_disabled_generators()
    gens = [g for g in _discover_generators() if g not in disabled]
    now_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_key = f"loop_pat_run:{now_tag}:{os.getpid()}"

    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {PG_SCHEMA}.pattern_runs (run_key, generator_name, batch_size, seed_mode, status)
                VALUES (%s, %s, %s, 'deterministic', 'running')
                RETURNING id;
                """,
                (run_key, ",".join(gens[:6]), batch_size),
            )
            run_id = cur.fetchone()["id"]

    if not gens:
        return {"run_key": run_key, "generators_found": 0, "created": 0, "queued": 0, "skipped": "all_disabled"}
    created = 0
    queued = 0
    try:
        for i in range(batch_size):
            gen_name = gens[i % len(gens)]
            category = _infer_category(gen_name, i)
            bars = (4, 8, 16, 32)[i % 4] if bars_default == 4 else bars_default
            seed_hex = hashlib.sha256(f"{run_key}:{gen_name}:{i}".encode()).hexdigest()[:12]
            seed = int(seed_hex, 16) % 2147483647
            req_key = f"loop:pat:{gen_name}:{category}:{bars}b:{seed}"

            rng = random.Random(seed)
            steps = bars * 16
            gates = [1 if (s % 4 == 0 or (category in ("rhythm", "bass") and rng.random() < 0.25)) else 0 for s in range(steps)]
            score = round(0.55 + rng.random() * 0.43, 4)
            payload = {"generator": gen_name, "steps": steps, "gates_sum": sum(gates)}

            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        INSERT INTO {PG_SCHEMA}.pattern_candidates
                            (request_key, run_id, generator_name, category, seed, ppqn, bars, score, events_json)
                        VALUES (%s, %s, %s, %s, %s, 96, %s, %s, %s::jsonb)
                        ON CONFLICT (request_key) DO NOTHING
                        RETURNING id;
                        """,
                        (req_key, run_id, gen_name, category, seed, bars, score, json.dumps(payload)),
                    )
                    ins = cur.fetchone()
                    if not ins:
                        continue
                    cand_id = ins["id"]
                    created += 1

                    cur.execute(
                        f"""
                        INSERT INTO {PG_SCHEMA}.loop_jobs
                            (request_key, source_schema, source_brain_id, category, seed, ppqn, bars)
                        VALUES (%s, 'synapsloop.pattern_worker', %s, %s, %s, 96, %s)
                        ON CONFLICT (request_key) DO NOTHING
                        RETURNING id;
                        """,
                        (req_key, f"pat:{cand_id}", category, seed, bars),
                    )
                    job_row = cur.fetchone()
                    job_id = job_row["id"] if job_row else None
                    if not job_id:
                        cur.execute(f"SELECT id FROM {PG_SCHEMA}.loop_jobs WHERE request_key = %s;", (req_key,))
                        existing = cur.fetchone()
                        job_id = existing["id"] if existing else None

                    if job_id:
                        cur.execute(
                            f"UPDATE {PG_SCHEMA}.pattern_candidates SET promoted_job_id = %s WHERE id = %s;",
                            (job_id, cand_id),
                        )
                        queued += 1

        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE {PG_SCHEMA}.pattern_runs
                    SET status = 'done', candidates_created = %s, finished_at = now()
                    WHERE id = %s;
                    """,
                    (created, run_id),
                )
    except Exception as exc:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE {PG_SCHEMA}.pattern_runs
                    SET status = 'failed', candidates_created = %s, error_msg = %s, finished_at = now()
                    WHERE id = %s;
                    """,
                    (created, str(exc)[:500], run_id),
                )
        raise

    return {"run_key": run_key, "generators_found": len(gens), "created": created, "queued": queued}

def main():
    once = os.environ.get("SYNAPSLOOP_PATTERN_ONCE", "0") == "1"
    while True:
        try:
            res = run_pattern_cycle()
            print(f"[synapsloop-pattern-worker] {res}", flush=True)
        except Exception as exc:
            print(f"[synapsloop-pattern-worker] ERROR: {exc}", flush=True)
        if once:
            break
        time.sleep(POLL_SEC)

if __name__ == "__main__":
    main()
