import hashlib
import json
import os
import time
import uuid
from db import PG_SCHEMA, get_conn

INTERVAL_SEC = float(os.environ.get("SYNAPSLOOP_SOLVER_INTERVAL_SEC", "30.0"))

def solve_track_bundles(limit_bundles: int = 24) -> int:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT b.bundle_uid, j.category, j.bars, j.seed
                FROM {PG_SCHEMA}.loop_bundles b
                JOIN {PG_SCHEMA}.loop_jobs j ON j.id = b.job_id
                ORDER BY b.id DESC
                LIMIT 300;
                """
            )
            rows = cur.fetchall()

        rhythm = [r for r in rows if r["category"] == "rhythm"]
        other = [r for r in rows if r["category"] != "rhythm"]
        if not rhythm:
            return 0

        created = 0
        with conn.cursor() as cur:
            for i in range(min(limit_bundles, len(rhythm))):
                r = rhythm[i]
                b_uid = other[i % len(other)]["bundle_uid"] if other else r["bundle_uid"]
                m_uid = other[(i + 1) % len(other)]["bundle_uid"] if len(other) > 1 else r["bundle_uid"]
                bundle_id = f"tb_{r['bundle_uid']}_{i}"
                payload = f"{bundle_id}|{r['bundle_uid']}|{b_uid}|{m_uid}".encode("utf-8")
                digest = hashlib.sha256(payload).hexdigest()
                score = round(0.65 + ((int(r["seed"]) % 35) / 100.0), 4)
                cur.execute(
                    f"""
                    INSERT INTO {PG_SCHEMA}.track_bundles (
                        bundle_id, name, style_primary, bpm, bars,
                        rhythm_bundle_uid, bass_bundle_uid, melody_bundle_uid,
                        bundle_score, manifest_sha256, contains_audio
                    )
                    VALUES (%s, %s, 'deep_techno', 130.0, %s, %s, %s, %s, %s, %s, FALSE)
                    ON CONFLICT (bundle_id) DO UPDATE
                    SET bundle_score = EXCLUDED.bundle_score,
                        manifest_sha256 = EXCLUDED.manifest_sha256,
                        updated_at = now();
                    """,
                    (
                        bundle_id,
                        f"Bundle #{i+1} ({r['bundle_uid']})",
                        int(r["bars"] or 4),
                        r["bundle_uid"],
                        b_uid,
                        m_uid,
                        score,
                        digest,
                    ),
                )
                created += 1
        conn.commit()
        return created

def main() -> None:
    while True:
        try:
            n = solve_track_bundles()
            print(f"[synapsloop.bundle_solver] solved={n}", flush=True)
        except Exception as exc:
            print(f"[synapsloop.bundle_solver] error={exc}", flush=True)
        time.sleep(INTERVAL_SEC)

if __name__ == "__main__":
    main()
