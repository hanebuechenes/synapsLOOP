import json
import os
import socket
import time
import uuid
from db import PG_SCHEMA, get_conn
from bundle_builder import build_control_bundle

BUNDLES_ROOT = os.environ.get("SYNAPSLOOP_BUNDLES", "/opt/synapsLOOP/data/bundles")
POLL_SEC = float(os.environ.get("SYNAPSLOOP_POLL_SEC", "1.0"))
WORKER_ID = f"{socket.gethostname()}:{os.getpid()}"

def claim_next_job():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                WITH next_job AS (
                    SELECT id
                    FROM {PG_SCHEMA}.loop_jobs
                    WHERE status = 'queued'
                    ORDER BY id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE {PG_SCHEMA}.loop_jobs j
                SET status = 'running',
                    locked_by = %s,
                    locked_at = now(),
                    updated_at = now()
                FROM next_job
                WHERE j.id = next_job.id
                RETURNING j.*;
                """,
                (WORKER_ID,),
            )
            return cur.fetchone()

def main() -> None:
    while True:
        job = claim_next_job()
        if not job:
            time.sleep(POLL_SEC)
            continue

        bundle_uid = f"loop_{job['id']}_{uuid.uuid4().hex[:8]}"
        bundle_dir = os.path.join(BUNDLES_ROOT, bundle_uid)
        try:
            res = build_control_bundle(
                bundle_dir=bundle_dir,
                category=job["category"],
                seed=int(job["seed"]),
                ppqn=int(job["ppqn"]),
                bars=int(job["bars"]),
            )
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        INSERT INTO {PG_SCHEMA}.loop_bundles
                            (job_id, bundle_uid, version, signals, contains_audio, sha256, storage_path)
                        VALUES (%s, %s, 1, %s::jsonb, FALSE, %s, %s);
                        """,
                        (
                            job["id"],
                            bundle_uid,
                            json.dumps(res["signals"]),
                            res["sha256"],
                            bundle_dir,
                        ),
                    )
                    cur.execute(
                        f"""
                        UPDATE {PG_SCHEMA}.loop_jobs
                        SET status = 'done', error_msg = NULL, updated_at = now()
                        WHERE id = %s;
                        """,
                        (job["id"],),
                    )
        except Exception as exc:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        UPDATE {PG_SCHEMA}.loop_jobs
                        SET status = 'failed', error_msg = %s, updated_at = now()
                        WHERE id = %s;
                        """,
                        (str(exc), job["id"]),
                    )

if __name__ == "__main__":
    main()
