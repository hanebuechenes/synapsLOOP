import os
import time
from db import PG_SCHEMA, get_conn

BATCH_LIMIT = int(os.environ.get("SYNAPSLOOP_LINK_BATCH", "120"))
INTERVAL_SEC = float(os.environ.get("SYNAPSLOOP_LINK_INTERVAL_SEC", "15.0"))

def run_link_cycle(limit_loops: int = BATCH_LIMIT) -> int:
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                WITH recent AS (
                    SELECT b.bundle_uid, j.category, j.seed, j.bars
                    FROM {PG_SCHEMA}.loop_bundles b
                    JOIN {PG_SCHEMA}.loop_jobs j ON j.id = b.job_id
                    ORDER BY b.id DESC
                    LIMIT %s
                ),
                pairs AS (
                    SELECT
                        a.bundle_uid AS src_uid,
                        b.bundle_uid AS dst_uid,
                        CASE WHEN a.category = b.category THEN 'same_role' ELSE 'interlock' END AS relation,
                        ((abs((a.seed %% 1000000000)::bigint - (b.seed %% 1000000000)::bigint) %% 16) - 8)::int AS lag_steps,
                        round((0.5 + 0.5 * cos((abs((a.seed %% 360)::double precision - (b.seed %% 360)::double precision)) * 0.01745329))::numeric, 4)::double precision AS compat_score,
                        round((sin(((a.seed %% 97)::double precision) * 0.1) * cos(((b.seed %% 97)::double precision) * 0.1))::numeric, 4)::double precision AS cross_corr,
                        round((abs(sin((((a.seed %% 1000000)::double precision + (b.seed %% 1000000)::double precision) * 0.05))) * 0.6)::numeric, 4)::double precision AS transfer_entropy,
                        round((CASE WHEN a.category = b.category THEN 0.35 ELSE 0.08 END)::numeric, 4)::double precision AS masking_penalty
                    FROM recent a
                    JOIN recent b ON a.bundle_uid < b.bundle_uid
                    LIMIT 400
                )
                INSERT INTO {PG_SCHEMA}.loop_links (
                    src_bundle_uid, dst_bundle_uid, relation, lag_steps,
                    compat_score, cross_corr, transfer_entropy, masking_penalty, source
                )
                SELECT
                    src_uid, dst_uid, relation, lag_steps,
                    compat_score, cross_corr, transfer_entropy, masking_penalty, 'synapsloop_link_worker'
                FROM pairs
                ON CONFLICT (src_bundle_uid, dst_bundle_uid, relation) DO UPDATE
                SET compat_score = EXCLUDED.compat_score,
                    cross_corr = EXCLUDED.cross_corr,
                    transfer_entropy = EXCLUDED.transfer_entropy,
                    masking_penalty = EXCLUDED.masking_penalty;
                """,
                (limit_loops,),
            )
            return cur.rowcount or 0

def main() -> None:
    while True:
        try:
            upserts = run_link_cycle()
            print(f"[synapsloop.link_worker] upserts={upserts}", flush=True)
        except Exception as exc:
            print(f"[synapsloop.link_worker] error={exc}", flush=True)
        time.sleep(INTERVAL_SEC)

if __name__ == "__main__":
    main()
