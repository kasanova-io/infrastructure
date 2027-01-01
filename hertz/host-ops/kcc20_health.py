"""Read-only host check. The existing Telegram route handles notification."""
import json
import os
import sqlite3
import subprocess
import sys
import time

PROBE = """
import asyncio, asyncpg, json
from app import config
async def inspect():
    db=await asyncpg.connect(config.DB_DSN,command_timeout=5)
    async with db.transaction(readonly=True):
        state=await db.fetchrow('''SELECT network_id, observed_daa_score-last_daa_score AS lag,
          extract(epoch from now()-updated_at)::int AS age, degraded_reason IS NOT NULL AS degraded,
          (SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class
           WHERE relnamespace='kcc20'::regnamespace AND relkind IN ('r','m')) AS used
          FROM kcc20.node_state WHERE network_id=$1''', config._config['kcc20']['network_id'])
        print(json.dumps(dict(state)))
    await db.close()
asyncio.run(inspect())
"""


def issues(state, archive, now, budget):
    alerts = []
    if state["degraded"] or state["age"] > 180 or state["lag"] is None or not 0 <= state["lag"] <= 1200:
        alerts.append(f"index lag {state['lag']} DAA, age {state['age']}s, degraded={state['degraded']}")
    if state["used"] >= budget * 0.75:
        alerts.append(f"schema at {state['used']/budget:.0%} of writer limit")
    if archive["network"] != state["network_id"]:
        alerts.append("archive network mismatch")
    if now-archive["last_poll"] > 180 or now-archive["last_block"] > 300 or archive["tip"]-archive["last_daa"] > 1200:
        alerts.append("archive stale")
    if archive["last_daa"] > 0 and archive["tip"]-archive["last_daa"] < -1200:
        alerts.append("archive tip regressed")
    if archive["fraction"] >= 0.75:
        alerts.append(f"archive at {archive['fraction']:.0%} of capacity")
    return alerts


if __name__ == "__main__":
    state = json.loads(subprocess.check_output(
        ["docker", "exec", os.environ["WORKER"], ".venv/bin/python", "-c", PROBE],
        timeout=18))
    db = sqlite3.connect("file:" + os.environ["ARCHIVE_DIR"] + "/pages.sqlite?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    snapshot = dict(db.execute("SELECT * FROM checkpoint").fetchone())
    snapshot["fraction"] = db.execute("PRAGMA page_count").fetchone()[0] * db.execute("PRAGMA page_size").fetchone()[0] / int(os.environ["MAX_BYTES"])
    problems = issues(state, snapshot, time.time(), int(os.environ["SCHEMA_BUDGET"]))
    if problems:
        print("; ".join(problems))
        sys.exit(1)
    print(json.dumps([state, snapshot]))
