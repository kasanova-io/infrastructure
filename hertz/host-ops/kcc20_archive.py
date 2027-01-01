"""Rolling Full wRPC pages on a volume independent of the Discovery database."""
import asyncio
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time


def open_archive(path, network, anchor, budget):
    db = sqlite3.connect(path)
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA max_page_count=%d" % (budget // db.execute("PRAGMA page_size").fetchone()[0]))
    db.executescript("""
        CREATE TABLE IF NOT EXISTS checkpoint (
          id INTEGER PRIMARY KEY CHECK(id=1), network TEXT, cursor TEXT,
          last_poll INTEGER, tip INTEGER, last_daa INTEGER, last_block INTEGER);
        CREATE TABLE IF NOT EXISTS pages (
          seq INTEGER PRIMARY KEY AUTOINCREMENT, received INTEGER, start_hash TEXT,
          end_hash TEXT, digest TEXT, body BLOB);
        CREATE INDEX IF NOT EXISTS by_time ON pages(received);
        CREATE INDEX IF NOT EXISTS by_start ON pages(start_hash);
    """)
    with db:
        db.execute("INSERT OR IGNORE INTO checkpoint VALUES(1,?,?,0,0,0,0)", (network, anchor))
    if db.execute("SELECT network FROM checkpoint").fetchone()[0] != network:
        raise ValueError("Archive network mismatch")
    return db


def append(db, cursor, delta, tip, now, retention):
    groups = delta["chainBlockAcceptedTransactions"]
    added = delta["addedChainBlockHashes"]
    if added != [g["chainBlockHeader"]["hash"] for g in groups]:
        raise ValueError("Incomplete accepted chain")
    if not added and delta["removedChainBlockHashes"]:
        raise ValueError("No replacement chain, retaining current cursor")
    with db:
        db.execute("DELETE FROM pages WHERE seq IN (SELECT seq FROM pages WHERE received<? ORDER BY received LIMIT 32)",
                   (now - retention,))
        if added:
            header = groups[-1]["chainBlockHeader"]
            body = gzip.compress(json.dumps(delta, separators=(",", ":")).encode(), 3)
            db.execute("INSERT INTO pages(received,start_hash,end_hash,digest,body) VALUES(?,?,?,?,?)",
                       (now, cursor, added[-1], hashlib.sha256(body).hexdigest(), body))
            db.execute("UPDATE checkpoint SET last_daa=?,last_block=?", (int(header["daaScore"]), now))
        updated = db.execute("UPDATE checkpoint SET last_poll=?,tip=?,cursor=? WHERE cursor=?",
                             (now, tip, added[-1] if added else cursor, cursor))
        if updated.rowcount != 1:
            raise ValueError("Archive checkpoint changed")



def read_page(db, seq):
    digest, body = db.execute("SELECT digest,body FROM pages WHERE seq=?", (seq,)).fetchone()
    if hashlib.sha256(body).hexdigest() != digest:
        raise ValueError("Damaged archive page")
    return json.loads(gzip.decompress(body))


async def run():
    import kaspa
    from app.kcc20.store import prepare_delta
    cfg = json.loads(Path("config/config.json").read_text())[os.environ["ENVIRONMENT"]]["kcc20"]
    network = cfg["network_id"]
    path = Path(os.environ["ARCHIVE_PATH"])
    retention = int(os.environ["KEEP_DAYS"]) * 86400
    if retention <= 0:
        raise ValueError("Invalid retention")
    db = open_archive(path, network, os.environ["START_HASH"], int(os.environ["MAX_BYTES"]))
    encoding = {"borsh": kaspa.Encoding.Borsh, "serde-json": kaspa.Encoding.SerdeJson}
    rpc = kaspa.RpcClient(url=cfg["node_url"], encoding=encoding[cfg["node_encoding"]],
                          network_id=kaspa.NetworkId(network))
    await asyncio.wait_for(rpc.connect(), 15)
    try:
        while True:
            if shutil.disk_usage(path.parent).free < int(os.environ["RESERVE_BYTES"]):
                raise RuntimeError("Archive volume reserve reached")
            info = await asyncio.wait_for(rpc.get_server_info(), 10)
            if info["networkId"] != network or not info["isSynced"]:
                raise RuntimeError("Wrong network or unsynced node")
            cursor = db.execute("SELECT cursor FROM checkpoint").fetchone()[0]
            delta = await asyncio.wait_for(rpc.get_virtual_chain_from_block_v2({
                "startHash": cursor, "minConfirmationCount": 10, "dataVerbosityLevel": "Full"
            }), 60)
            prepare_delta(delta)
            tip = int(info["virtualDaaScore"])
            append(db, cursor, delta, tip, int(time.time()), retention)
            seq, lag = db.execute("SELECT (SELECT max(seq) FROM pages),tip-last_daa FROM checkpoint").fetchone()
            if os.getenv("CHECK_ONCE"):
                restored = read_page(db, seq) if seq else None
                if not seq or json.dumps(restored) != json.dumps(delta):
                    raise RuntimeError("No verified page")
                prepare_delta(restored)
                print(network, seq, lag, "round-trip OK")
                return
            await asyncio.sleep(0.25 if seq and lag > 1200 else 30)
    finally:
        await asyncio.wait_for(rpc.disconnect(), 5)


if __name__ == "__main__":
    asyncio.run(run())
