"""Export a contiguous retained range to stdout without modifying Discovery."""
import argparse
import json
from pathlib import Path
import sqlite3
from kcc20_archive import read_page

parser = argparse.ArgumentParser()
parser.add_argument("archive", type=Path)
parser.add_argument("network")
parser.add_argument("start_hash")
parser.add_argument("end_hash")
args = parser.parse_args()
db = sqlite3.connect(args.archive.resolve().as_uri() + "?mode=ro", uri=True)
if db.execute("SELECT network FROM checkpoint").fetchone()[0] != args.network:
    raise SystemExit("Network mismatch")
row = db.execute("SELECT min(seq) FROM pages WHERE start_hash=?", (args.start_hash,)).fetchone()
seq = row[0]
cursor = args.start_hash
while cursor != args.end_hash:
    page = db.execute("SELECT start_hash,end_hash FROM pages WHERE seq=?", (seq,)).fetchone()
    if not page or page[0] != cursor:
        raise SystemExit("Archive gap or endpoint unavailable. Discard partial export.")
    delta = read_page(db, seq)
    if delta["addedChainBlockHashes"][-1] != page[1]:
        raise SystemExit("Page endpoint mismatch")
    print(json.dumps(dict(network=args.network, startHash=cursor, delta=delta), separators=(",", ":")))
    cursor = page[1]
    seq += 1
