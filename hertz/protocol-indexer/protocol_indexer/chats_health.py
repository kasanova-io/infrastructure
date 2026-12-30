"""Check the active shared source and Chats queue, never the retired native cursor."""
import argparse
import json
import os
from pathlib import Path
import re
import tempfile
import time

import psycopg
from psycopg.rows import dict_row

from .chats import MISSING_FUNDING


def snapshot(conn, max_age, prior, now):
    row = conn.execute("""WITH jobs AS (
        SELECT j.available_at, j.quarantined_at, coalesce(e.recorded_at,c.first_observed_at) AS since,
            (c.accepting_block IS NULL AND c.ever_accepted)
                OR coalesce((c.source_transaction->>'block_time')::bigint>=cfg.activated_at_ms,false) AS live,
            (j.quarantined_at IS NOT NULL AND j.funding_revision=c.revision
                AND j.last_error=%s) IS TRUE AS parked
        FROM protocol_indexer.consumer_jobs j
        JOIN protocol_indexer.canonical c USING(transaction_id)
        CROSS JOIN protocol_indexer.config cfg
        LEFT JOIN protocol_indexer.events e ON e.transaction_id=c.transaction_id AND e.revision=c.revision
        WHERE j.consumer='native-chats-v1')
        SELECT (SELECT value FROM vars WHERE key='block_checkpoint') AS checkpoint,
        (SELECT extract(epoch FROM clock_timestamp()-min(queued_at))
         FROM protocol_indexer.pending) AS capture_age,
        count(*) FILTER (WHERE live AND NOT parked) AS queued,
        count(*) FILTER (WHERE parked) AS quarantined,
        extract(epoch FROM clock_timestamp()-min(since) FILTER (WHERE live AND NOT parked)) AS delivery_age,
        extract(epoch FROM clock_timestamp()-min(quarantined_at) FILTER (WHERE parked)) AS quarantine_age,
        greatest(0,extract(epoch FROM clock_timestamp()-min(available_at) FILTER (WHERE live AND parked))) AS replay_overdue
        FROM jobs""", (MISSING_FUNDING,)).fetchone()
    checkpoint = row['checkpoint']
    if not isinstance(checkpoint, str) or re.fullmatch('[0-9a-f]{64}', checkpoint) is None:
        raise ValueError('missing shared source cursor')
    if prior is None:
        state = {'checkpoint': checkpoint, 'changed_at': now, 'advanced': False}
    else:
        if (not isinstance(prior, dict) or set(prior) != {'checkpoint', 'changed_at', 'advanced'}
                or not isinstance(prior['checkpoint'], str)
                or re.fullmatch('[0-9a-f]{64}', prior['checkpoint']) is None
                or type(prior['changed_at']) not in (int, float) or type(prior['advanced']) is not bool):
            raise ValueError('invalid source health state')
        state = (prior if prior['checkpoint'] == checkpoint
                 else {'checkpoint': checkpoint, 'changed_at': now, 'advanced': True})
    ages = {name: float(row[name]) if row[name] is not None else None
            for name in ('capture_age', 'delivery_age', 'replay_overdue')}
    ages['source_progress_age'] = now - state['changed_at']
    healthy = state['advanced'] and all(value is None or -30 <= value <= max_age for value in ages.values())
    return ({'healthy': healthy, 'source_advance_observed': state['advanced'],
             'queued': row['queued'], 'max_age_seconds': max_age,
             'quarantined': row['quarantined'],
             'quarantine_age': None if row['quarantine_age'] is None else float(row['quarantine_age']),
             'delivery_degraded': bool(row['quarantined']), **ages}, state)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--max-age-seconds', type=int, default=120)
    parser.add_argument('--state', type=Path, default=Path('/evidence/chats-source-health.json'))
    args = parser.parse_args()
    if not 30 <= args.max_age_seconds <= 3600:
        parser.error('max age must be between 30 and 3600 seconds')
    try:
        prior = json.loads(args.state.read_text()) if args.state.exists() else None
        with psycopg.connect(os.environ['PROTOCOL_DATABASE_URL'], row_factory=dict_row,
                connect_timeout=5, options='-c default_transaction_read_only=on -c statement_timeout=5000') as conn:
            result, state = snapshot(conn, args.max_age_seconds, prior, time.time())
        fd, name = tempfile.mkstemp(prefix='.chats-health-', dir=args.state.parent)
        try:
            with os.fdopen(fd, 'w') as stream:
                json.dump(state, stream, allow_nan=False)
            os.replace(name, args.state)
        finally:
            Path(name).unlink(missing_ok=True)
    except (psycopg.Error, KeyError, OSError, ValueError, TypeError):
        # Health output must not expose configured credentials or SQL errors.
        result = {'healthy': False, 'reason': 'shared_source_unavailable'}
    print(json.dumps(result))
    raise SystemExit(0 if result['healthy'] else 1)


if __name__ == '__main__':
    main()
