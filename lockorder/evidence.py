"""Read projections and replay raw requests independently of archived outcomes."""
from contextlib import closing
import json
import sqlite3

from .service import submit, tip
from .store import connect, initialize, transaction
from .wire import Rejected, encode

TABLES = (
    'transactions', 'resources', 'write_intents', 'committed_writes', 'held_locks',
    'lock_requests', 'lock_transitions', 'resolver_grants', 'graph_scans', 'graph_edges', 'resolutions',
    'positions', 'position_intents', 'position_revisions', 'position_holds', 'range_holds',
    'predicate_reads', 'predicate_read_versions',
)


def rows(conn, table):
    return [dict(row) for row in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')]


def snapshot(conn, table=None):
    if table is not None and table not in TABLES:
        raise Rejected('unknown_projection', table=table)
    with transaction(conn):
        return {key: rows(conn, key) for key in ((table,) if table else TABLES)}


def audit(conn):
    differences = []
    processed = 0
    try:
        with transaction(conn), closing(connect(':memory:')) as replay:
            initialize(replay)
            archived = rows(conn, 'command_journal')
            for expected, command in enumerate(archived, 1):
                number = command['number']
                if number != expected:
                    differences.append({'journal_position': number, 'expected': expected})
                try:
                    result = submit(replay, command['request_id'], command['operation'], json.loads(command['arguments']))
                except (Rejected, ValueError, TypeError, sqlite3.Error) as exc:
                    differences.append({'replay_failed': number, 'reason': str(exc)})
                    continue
                processed += 1
                if encode(result) != command['outcome']:
                    differences.append({'archived_outcome': number, 'replayed': result})
            if tip(conn) != tip(replay):
                differences.append({'journal_tip': 'digest or command count differs'})
            for table in TABLES:
                if rows(conn, table) != rows(replay, table):
                    differences.append({'materialized': table})
    except sqlite3.Error as exc:
        differences.append({'database_mismatch': str(exc)})
    return {'verified': not differences, 'differences': differences, 'replayed_commands': processed}
