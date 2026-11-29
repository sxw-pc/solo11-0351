"""Read projections and replay raw requests independently of archived outcomes."""
from contextlib import closing
from pathlib import Path
import json
import sqlite3
from tempfile import TemporaryDirectory

from .blocks import attach_block_adapter, detach_block_adapter
from .service import submit, tip
from .store import connect, initialize, transaction
from .wire import Rejected, encode

TABLES = (
    'transactions', 'resources', 'write_intents', 'committed_writes', 'held_locks',
    'lock_requests', 'lock_transitions', 'resolver_grants', 'graph_scans', 'graph_edges', 'resolutions',
    'block_registry', 'block_holds', 'block_publish_intents', 'block_publications',
    'block_reclaim_debts', 'block_gate',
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
            uses_blocks = any(command['operation'].startswith('block_') for command in archived)
            temp_dir = TemporaryDirectory() if uses_blocks else None
            block_adapter = None
            if uses_blocks:
                # Replay the external allocator as its own independent file,
                # exactly as production separates the two SQLite databases.
                block_path = str(Path(temp_dir.name) / 'replay-blocks.sqlite')
                block_adapter = attach_block_adapter(replay, block_path)
            try:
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
            finally:
                if block_adapter is not None:
                    detach_block_adapter(replay)
                if temp_dir is not None:
                    temp_dir.cleanup()
            if tip(conn) != tip(replay):
                differences.append({'journal_tip': 'digest or command count differs'})
            # Block tables belong to the optional external-block subsystem;
            # they only exist materially once a block command was journaled.
            block_tables = set(TABLES) - {
                'transactions', 'resources', 'write_intents', 'committed_writes', 'held_locks',
                'lock_requests', 'lock_transitions', 'resolver_grants', 'graph_scans',
                'graph_edges', 'resolutions'}
            for table in TABLES:
                if table in block_tables and not uses_blocks:
                    continue
                if rows(conn, table) != rows(replay, table):
                    differences.append({'materialized': table})
    except sqlite3.Error as exc:
        differences.append({'database_mismatch': str(exc)})
    return {'verified': not differences, 'differences': differences, 'replayed_commands': processed}
