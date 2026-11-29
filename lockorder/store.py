"""Database schema and transaction boundaries."""
from pathlib import Path
from contextlib import contextmanager
import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS command_journal (
    number INTEGER PRIMARY KEY CHECK (number > 0), request_id TEXT NOT NULL UNIQUE,
    operation TEXT NOT NULL, arguments TEXT NOT NULL, outcome TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS journal_tip (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    last_number INTEGER NOT NULL, digest TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS transactions (
    tx TEXT PRIMARY KEY, owner TEXT NOT NULL, team TEXT NOT NULL,
    importance INTEGER NOT NULL, guarded INTEGER NOT NULL,
    admission INTEGER NOT NULL UNIQUE, state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS resources (
    resource TEXT PRIMARY KEY, value TEXT NOT NULL, version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS write_intents (
    tx TEXT NOT NULL REFERENCES transactions(tx), resource TEXT NOT NULL REFERENCES resources(resource),
    value TEXT NOT NULL, state TEXT NOT NULL, PRIMARY KEY (tx, resource)
);
CREATE TABLE IF NOT EXISTS committed_writes (
    resource TEXT NOT NULL REFERENCES resources(resource), revision INTEGER NOT NULL,
    tx TEXT NOT NULL REFERENCES transactions(tx), old_value TEXT NOT NULL, new_value TEXT NOT NULL,
    PRIMARY KEY (resource, revision)
);
CREATE TABLE IF NOT EXISTS held_locks (
    resource TEXT NOT NULL REFERENCES resources(resource), tx TEXT NOT NULL REFERENCES transactions(tx),
    mode TEXT NOT NULL CHECK (mode IN ('S', 'X')), PRIMARY KEY (resource, tx)
);
CREATE TABLE IF NOT EXISTS lock_requests (
    ticket TEXT PRIMARY KEY, sequence INTEGER NOT NULL UNIQUE, tx TEXT NOT NULL REFERENCES transactions(tx),
    kind TEXT NOT NULL CHECK (kind IN ('resource', 'position', 'range')),
    resource TEXT REFERENCES resources(resource),
    namespace TEXT, position INTEGER, lo INTEGER, hi INTEGER,
    mode TEXT NOT NULL CHECK (mode IN ('S', 'X')), state TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS one_wait_per_tx ON lock_requests(tx) WHERE state='waiting';
CREATE INDEX IF NOT EXISTS resource_queue ON lock_requests(resource, sequence) WHERE state='waiting';
CREATE INDEX IF NOT EXISTS position_queue ON lock_requests(namespace, position) WHERE state='waiting';
CREATE INDEX IF NOT EXISTS range_queue ON lock_requests(namespace, lo, hi) WHERE state='waiting';
CREATE TABLE IF NOT EXISTS lock_transitions (
    number INTEGER PRIMARY KEY, ticket TEXT NOT NULL REFERENCES lock_requests(ticket),
    state TEXT NOT NULL, cause TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS positions (
    namespace TEXT NOT NULL, position INTEGER NOT NULL, value TEXT NOT NULL, version INTEGER NOT NULL,
    creating_tx TEXT REFERENCES transactions(tx), deleting_tx TEXT REFERENCES transactions(tx),
    PRIMARY KEY (namespace, position)
);
CREATE TABLE IF NOT EXISTS position_intents (
    tx TEXT NOT NULL REFERENCES transactions(tx), namespace TEXT NOT NULL, position INTEGER NOT NULL,
    op TEXT NOT NULL CHECK (op IN ('insert', 'move_in', 'move_out', 'delete')),
    value TEXT NOT NULL, base_version INTEGER NOT NULL, state TEXT NOT NULL, prior_value TEXT,
    PRIMARY KEY (tx, namespace, position)
);
CREATE TABLE IF NOT EXISTS position_revisions (
    namespace TEXT NOT NULL, position INTEGER NOT NULL, revision INTEGER NOT NULL,
    tx TEXT NOT NULL REFERENCES transactions(tx), old_value TEXT, new_value TEXT,
    op TEXT NOT NULL CHECK (op IN ('insert', 'move_in', 'move_out', 'delete')),
    PRIMARY KEY (namespace, position, revision)
);
CREATE TABLE IF NOT EXISTS position_holds (
    tx TEXT NOT NULL REFERENCES transactions(tx), namespace TEXT NOT NULL, position INTEGER NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('S', 'X')), PRIMARY KEY (tx, namespace, position)
);
CREATE TABLE IF NOT EXISTS range_holds (
    tx TEXT NOT NULL REFERENCES transactions(tx), namespace TEXT NOT NULL,
    lo INTEGER NOT NULL, hi INTEGER NOT NULL, mode TEXT NOT NULL CHECK (mode IN ('S', 'X')),
    PRIMARY KEY (tx, namespace, lo, hi)
);
CREATE TABLE IF NOT EXISTS predicate_reads (
    tx TEXT NOT NULL REFERENCES transactions(tx), ticket TEXT NOT NULL,
    namespace TEXT NOT NULL, lo INTEGER NOT NULL, hi INTEGER NOT NULL, PRIMARY KEY (tx, ticket)
);
CREATE TABLE IF NOT EXISTS predicate_read_versions (
    tx TEXT NOT NULL REFERENCES transactions(tx), namespace TEXT NOT NULL,
    position INTEGER NOT NULL, version INTEGER NOT NULL, PRIMARY KEY (tx, namespace, position)
);
CREATE TABLE IF NOT EXISTS resolver_grants (
    principal TEXT NOT NULL, team TEXT NOT NULL, allow_guarded INTEGER NOT NULL, enabled INTEGER NOT NULL,
    PRIMARY KEY (principal, team)
);
CREATE TABLE IF NOT EXISTS graph_scans (
    scan TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, cycles TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS graph_edges (
    scan TEXT NOT NULL REFERENCES graph_scans(scan), waiter TEXT NOT NULL, blocker TEXT NOT NULL,
    waiting_ticket TEXT NOT NULL, resource TEXT NOT NULL, basis TEXT NOT NULL,
    PRIMARY KEY (scan, waiting_ticket, blocker, basis)
);
CREATE TABLE IF NOT EXISTS resolutions (
    resolution TEXT PRIMARY KEY, scan TEXT NOT NULL REFERENCES graph_scans(scan), principal TEXT NOT NULL,
    focus TEXT NOT NULL, disposition TEXT NOT NULL, victim TEXT, regranted TEXT NOT NULL
);
"""


def connect(path, *, readonly=False):
    if str(path) == ':memory:':
        conn = sqlite3.connect(':memory:', isolation_level=None)
    else:
        resolved = Path(path).resolve()
        target = resolved.as_uri() + '?mode=ro' if readonly else resolved
        conn = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA foreign_keys = ON')
    if readonly:
        conn.execute('PRAGMA query_only = ON')
    return conn


def initialize(conn):
    conn.executescript(SCHEMA)


@contextmanager
def transaction(conn, write=False):
    conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
    try:
        yield
    except BaseException:
        conn.rollback()
        raise
    else:
        conn.commit()
