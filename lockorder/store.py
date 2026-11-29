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
    admission INTEGER NOT NULL UNIQUE, state TEXT NOT NULL,
    lease_term INTEGER, lease_generation INTEGER, lease_state TEXT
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
    mode TEXT NOT NULL CHECK (mode IN ('S', 'X')),
    lease_term INTEGER, lease_deadline INTEGER, lease_generation INTEGER,
    PRIMARY KEY (resource, tx)
);
CREATE TABLE IF NOT EXISTS lock_requests (
    ticket TEXT PRIMARY KEY, sequence INTEGER NOT NULL UNIQUE, tx TEXT NOT NULL REFERENCES transactions(tx),
    resource TEXT NOT NULL REFERENCES resources(resource), mode TEXT NOT NULL CHECK (mode IN ('S', 'X')),
    state TEXT NOT NULL, lease_term INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS one_wait_per_tx ON lock_requests(tx) WHERE state='waiting';
CREATE INDEX IF NOT EXISTS resource_queue ON lock_requests(resource, sequence) WHERE state='waiting';
CREATE TABLE IF NOT EXISTS lock_transitions (
    number INTEGER PRIMARY KEY, ticket TEXT NOT NULL REFERENCES lock_requests(ticket),
    state TEXT NOT NULL, cause TEXT NOT NULL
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
CREATE TABLE IF NOT EXISTS lease_clock (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1), now INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS coordination_grants (
    principal TEXT NOT NULL, role TEXT NOT NULL CHECK (role IN ('advance', 'confirm')),
    enabled INTEGER NOT NULL, PRIMARY KEY (principal, role)
);
CREATE TABLE IF NOT EXISTS lease_events (
    event TEXT PRIMARY KEY, tx TEXT NOT NULL REFERENCES transactions(tx), disposition TEXT NOT NULL,
    next_disposition TEXT, principal TEXT NOT NULL, resume INTEGER NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0, released TEXT NOT NULL, regranted TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lock_isolations (
    key TEXT PRIMARY KEY, tx TEXT NOT NULL REFERENCES transactions(tx),
    resource TEXT NOT NULL REFERENCES resources(resource), mode TEXT NOT NULL CHECK (mode IN ('S', 'X')),
    generation INTEGER NOT NULL, event TEXT NOT NULL REFERENCES lease_events(event), state TEXT NOT NULL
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
