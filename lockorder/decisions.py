"""Global decisions for prepared branches, durable in their own SQLite file.

The branch store and this decision store are two independent databases. The
protocol fixes its commitment point at the moment a decision is recorded here:

1. A branch prepares in the branch store, promising its staged write intents
   under a coordinator identity and term. The prepare digest binds the exact
   content. A prepared branch keeps its locks and waits for this store.
2. A pre-registered trusted local coordinator records the global decision
   here, bound to the branch identity, the prepare digest and the coordinator
   term. That durable record is the commitment: once written it can never be
   contradicted, and a decision offered under a stale term is refused.
3. The branch imports the recorded decision and settles exactly once.

If the process dies after the branch prepared but before a decision is
recorded, the branch stays prepared: lost contact is never a rollback. Only a
persisted close grant may record an abort for such an undecided prepare.

Every function here commits its own durable step on the decision store; no
branch-store transaction ever spans this file, and nothing uses ATTACH.
"""
from .store import transaction
from .wire import Rejected, digest, name, number

SCHEMA = """
CREATE TABLE IF NOT EXISTS coordinators (
    coordinator TEXT PRIMARY KEY, term INTEGER NOT NULL CHECK (term > 0)
);
CREATE TABLE IF NOT EXISTS close_grants (
    principal TEXT PRIMARY KEY, enabled INTEGER NOT NULL CHECK (enabled IN (0, 1))
);
CREATE TABLE IF NOT EXISTS decisions (
    tx TEXT NOT NULL, digest TEXT NOT NULL, term INTEGER NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('commit', 'abort')),
    issuer TEXT NOT NULL, kind TEXT NOT NULL CHECK (kind IN ('decision', 'close')),
    PRIMARY KEY (tx, digest, term)
);
"""


def initialize(conn):
    conn.executescript(SCHEMA)


def register(conn, coordinator, term):
    """Pre-register a trusted local coordinator, or advance its term."""
    name(coordinator)
    number(term, 1)
    with transaction(conn, write=True):
        row = conn.execute('SELECT term FROM coordinators WHERE coordinator=?', (coordinator,)).fetchone()
        if row and term < row['term']:
            raise Rejected('stale_term', coordinator=coordinator, term=term, current=row['term'])
        conn.execute('INSERT INTO coordinators VALUES (?, ?) ON CONFLICT(coordinator) '
                     'DO UPDATE SET term=excluded.term', (coordinator, term))
    return {'status': 'coordinator_registered', 'coordinator': coordinator, 'term': term}


def grant_close(conn, principal, enabled=True):
    """Persist (or revoke) the credential that may close an undecided prepare."""
    name(principal)
    if type(enabled) is not bool:
        raise Rejected('invalid_close_grant')
    with transaction(conn, write=True):
        conn.execute('INSERT INTO close_grants VALUES (?, ?) ON CONFLICT(principal) '
                     'DO UPDATE SET enabled=excluded.enabled', (principal, enabled))
    return {'status': 'close_grant_changed', 'principal': principal, 'enabled': enabled}


def record(conn, tx, prepared, term, outcome, issuer, kind):
    existing = conn.execute('SELECT * FROM decisions WHERE tx=? AND digest=? AND term=?',
                            (tx, prepared, term)).fetchone()
    if existing:
        if existing['outcome'] == outcome and existing['issuer'] == issuer and existing['kind'] == kind:
            return dict(existing), False
        raise Rejected('decision_conflict', tx=tx, digest=prepared, term=term,
                       recorded=existing['outcome'])
    conn.execute('INSERT INTO decisions VALUES (?, ?, ?, ?, ?, ?)',
                 (tx, prepared, term, outcome, issuer, kind))
    return {'tx': tx, 'digest': prepared, 'term': term,
            'outcome': outcome, 'issuer': issuer, 'kind': kind}, True


def decide(conn, coordinator, term, tx, prepared, commit):
    """Record the global decision for one prepare; the commitment point."""
    name(coordinator)
    name(tx)
    digest(prepared)
    number(term, 1)
    if type(commit) is not bool:
        raise Rejected('invalid_commit_flag')
    outcome = 'commit' if commit else 'abort'
    with transaction(conn, write=True):
        row = conn.execute('SELECT term FROM coordinators WHERE coordinator=?', (coordinator,)).fetchone()
        if row is None:
            raise Rejected('unknown_coordinator', coordinator=coordinator)
        if term < row['term']:
            raise Rejected('stale_term', coordinator=coordinator, term=term, current=row['term'])
        if term > row['term']:
            raise Rejected('unregistered_term', coordinator=coordinator, term=term, current=row['term'])
        decision, fresh = record(conn, tx, prepared, term, outcome, coordinator, 'decision')
    return {'status': 'decision_recorded' if fresh else 'decision_already_recorded', **decision}


def close(conn, principal, tx, prepared, term):
    """Record an abort for an undecided prepare; needs a persisted close grant."""
    name(principal)
    name(tx)
    digest(prepared)
    number(term, 1)
    with transaction(conn, write=True):
        grant = conn.execute('SELECT enabled FROM close_grants WHERE principal=?', (principal,)).fetchone()
        if grant is None or not grant['enabled']:
            raise Rejected('close_not_authorized', principal=principal)
        decision, fresh = record(conn, tx, prepared, term, 'abort', principal, 'close')
    return {'status': 'close_recorded' if fresh else 'close_already_recorded', **decision}


def decision_for(conn, tx, prepared, term):
    name(tx)
    digest(prepared)
    number(term, 1)
    with transaction(conn):
        row = conn.execute('SELECT * FROM decisions WHERE tx=? AND digest=? AND term=?',
                           (tx, prepared, term)).fetchone()
    return dict(row) if row else None


def all_decisions(conn):
    with transaction(conn):
        return [dict(row) for row in conn.execute('SELECT * FROM decisions ORDER BY tx, digest, term')]
