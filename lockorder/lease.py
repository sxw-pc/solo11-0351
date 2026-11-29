"""Persisted coordination clock, lease authority and expiry fencing.

The clock only ever moves forward.  Revoking ``advance`` or ``confirm``
authority changes what a principal may do next; it can never rewind a
deadline or revive a generation that has already been spent.
"""
from .wire import Rejected, name, number


def clock(conn):
    row = conn.execute('SELECT now FROM lease_clock WHERE singleton=1').fetchone()
    return row['now'] if row else 0


def advance(conn, through):
    current = clock(conn)
    if through < current:
        raise Rejected('clock_regression', now=current)
    conn.execute('INSERT INTO lease_clock VALUES (1, ?) ON CONFLICT(singleton) '
                 'DO UPDATE SET now=excluded.now', (through,))
    return through


def may(conn, principal, role):
    name(principal)
    row = conn.execute('SELECT enabled FROM coordination_grants WHERE principal=? AND role=?',
                       (principal, role)).fetchone()
    return bool(row and row['enabled'])


def require(conn, principal, role, code):
    if not may(conn, principal, role):
        raise Rejected(code, principal=principal)


def authorize(conn, principal, role, enabled=True):
    name(principal)
    if role not in ('advance', 'confirm'):
        raise Rejected('invalid_coordination_role', role=role)
    if type(enabled) is not bool:
        raise Rejected('invalid_authority_flag')
    conn.execute('INSERT INTO coordination_grants VALUES (?, ?, ?) ON CONFLICT(principal,role) '
                 'DO UPDATE SET enabled=excluded.enabled', (principal, role, enabled))
    return {'status': 'coordination_grant_changed', 'principal': principal,
            'role': role, 'enabled': enabled}


def tick(conn, through, principal):
    """Move the coordination clock forward under independently granted authority."""
    number(through)
    current = clock(conn)
    if through < current:
        raise Rejected('clock_regression', now=current)
    require(conn, principal, 'advance', 'unauthorized_advance')
    return {'status': 'clock_advanced', 'now': advance(conn, through), 'principal': principal}


def state(conn, tx):
    return conn.execute('SELECT lease_term, lease_generation, lease_state, state '
                        'FROM transactions WHERE tx=?', (tx,)).fetchone()


def generation_spent(conn, tx, generation):
    """A generation is spent forever once any isolation row refers to it."""
    if generation is None:
        return False
    return conn.execute('SELECT 1 FROM lock_isolations WHERE tx=? AND generation=? LIMIT 1',
                        (tx, generation)).fetchone() is not None


def lock_valid(conn, row, now):
    if row['lease_term'] is None:
        return True
    if row['lease_deadline'] is None or row['lease_deadline'] <= now:
        return False
    return not generation_spent(conn, row['tx'], row['lease_generation'])


def expired_holds(conn, tx, now):
    rows = conn.execute('SELECT * FROM held_locks WHERE tx=? ORDER BY resource', (tx,)).fetchall()
    return [row for row in rows if row['lease_term'] is not None and
            (row['lease_deadline'] is None or row['lease_deadline'] <= now)]


def is_expired(conn, tx, now=None):
    now = clock(conn) if now is None else now
    row = state(conn, tx)
    if row is None:
        return False
    if row['lease_state'] in ('expired', 'quarantined', 'isolated', 'released'):
        return True
    if row['lease_term'] is None and row['lease_generation'] is None:
        return False
    return bool(expired_holds(conn, tx, now))


def drainable(conn, tx):
    """Whether a waiting request may still be granted to its transaction."""
    row = state(conn, tx)
    if row is None or row['state'] != 'active':
        return False
    if row['lease_state'] in ('expired', 'quarantined', 'isolated', 'released'):
        return False
    return not is_expired(conn, tx)


def fence(conn, tx, resources=None):
    """Reject writes and publication from an expired or disposed generation.

    ``resources`` forces the caller to prove that *every* resource it is about
    to publish still holds a live exclusive lease.  One expired lock is enough
    to poison the whole transaction, so remaining intents never commit under a
    partial two-phase lock guarantee.
    """
    now = clock(conn)
    row = state(conn, tx)
    if row is None:
        return
    if row['lease_state'] in ('expired', 'quarantined', 'isolated', 'released'):
        raise Rejected('lease_expired', tx=tx)
    if row['lease_term'] is None and row['lease_generation'] is None:
        return
    for held in conn.execute('SELECT * FROM held_locks WHERE tx=?', (tx,)).fetchall():
        if not lock_valid(conn, held, now):
            raise Rejected('lease_expired', tx=tx)
    if resources:
        for resource in resources:
            held = conn.execute('SELECT * FROM held_locks WHERE tx=? AND resource=? AND mode=?',
                                (tx, resource, 'X')).fetchone()
            if held is None or not lock_valid(conn, held, now):
                raise Rejected('lease_expired', tx=tx, resource=resource)
