"""S/X lock compatibility, writer fairness, predicate range protection and receipts.

Three lock domains share one wait-for protocol:

* ``resource`` locks key a plain, position-less resource (the original behaviour).
* ``position`` locks key one ``(namespace, position)`` integer slot.
* ``range`` locks key a half-open predicate interval ``[lo, hi)`` inside one
  namespace.  Their protection boundary is exactly that interval: a position
  equal to ``hi`` is not covered, so a concurrent point write at ``hi`` may
  proceed without waiting.

A range request and a point request conflict exactly when the half-open
interval contains the point and the S/X matrix conflicts.  Every positioned
insert, move and delete acquires an exclusive point lock through this module,
so an ordinary point writer can never bypass a scanner's predicate protection.
"""
from .wire import Rejected, name, number

KINDS = ('resource', 'position', 'range')
# A half-open interval is materialized as a missing-key judgement on read, so
# bound its width to keep both memory and replay cost linear and predictable.
MAX_RANGE_WIDTH = 1_000_000


def check_bounds(lo, hi):
    number(lo)
    number(hi)
    if lo >= hi:
        raise Rejected('bad_range_bounds', lo=lo, hi=hi)
    if hi - lo > MAX_RANGE_WIDTH:
        raise Rejected('range_too_wide', lo=lo, hi=hi, limit=MAX_RANGE_WIDTH)


def transaction_row(conn, tx, owner=None):
    row = conn.execute('SELECT * FROM transactions WHERE tx=?', (name(tx),)).fetchone()
    if not row or (owner is not None and row['owner'] != owner):
        raise Rejected('transaction_not_owned', tx=tx)
    if row['state'] != 'active':
        raise Rejected('transaction_terminal', tx=tx, state=row['state'])
    return row


def resource_row(conn, resource):
    row = conn.execute('SELECT * FROM resources WHERE resource=?', (name(resource),)).fetchone()
    if row is None:
        raise Rejected('unknown_resource', resource=resource)
    return row


def pending(conn, tx):
    return conn.execute("SELECT * FROM lock_requests WHERE tx=? AND state='waiting'", (tx,)).fetchone()


def blocks(left, right):
    return left == 'X' or right == 'X'


def overlaps_point(namespace, position, request):
    """True when a point lock at namespace/position shares a conflict domain."""
    if request['kind'] == 'position':
        return request['namespace'] == namespace and request['position'] == position
    if request['kind'] == 'range':
        return request['namespace'] == namespace and request['lo'] <= position < request['hi']
    return False


def overlaps_range(namespace, lo, hi, request):
    """True when a predicate [lo,hi) shares a conflict domain with a request."""
    if request['kind'] == 'range':
        return request['namespace'] == namespace and lo < request['hi'] and request['lo'] < hi
    if request['kind'] == 'position':
        return request['namespace'] == namespace and lo <= request['position'] < hi
    return False


def same_domain(left, right):
    if left['kind'] != right['kind']:
        if left['kind'] == 'resource' or right['kind'] == 'resource':
            return False
        if left['kind'] == 'position':
            return overlaps_point(left['namespace'], left['position'], right)
        return overlaps_range(left['namespace'], left['lo'], left['hi'], right)
    if left['kind'] == 'resource':
        return left['resource'] == right['resource']
    if left['kind'] == 'position':
        return left['namespace'] == right['namespace'] and left['position'] == right['position']
    return (left['namespace'] == right['namespace']
            and left['lo'] < right['hi'] and right['lo'] < left['hi'])


def held_match(conn, request):
    kind = request['kind']
    if kind == 'resource':
        return conn.execute('SELECT resource AS key, tx, mode FROM held_locks '
                            "WHERE resource=? AND tx<>? ORDER BY tx",
                            (request['resource'], request['tx'])).fetchall()
    if kind == 'position':
        rows = conn.execute('SELECT tx, mode FROM position_holds WHERE namespace=? AND position=? AND tx<>?',
                            (request['namespace'], request['position'], request['tx'])).fetchall()
        rows += conn.execute('SELECT tx, mode FROM range_holds WHERE namespace=? AND lo<=? AND hi>? AND tx<>?',
                             (request['namespace'], request['position'], request['position'],
                              request['tx'])).fetchall()
    else:
        rows = conn.execute('SELECT tx, mode FROM range_holds '
                            'WHERE namespace=? AND lo<? AND hi>? AND tx<>?',
                            (request['namespace'], request['hi'], request['lo'], request['tx'])).fetchall()
        rows += conn.execute('SELECT tx, mode FROM position_holds '
                             'WHERE namespace=? AND position>=? AND position<? AND tx<>?',
                             (request['namespace'], request['lo'], request['hi'], request['tx'])).fetchall()
    return sorted(rows, key=lambda row: (row['tx'], row['mode']))


def held_mode(conn, request):
    """The lock the requesting transaction already holds on the exact domain."""
    kind, tx = request['kind'], request['tx']
    if kind == 'resource':
        row = conn.execute('SELECT mode FROM held_locks WHERE resource=? AND tx=?',
                           (request['resource'], tx)).fetchone()
    elif kind == 'position':
        row = conn.execute('SELECT mode FROM position_holds WHERE tx=? AND namespace=? AND position=?',
                           (tx, request['namespace'], request['position'])).fetchone()
        if row is None:
            row = conn.execute('SELECT mode FROM range_holds WHERE tx=? AND namespace=? AND lo<=? AND hi>?',
                               (tx, request['namespace'], request['position'], request['position'])).fetchone()
    else:
        row = conn.execute('SELECT mode FROM range_holds WHERE tx=? AND namespace=? AND lo=? AND hi=?',
                           (tx, request['namespace'], request['lo'], request['hi'])).fetchone()
    return row['mode'] if row is not None else None


def already_satisfied(conn, request):
    """Whether a request is redundant without queuing.

    An exact-domain S or X hold always satisfies a same-mode or weaker request.
    A range S that merely covers a point request only satisfies another S read;
    an exclusive point request under that cover is an upgrade and must queue
    while the shared protection stays held.
    """
    kind, tx, mode = request['kind'], request['tx'], request['mode']
    if kind == 'resource':
        row = conn.execute('SELECT mode FROM held_locks WHERE resource=? AND tx=?',
                           (request['resource'], tx)).fetchone()
    elif kind == 'position':
        row = conn.execute('SELECT mode FROM position_holds WHERE tx=? AND namespace=? AND position=?',
                           (tx, request['namespace'], request['position'])).fetchone()
    else:
        row = conn.execute('SELECT mode FROM range_holds WHERE tx=? AND namespace=? AND lo=? AND hi=?',
                           (tx, request['namespace'], request['lo'], request['hi'])).fetchone()
    if row is not None:
        return row['mode'] == 'X' or mode == 'S'
    if kind == 'position' and mode == 'S':
        cover = conn.execute('SELECT 1 FROM range_holds WHERE tx=? AND namespace=? AND lo<=? AND hi>?',
                             (tx, request['namespace'], request['position'], request['position'])).fetchone()
        return cover is not None
    return False


def blockers(conn, request):
    held = [(row['tx'], 'held') for row in held_match(conn, request)
            if blocks(request['mode'], row['mode'])]
    older = conn.execute("SELECT * FROM lock_requests WHERE sequence<? AND state='waiting' ORDER BY sequence",
                         (request['sequence'],)).fetchall()
    queued = [(row['tx'], 'queue') for row in older
              if blocks(request['mode'], row['mode']) and same_domain(request, row)]
    return held + queued


def transition(conn, ticket, state, cause):
    conn.execute('UPDATE lock_requests SET state=? WHERE ticket=?', (state, ticket))
    conn.execute('INSERT INTO lock_transitions(ticket, state, cause) VALUES (?, ?, ?)', (ticket, state, cause))


def receipt(request):
    base = {key: request[key] for key in ('ticket', 'tx', 'mode')}
    if request['kind'] == 'resource':
        return {**base, 'resource': request['resource']}
    if request['kind'] == 'position':
        return {**base, 'namespace': request['namespace'], 'position': request['position']}
    return {**base, 'namespace': request['namespace'], 'lo': request['lo'], 'hi': request['hi']}


def grant(conn, request, cause):
    kind, tx, mode = request['kind'], request['tx'], request['mode']
    if kind == 'resource':
        conn.execute('INSERT INTO held_locks VALUES (?, ?, ?) ON CONFLICT(resource, tx) DO UPDATE SET mode=excluded.mode',
                     (request['resource'], tx, mode))
    elif kind == 'position':
        conn.execute('INSERT INTO position_holds VALUES (?, ?, ?, ?) '
                     'ON CONFLICT(tx, namespace, position) DO UPDATE SET mode=excluded.mode',
                     (tx, request['namespace'], request['position'], mode))
    else:
        conn.execute('INSERT INTO range_holds VALUES (?, ?, ?, ?, ?) '
                     'ON CONFLICT(tx, namespace, lo, hi) DO UPDATE SET mode=excluded.mode',
                     (tx, request['namespace'], request['lo'], request['hi'], mode))
    transition(conn, request['ticket'], 'granted', cause)
    return receipt(request)


def drain(conn, cause):
    """Reconsider every outstanding wait in global queue order.

    Granting one ticket can only remove blockers, so a single pass converges.
    Tickets on unrelated domains keep their relative order and simply skip.
    """
    newly_granted = []
    waiting = conn.execute("SELECT * FROM lock_requests WHERE state='waiting' ORDER BY sequence").fetchall()
    for request in waiting:
        if not blockers(conn, request):
            newly_granted.append(grant(conn, request, cause))
    return newly_granted


def next_sequence(conn):
    return conn.execute('SELECT coalesce(max(sequence),0)+1 FROM lock_requests').fetchone()[0]


def validate_mode(mode):
    if mode not in ('S', 'X'):
        raise Rejected('invalid_lock_mode')


def register_request(conn, tx, mode, kind, *, resource=None, namespace=None, position=None, lo=None, hi=None,
                     ticket=None):
    name(ticket)
    validate_mode(mode)
    if conn.execute('SELECT 1 FROM lock_requests WHERE ticket=?', (ticket,)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    waiting = pending(conn, tx)
    if waiting:
        raise Rejected('transaction_already_waiting', ticket=waiting['ticket'])
    sequence = next_sequence(conn)
    conn.execute('INSERT INTO lock_requests VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                 (ticket, sequence, tx, kind, resource, namespace, position, lo, hi, mode, 'waiting'))
    request = conn.execute('SELECT * FROM lock_requests WHERE ticket=?', (ticket,)).fetchone()
    if already_satisfied(conn, request):
        existing = held_mode(conn, request) or mode
        transition(conn, ticket, 'satisfied', 'existing:' + existing)
        return {'status': 'already_held', 'ticket': ticket, 'mode': existing}
    reasons = blockers(conn, request)
    if reasons:
        transition(conn, ticket, 'waiting', 'acquire')
        return {'status': 'lock_waiting', 'ticket': ticket,
                'blockers': [{'tx': blocker, 'basis': basis} for blocker, basis in reasons]}
    return {'status': 'lock_granted', **grant(conn, request, 'acquire')}


def acquire(conn, tx, owner, resource, mode, ticket):
    transaction_row(conn, tx, name(owner))
    resource_row(conn, resource)
    return register_request(conn, tx, mode, 'resource', resource=resource, ticket=ticket)


def acquire_position(conn, tx, owner, namespace, position, mode, ticket):
    transaction_row(conn, tx, name(owner))
    name(namespace)
    number(position)
    return register_request(conn, tx, mode, 'position', namespace=namespace, position=position, ticket=ticket)


def acquire_range(conn, tx, owner, namespace, lo, hi, mode, ticket):
    transaction_row(conn, tx, name(owner))
    name(namespace)
    check_bounds(lo, hi)
    return register_request(conn, tx, mode, 'range', namespace=namespace, lo=lo, hi=hi, ticket=ticket)


def withdraw(conn, tx, owner, ticket):
    transaction_row(conn, tx, name(owner))
    name(ticket)
    waiting = pending(conn, tx)
    if not waiting or waiting['ticket'] != ticket:
        raise Rejected('wait_not_owned', ticket=ticket)
    transition(conn, ticket, 'withdrawn', 'withdraw:' + tx)
    return {'status': 'wait_withdrawn', 'ticket': ticket,
            'regranted': drain(conn, 'withdraw:' + tx)}


def release_transaction(conn, tx, cause):
    waiting = pending(conn, tx)
    if waiting:
        transition(conn, waiting['ticket'], 'cancelled', cause)
    conn.execute('DELETE FROM held_locks WHERE tx=?', (tx,))
    conn.execute('DELETE FROM position_holds WHERE tx=?', (tx,))
    conn.execute('DELETE FROM range_holds WHERE tx=?', (tx,))
    return drain(conn, cause)
