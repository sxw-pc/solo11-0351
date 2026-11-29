"""S/X lock compatibility, writer fairness, and transfer receipts."""
from .wire import Rejected, name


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


def blockers(conn, request):
    held = conn.execute('SELECT tx, mode FROM held_locks WHERE resource=? AND tx<>? ORDER BY tx',
                        (request['resource'], request['tx']))
    older = conn.execute("SELECT tx, mode FROM lock_requests WHERE resource=? AND sequence<? AND state='waiting' "
                         'ORDER BY sequence', (request['resource'], request['sequence']))
    return [(row['tx'], 'held') for row in held if blocks(request['mode'], row['mode'])] + [
        (row['tx'], 'queue') for row in older if blocks(request['mode'], row['mode'])
    ]


def wait_basis(conn, meter=None):
    """Queues and holders for resources with waiting requests: the compact graph basis.

    Derived from the current lock tables on every call, so grants, withdrawals and
    settlements are reflected in the next observation without a separate cache.
    """
    waiting = conn.execute("SELECT * FROM lock_requests WHERE state='waiting' "
                           'ORDER BY resource, sequence').fetchall()
    if meter is not None:
        meter.spend(checked=len(waiting))
    basis = {}
    for row in waiting:
        basis.setdefault(row['resource'], {'queue': [], 'holders': []})['queue'].append(row)
    if basis:
        marks = ', '.join('?' for _ in basis)
        holders = conn.execute(f'SELECT resource, tx, mode FROM held_locks WHERE resource IN ({marks}) '
                               'ORDER BY resource, tx', sorted(basis)).fetchall()
        if meter is not None:
            meter.spend(checked=len(holders))
        for row in holders:
            basis[row['resource']]['holders'].append((row['tx'], row['mode']))
    return basis


def transition(conn, ticket, state, cause):
    conn.execute('UPDATE lock_requests SET state=? WHERE ticket=?', (state, ticket))
    conn.execute('INSERT INTO lock_transitions(ticket, state, cause) VALUES (?, ?, ?)', (ticket, state, cause))


def grant(conn, request, cause):
    conn.execute('INSERT INTO held_locks VALUES (?, ?, ?) ON CONFLICT(resource, tx) DO UPDATE SET mode=excluded.mode',
                 (request['resource'], request['tx'], request['mode']))
    transition(conn, request['ticket'], 'granted', cause)
    return {key: request[key] for key in ('ticket', 'tx', 'resource', 'mode')}


def drain(conn, resources, cause):
    """Grant newly unblocked waiters in one sweep per resource queue.

    Equivalent to re-checking every waiter with `blockers` in sequence order, but the
    holder set and the still-waiting older counts are maintained incrementally instead
    of re-scanning the queue for every request.
    """
    newly_granted = []
    for resource in sorted(resources):
        requests = conn.execute("SELECT * FROM lock_requests WHERE resource=? AND state='waiting' ORDER BY sequence",
                                (resource,)).fetchall()
        if not requests:
            continue
        held = {row['tx']: row['mode']
                for row in conn.execute('SELECT tx, mode FROM held_locks WHERE resource=?', (resource,))}
        x_holders = sum(1 for mode in held.values() if mode == 'X')
        older_x = 0
        older_any = 0
        for request in requests:
            own = held.get(request['tx'])
            if request['mode'] == 'S':
                blocked = x_holders - (own == 'X') > 0 or older_x > 0
            else:
                blocked = len(held) - (own is not None) > 0 or older_any > 0
            if blocked:
                older_x += request['mode'] == 'X'
                older_any += 1
                continue
            newly_granted.append(grant(conn, request, cause))
            held[request['tx']] = request['mode']
            x_holders += request['mode'] == 'X'
    return newly_granted


def acquire(conn, tx, owner, resource, mode, ticket):
    transaction_row(conn, tx, name(owner))
    resource_row(conn, resource)
    name(ticket)
    if mode not in ('S', 'X'):
        raise Rejected('invalid_lock_mode')
    if conn.execute('SELECT 1 FROM lock_requests WHERE ticket=?', (ticket,)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    waiting = pending(conn, tx)
    if waiting:
        raise Rejected('transaction_already_waiting', ticket=waiting['ticket'])
    existing = conn.execute('SELECT mode FROM held_locks WHERE resource=? AND tx=?', (resource, tx)).fetchone()
    sufficient = existing and (existing['mode'] == 'X' or mode == 'S')
    sequence = conn.execute('SELECT coalesce(max(sequence),0)+1 FROM lock_requests').fetchone()[0]
    initial = 'satisfied' if sufficient else 'waiting'
    conn.execute('INSERT INTO lock_requests VALUES (?, ?, ?, ?, ?, ?)', (ticket, sequence, tx, resource, mode, initial))
    if sufficient:
        transition(conn, ticket, initial, 'existing:' + existing['mode'])
        return {'status': 'already_held', 'ticket': ticket, 'mode': existing['mode']}
    request = conn.execute('SELECT * FROM lock_requests WHERE ticket=?', (ticket,)).fetchone()
    reasons = blockers(conn, request)
    if reasons:
        transition(conn, ticket, 'waiting', 'acquire')
        return {'status': 'lock_waiting', 'ticket': ticket,
                'blockers': [{'tx': blocker, 'basis': basis} for blocker, basis in reasons]}
    return {'status': 'lock_granted', **grant(conn, request, 'acquire')}


def withdraw(conn, tx, owner, ticket):
    transaction_row(conn, tx, name(owner))
    name(ticket)
    waiting = pending(conn, tx)
    if not waiting or waiting['ticket'] != ticket:
        raise Rejected('wait_not_owned', ticket=ticket)
    transition(conn, ticket, 'withdrawn', 'withdraw:' + tx)
    return {'status': 'wait_withdrawn', 'ticket': ticket,
            'regranted': drain(conn, {waiting['resource']}, 'withdraw:' + tx)}


def release_transaction(conn, tx, cause):
    resources = {row['resource'] for row in conn.execute('SELECT resource FROM held_locks WHERE tx=?', (tx,))}
    waiting = pending(conn, tx)
    if waiting:
        resources.add(waiting['resource'])
        transition(conn, waiting['ticket'], 'cancelled', cause)
    conn.execute('DELETE FROM held_locks WHERE tx=?', (tx,))
    return drain(conn, resources, cause)
