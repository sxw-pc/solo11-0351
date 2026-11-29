"""S/X lock compatibility, writer fairness, transfer receipts and lease fencing."""
import json

from . import lease
from .wire import Rejected, encode, name, number


def transaction_row(conn, tx, owner=None):
    row = conn.execute('SELECT * FROM transactions WHERE tx=?', (name(tx),)).fetchone()
    if not row or (owner is not None and row['owner'] != owner):
        raise Rejected('transaction_not_owned', tx=tx)
    if row['state'] != 'active':
        raise Rejected('transaction_terminal', tx=tx, state=row['state'])
    if row['lease_state'] in ('expired', 'quarantined', 'isolated'):
        raise Rejected('lease_expired', tx=tx)
    # A spent deadline fences the holder even before an expiry event runs.
    if lease.is_expired(conn, tx):
        raise Rejected('lease_expired', tx=tx)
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
    isolated = conn.execute("SELECT tx, mode FROM lock_isolations WHERE resource=? AND state='isolated' "
                            'ORDER BY tx', (request['resource'],))
    # An expired holder is fenced out of writing but keeps blocking the queue
    # until an explicit disposition releases or confirms the lock.
    return [(row['tx'], 'held') for row in held if blocks(request['mode'], row['mode'])] + [
        (row['tx'], 'queue') for row in older if blocks(request['mode'], row['mode'])
    ] + [(row['tx'], 'isolated') for row in isolated if blocks(request['mode'], row['mode'])]


def transition(conn, ticket, state, cause):
    conn.execute('UPDATE lock_requests SET state=? WHERE ticket=?', (state, ticket))
    conn.execute('INSERT INTO lock_transitions(ticket, state, cause) VALUES (?, ?, ?)', (ticket, state, cause))


def grant(conn, request, cause, now=None):
    now = lease.clock(conn) if now is None else now
    term = request['lease_term']
    row = conn.execute('SELECT lease_generation FROM transactions WHERE tx=?', (request['tx'],)).fetchone()
    settled = row['lease_generation'] if row else None
    generation = settled if settled is not None else (1 if term is not None else None)
    if term is not None and settled is None:
        conn.execute('UPDATE transactions SET lease_generation=1 WHERE tx=?', (request['tx'],))
        conn.execute("UPDATE transactions SET lease_state='leased' WHERE tx=?", (request['tx'],))
    deadline = now + term if term is not None else None
    conn.execute('INSERT INTO held_locks VALUES (?, ?, ?, ?, ?, ?) '
                 'ON CONFLICT(resource, tx) DO UPDATE SET mode=excluded.mode, lease_term=excluded.lease_term, '
                 'lease_deadline=excluded.lease_deadline, lease_generation=excluded.lease_generation',
                 (request['resource'], request['tx'], request['mode'], term, deadline, generation))
    transition(conn, request['ticket'], 'granted', cause)
    return {key: request[key] for key in ('ticket', 'tx', 'resource', 'mode')}


def drain(conn, resources, cause):
    newly_granted = []
    now = lease.clock(conn)
    for resource in sorted(resources):
        requests = conn.execute("SELECT * FROM lock_requests WHERE resource=? AND state='waiting' ORDER BY sequence",
                                (resource,)).fetchall()
        for request in requests:
            if lease.drainable(conn, request['tx']) and not blockers(conn, request):
                newly_granted.append(grant(conn, request, cause, now))
    return newly_granted


def acquire(conn, tx, owner, resource, mode, ticket, lease_term=None):
    # Waiting does not consume a lease: a genuinely expired holder may still
    # enqueue, but drain() will never hand it a lock until it is renewed.
    row = transaction_row(conn, tx, name(owner))
    resource_row(conn, resource)
    name(ticket)
    if mode not in ('S', 'X'):
        raise Rejected('invalid_lock_mode')
    if lease_term is not None:
        number(lease_term, 1)
    term = lease_term if lease_term is not None else row['lease_term']
    if conn.execute('SELECT 1 FROM lock_requests WHERE ticket=?', (ticket,)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    waiting = pending(conn, tx)
    if waiting:
        raise Rejected('transaction_already_waiting', ticket=waiting['ticket'])
    existing = conn.execute('SELECT mode FROM held_locks WHERE resource=? AND tx=?', (resource, tx)).fetchone()
    sufficient = existing and (existing['mode'] == 'X' or mode == 'S')
    sequence = conn.execute('SELECT coalesce(max(sequence),0)+1 FROM lock_requests').fetchone()[0]
    initial = 'satisfied' if sufficient else 'waiting'
    conn.execute('INSERT INTO lock_requests VALUES (?, ?, ?, ?, ?, ?, ?)',
                 (ticket, sequence, tx, resource, mode, initial, term))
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


def leased_holds(conn, tx):
    return conn.execute('SELECT * FROM held_locks WHERE tx=? AND lease_term IS NOT NULL ORDER BY resource',
                        (tx,)).fetchall()


def renew(conn, tx, owner, term=None):
    """Extend live leases to a fresh deadline under a new generation.

    Refused once any deadline has been reached or the generation has been
    spent, so a heartbeat can never revive a transaction that expired.
    """
    row = transaction_row(conn, tx, name(owner))
    if term is not None:
        number(term, 1)
    now = lease.clock(conn)
    # One spent lease poisons the whole heartbeat: the remaining locks may not
    # be extended under a still-intact guarantee after a partial expiry.
    if lease.is_expired(conn, tx, now):
        raise Rejected('lease_expired', tx=tx)
    holds = leased_holds(conn, tx)
    if not holds:
        raise Rejected('no_leased_locks', tx=tx)
    for held in holds:
        if held['lease_deadline'] is None or held['lease_deadline'] <= now:
            raise Rejected('lease_expired', tx=tx, resource=held['resource'])
        if lease.generation_spent(conn, tx, held['lease_generation']):
            raise Rejected('lease_expired', tx=tx, resource=held['resource'])
    generation = (row['lease_generation'] or 0) + 1
    conn.execute('UPDATE transactions SET lease_generation=? WHERE tx=?', (generation, tx))
    deadline = None
    for held in holds:
        renewed = term if term is not None else held['lease_term']
        deadline = now + renewed
        conn.execute('UPDATE held_locks SET lease_term=?, lease_deadline=?, lease_generation=? '
                     'WHERE resource=? AND tx=?', (renewed, deadline, generation, held['resource'], tx))
    return {'status': 'lease_renewed', 'tx': tx, 'generation': generation, 'deadline': deadline,
            'resources': [held['resource'] for held in holds]}


def release_transaction(conn, tx, cause):
    resources = {row['resource'] for row in conn.execute('SELECT resource FROM held_locks WHERE tx=?', (tx,))}
    resources |= {row['resource'] for row in
                  conn.execute("SELECT resource FROM lock_isolations WHERE tx=? AND state='isolated'", (tx,))}
    waiting = pending(conn, tx)
    if waiting:
        resources.add(waiting['resource'])
        transition(conn, waiting['ticket'], 'cancelled', cause)
    conn.execute('DELETE FROM held_locks WHERE tx=?', (tx,))
    conn.execute("DELETE FROM lock_isolations WHERE tx=? AND state='isolated'", (tx,))
    return drain(conn, resources, cause)


def _archive(conn, event, tx, disposition, next_disposition, principal, resume,
             released, regranted, acknowledged=0):
    conn.execute('INSERT INTO lease_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) '
                 'ON CONFLICT(event) DO UPDATE SET next_disposition=excluded.next_disposition, '
                 'acknowledged=excluded.acknowledged, released=excluded.released, regranted=excluded.regranted',
                 (event, tx, disposition, next_disposition, principal, 1 if resume else 0,
                  acknowledged, encode(sorted(released)), encode(regranted)))


def _isolate(conn, tx, hold, event):
    """Remove one held lock and re-admit it as an isolated queue blocker."""
    conn.execute('DELETE FROM held_locks WHERE resource=? AND tx=?', (hold['resource'], tx))
    conn.execute('INSERT INTO lock_isolations VALUES (?, ?, ?, ?, ?, ?, ?) '
                 'ON CONFLICT(key) DO UPDATE SET generation=excluded.generation, event=excluded.event, '
                 "state='isolated'",
                 (f'{tx}@{hold["resource"]}', tx, hold['resource'], hold['mode'],
                  hold['lease_generation'] or 1, event, 'isolated'))


def reap(conn, tx, event, principal, disposition, resume=True, through=None):
    """Drive one expiry event and wake the queues it affects."""
    name(event)
    name(principal)
    if disposition not in ('rollback', 'quarantine'):
        raise Rejected('invalid_disposition', disposition=disposition)
    if type(resume) is not bool:
        raise Rejected('invalid_resume_flag')
    if conn.execute('SELECT 1 FROM lease_events WHERE event=?', (event,)).fetchone():
        raise Rejected('lease_event_exists', event=event)
    lease.require(conn, principal, 'advance', 'unauthorized_expiry')
    now = lease.advance(conn, lease.clock(conn) if through is None else number(through))
    row = lease.state(conn, tx)
    if row is None:
        raise Rejected('unknown_transaction', tx=tx)
    if row['state'] != 'active':
        raise Rejected('transaction_terminal', tx=tx, state=row['state'])
    if row['lease_state'] in ('quarantined', 'isolated'):
        raise Rejected('lease_quarantined', tx=tx)
    if not lease.is_expired(conn, tx, now):
        raise Rejected('lease_not_expired', tx=tx, now=now)
    holds = conn.execute('SELECT * FROM held_locks WHERE tx=? ORDER BY resource', (tx,)).fetchall()
    waiting = pending(conn, tx)
    # An expiry event forfeits every lock of the generation, expired or not:
    # a partially expiring transaction must never keep the rest of its intents
    # under an intact two-phase guarantee.
    resources = sorted({hold['resource'] for hold in holds} | ({waiting['resource']} if waiting else set()))
    if waiting:
        transition(conn, waiting['ticket'], 'cancelled', 'lease:' + tx)
    if disposition == 'rollback':
        staged = sorted({entry['resource'] for entry in conn.execute(
            "SELECT resource FROM write_intents WHERE tx=? AND state='staged'", (tx,))})
        released = resources + [resource for resource in staged if resource not in resources]
        conn.execute('DELETE FROM held_locks WHERE tx=?', (tx,))
        conn.execute("UPDATE write_intents SET state='discarded' WHERE tx=? AND state='staged'", (tx,))
        conn.execute("UPDATE transactions SET state='aborted', lease_state='expired' WHERE tx=?", (tx,))
        regranted = drain(conn, set(resources), 'lease:' + tx)
        _archive(conn, event, tx, 'expired', 'rollback', principal, resume, released, regranted)
        return {'status': 'lease_expired', 'event': event, 'tx': tx, 'disposition': 'rollback',
                'released': released, 'regranted': regranted}
    # quarantine: fence every lock into isolation that keeps blocking the queue.
    conn.execute("UPDATE write_intents SET state='isolated' WHERE tx=? AND state='staged'", (tx,))
    conn.execute("UPDATE transactions SET lease_state='quarantined' WHERE tx=?", (tx,))
    _archive(conn, event, tx, 'quarantined', None, principal, resume, resources, [], acknowledged=0)
    for hold in holds:
        _isolate(conn, tx, hold, event)
    # Cancelling a wait can unblock later requesters on that resource; drain it.
    regranted = drain(conn, {waiting['resource']} if waiting else set(), 'lease:' + tx)
    return {'status': 'lease_quarantined', 'event': event, 'tx': tx, 'disposition': 'quarantine',
            'isolated': sorted({hold['resource'] for hold in holds}), 'regranted': regranted}


def confirm(conn, event, principal):
    """Explicit authority action that lifts a quarantine exactly once."""
    name(event)
    name(principal)
    lease.require(conn, principal, 'confirm', 'unauthorized_confirm')
    row = conn.execute('SELECT * FROM lease_events WHERE event=?', (event,)).fetchone()
    if row is None:
        raise Rejected('unknown_lease_event', event=event)
    if row['acknowledged']:
        raise Rejected('lease_already_confirmed', event=event)
    if row['disposition'] != 'quarantined':
        raise Rejected('lease_not_quarantined', event=event)
    tx = row['tx']
    if conn.execute("SELECT 1 FROM lock_isolations WHERE event=? AND state='isolated'",
                    (event,)).fetchone() is None and not json.loads(row['released']):
        raise Rejected('lease_not_quarantined', event=event)
    resources = {entry['resource'] for entry in conn.execute(
        "SELECT resource FROM lock_isolations WHERE event=? AND state='isolated'", (event,))}
    conn.execute("UPDATE lock_isolations SET state='released' WHERE event=? AND state='isolated'", (event,))
    conn.execute("UPDATE lease_events SET acknowledged=1, next_disposition='release' WHERE event=?", (event,))
    conn.execute("UPDATE write_intents SET state='discarded' WHERE tx=? AND state IN ('staged','isolated')", (tx,))
    conn.execute("UPDATE transactions SET state='aborted', lease_state='released' WHERE tx=?", (tx,))
    regranted = drain(conn, resources, 'confirm:' + event)
    return {'status': 'lease_confirmed', 'event': event, 'tx': tx,
            'released': sorted(resources), 'regranted': regranted}
