"""S/X lock compatibility, writer fairness, joint tickets, and transfer receipts."""
from .wire import Rejected, encode, fingerprint, name

MODES = ('S', 'X')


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
    """The older single-resource wait a client may own; joint members never hide behind it."""
    return conn.execute("SELECT * FROM lock_requests WHERE tx=? AND state='waiting' AND joint IS NULL",
                        (tx,)).fetchone()


def joint_pending(conn, tx):
    return conn.execute("SELECT * FROM joint_tickets WHERE tx=? AND state='waiting'", (tx,)).fetchone()


def blocks(left, right):
    return left == 'X' or right == 'X'


def blockers(conn, request):
    held = conn.execute('SELECT tx, mode FROM held_locks WHERE resource=? AND tx<>? ORDER BY tx',
                        (request['resource'], request['tx']))
    older = conn.execute("SELECT tx, mode FROM lock_requests WHERE resource=? AND sequence<? AND state='waiting' "
                         'AND (joint IS NULL OR ? IS NULL OR joint<>?) ORDER BY sequence',
                         (request['resource'], request['sequence'], request['joint'], request['joint']))
    return [(row['tx'], 'held') for row in held if blocks(request['mode'], row['mode'])] + [
        (row['tx'], 'queue') for row in older if blocks(request['mode'], row['mode'])
    ]


def transition(conn, ticket, state, cause):
    conn.execute('UPDATE lock_requests SET state=? WHERE ticket=?', (state, ticket))
    conn.execute('INSERT INTO lock_transitions(ticket, state, cause) VALUES (?, ?, ?)', (ticket, state, cause))


def hold(conn, tx, resource, mode):
    conn.execute('INSERT INTO held_locks VALUES (?, ?, ?) ON CONFLICT(resource, tx) DO UPDATE SET mode=excluded.mode',
                 (resource, tx, mode))


def grant(conn, request, cause):
    hold(conn, request['tx'], request['resource'], request['mode'])
    transition(conn, request['ticket'], 'granted', cause)
    return {key: request[key] for key in ('ticket', 'tx', 'resource', 'mode')}


def members(conn, joint):
    return [dict(row) for row in conn.execute(
        'SELECT resource, mode, ticket FROM joint_members WHERE joint=? ORDER BY resource', (joint,))]


def receipt(row, group):
    return {'joint': row['joint'], 'ticket': row['joint'], 'identity': row['identity'],
            'members': group, 'resources': [member['resource'] for member in group],
            'modes': {member['resource']: member['mode'] for member in group}}


def held_mode(conn, tx, resource):
    row = conn.execute('SELECT mode FROM held_locks WHERE resource=? AND tx=?', (resource, tx)).fetchone()
    return row['mode'] if row else None


def held_before(conn, tx):
    return {row['resource'] for row in conn.execute('SELECT resource FROM held_locks WHERE tx=?', (tx,))}


def missing(conn, joint, group):
    """Members whose target holding is absent or whose queue position is not yet clear."""
    outcome = []
    for member in group:
        current = held_mode(conn, joint['tx'], member['resource'])
        if current == 'X' or current == member['mode']:
            continue
        others = conn.execute('SELECT tx, mode FROM held_locks WHERE resource=? AND tx<>?',
                              (member['resource'], joint['tx']))
        if any(blocks(member['mode'], row['mode']) for row in others):
            outcome.append(member)
            continue
        request = conn.execute('SELECT * FROM lock_requests WHERE ticket=?', (member['ticket'],)).fetchone()
        if request['state'] != 'waiting':
            outcome.append(member)
            continue
        if any(basis == 'queue' or (basis == 'held' and tx != joint['tx'])
               for tx, basis in blockers(conn, request)):
            outcome.append(member)
    return outcome


def obstacles(conn, joint, group, blocked):
    reasons = []
    for member in blocked:
        request = conn.execute('SELECT * FROM lock_requests WHERE ticket=?', (member['ticket'],)).fetchone()
        for blocker, basis in blockers(conn, request):
            if basis == 'queue' or (basis == 'held' and blocker != joint['tx']):
                reasons.append({'resource': member['resource'], 'tx': blocker, 'basis': basis})
    return reasons


def evaluate(conn, joint, group, cause):
    """Deliver the whole joint set or none of it; prior holdings and queue slots stay untouched."""
    blocked = missing(conn, joint, group)
    if blocked:
        return {'status': 'joint_waiting', **receipt(joint, group),
                'blockers': obstacles(conn, joint, group, blocked), 'delivered': []}
    changed = False
    for member in group:
        current = held_mode(conn, joint['tx'], member['resource'])
        # A joint request only strengthens holdings; an existing X is never lowered to a requested S.
        if current != 'X' and current != member['mode']:
            hold(conn, joint['tx'], member['resource'], member['mode'])
            changed = True
        transition(conn, member['ticket'], 'granted', cause)
    state = 'granted' if changed else 'satisfied'
    conn.execute('UPDATE joint_tickets SET state=? WHERE joint=?', (state, joint['joint']))
    return {'status': 'joint_' + state, **receipt(joint, group),
            'delivered': [member['resource'] for member in group]}


def recheck(conn, ticket, cause, granted):
    joint = conn.execute("SELECT * FROM joint_tickets WHERE joint=? AND state='waiting'", (ticket,)).fetchone()
    if joint is None:
        return
    group = members(conn, ticket)
    outcome = evaluate(conn, joint, group, cause)
    if outcome['status'] in ('joint_granted', 'joint_satisfied'):
        granted.append(outcome)


def drain(conn, resources, cause):
    newly_granted = []
    seen = set()
    # A joint ticket's members share one queue position, so a single-resource successor must never
    # slip past a joint ticket it would itself block. Adjudicate whole tickets first, then queues.
    for resource in sorted(resources):
        tickets = conn.execute("SELECT DISTINCT joint FROM lock_requests WHERE resource=? AND state='waiting' "
                               'AND joint IS NOT NULL ORDER BY sequence', (resource,)).fetchall()
        for row in tickets:
            if row['joint'] not in seen:
                seen.add(row['joint'])
                recheck(conn, row['joint'], cause, newly_granted)
    for resource in sorted(resources):
        requests = conn.execute("SELECT * FROM lock_requests WHERE resource=? AND state='waiting' AND joint IS NULL "
                                'ORDER BY sequence', (resource,)).fetchall()
        for request in requests:
            if not blockers(conn, request):
                newly_granted.append(grant(conn, request, cause))
    return newly_granted


def acquire(conn, tx, owner, resource, mode, ticket):
    transaction_row(conn, tx, name(owner))
    resource_row(conn, resource)
    name(ticket)
    if mode not in MODES:
        raise Rejected('invalid_lock_mode')
    if conn.execute('SELECT 1 FROM lock_requests WHERE ticket=?', (ticket,)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    if conn.execute('SELECT 1 FROM joint_tickets WHERE joint=?', (ticket,)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    if joint_pending(conn, tx):
        raise Rejected('transaction_already_waiting', joint=joint_pending(conn, tx)['joint'])
    waiting = pending(conn, tx)
    if waiting:
        raise Rejected('transaction_already_waiting', ticket=waiting['ticket'])
    existing = conn.execute('SELECT mode FROM held_locks WHERE resource=? AND tx=?', (resource, tx)).fetchone()
    sufficient = existing and (existing['mode'] == 'X' or mode == 'S')
    sequence = conn.execute('SELECT coalesce(max(sequence),0)+1 FROM lock_requests').fetchone()[0]
    initial = 'satisfied' if sufficient else 'waiting'
    conn.execute('INSERT INTO lock_requests VALUES (?, ?, ?, ?, ?, ?, NULL)',
                 (ticket, sequence, tx, resource, mode, initial))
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


def joint_acquire(conn, tx, owner, ticket, request):
    """Register one whole joint ticket with a stable identity and one queue position per member."""
    transaction_row(conn, tx, name(owner))
    name(ticket)
    if not isinstance(request, list) or not 2 <= len(request) <= 64:
        raise Rejected('invalid_joint_request', ticket=ticket)
    wanted = []
    for entry in request:
        if not isinstance(entry, dict) or set(entry) != {'resource', 'mode'}:
            raise Rejected('invalid_joint_member', ticket=ticket)
        resource = name(entry['resource'])
        resource_row(conn, resource)
        if entry['mode'] not in MODES:
            raise Rejected('invalid_lock_mode', resource=resource)
        wanted.append({'resource': resource, 'mode': entry['mode']})
    if len({member['resource'] for member in wanted}) != len(wanted):
        raise Rejected('duplicate_member')
    wanted.sort(key=lambda member: member['resource'])
    identity = fingerprint({'tx': tx, 'members': wanted})
    saved = conn.execute('SELECT * FROM joint_tickets WHERE joint=?', (ticket,)).fetchone()
    if saved is not None:
        # A resend of the same ticket replays its receipt and never allocates another position.
        if saved['identity'] != identity:
            raise Rejected('request_identity_conflict', ticket=ticket)
        group = members(conn, saved['joint'])
        delivered = [member['resource'] for member in group] if saved['state'] in ('granted', 'satisfied') else []
        return {'status': 'joint_' + saved['state'], **receipt(saved, group),
                'blockers': [], 'delivered': delivered}
    claimed = conn.execute("SELECT * FROM joint_tickets WHERE tx=? AND identity=? AND state IN "
                           "('waiting', 'granted', 'satisfied')", (tx, identity)).fetchone()
    if claimed is not None:
        # The fixed set identity is live under another ticket: it cannot claim a second position.
        raise Rejected('joint_already_used', ticket=claimed['joint'])
    if conn.execute('SELECT 1 FROM joint_tickets WHERE joint=?', (ticket,)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    if conn.execute('SELECT 1 FROM lock_requests WHERE ticket=?', (ticket,)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    if conn.execute("SELECT 1 FROM lock_requests WHERE ticket LIKE ? ESCAPE '\\'",
                    (ticket.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_') + '.%',)).fetchone():
        raise Rejected('ticket_already_used', ticket=ticket)
    abandoned = pending(conn, tx)
    if abandoned:
        raise Rejected('transaction_already_waiting', ticket=abandoned['ticket'])
    earlier = joint_pending(conn, tx)
    if earlier:
        raise Rejected('transaction_already_waiting', joint=earlier['joint'])
    sequence = conn.execute('SELECT coalesce(max(sequence),0)+1 FROM lock_requests').fetchone()[0]
    conn.execute('INSERT INTO joint_tickets VALUES (?, ?, ?, ?, ?, ?)',
                 (ticket, conn.execute('SELECT coalesce(max(sequence),0)+1 FROM joint_tickets').fetchone()[0],
                  tx, identity, encode(wanted), 'waiting'))
    for offset, member in enumerate(wanted):
        member_ticket = ticket + '.' + member['resource']
        satisfiable = held_mode(conn, tx, member['resource']) in ('X', member['mode'])
        conn.execute('INSERT INTO lock_requests VALUES (?, ?, ?, ?, ?, ?, ?)',
                     (member_ticket, sequence + offset, tx, member['resource'], member['mode'],
                      'satisfied' if satisfiable else 'waiting', ticket))
        conn.execute('INSERT INTO joint_members VALUES (?, ?, ?, ?)',
                     (ticket, member['resource'], member['mode'], member_ticket))
        transition(conn, member_ticket, 'satisfied' if satisfiable else 'waiting', 'joint_acquire')
    return evaluate(conn, conn.execute('SELECT * FROM joint_tickets WHERE joint=?', (ticket,)).fetchone(),
                    members(conn, ticket), 'joint_acquire')


def joint_status(conn, tx, owner, ticket=None):
    transaction_row(conn, tx, name(owner))
    if ticket is None:
        joint = conn.execute('SELECT * FROM joint_tickets WHERE tx=? ORDER BY sequence DESC LIMIT 1',
                             (tx,)).fetchone()
    else:
        joint = conn.execute('SELECT * FROM joint_tickets WHERE tx=? AND joint=?',
                             (tx, name(ticket))).fetchone()
    if joint is None:
        raise Rejected('unknown_joint_ticket', ticket=ticket)
    group = members(conn, joint['joint'])
    if joint['state'] == 'waiting':
        blocked = missing(conn, joint, group)
        return {'status': 'joint_waiting', **receipt(joint, group),
                'blockers': obstacles(conn, joint, group, blocked), 'delivered': []}
    delivered = [] if joint['state'] not in ('granted', 'satisfied') else [member['resource'] for member in group]
    return {'status': 'joint_' + joint['state'], **receipt(joint, group),
            'blockers': [], 'delivered': delivered}


def joint_withdraw(conn, tx, owner, ticket):
    transaction_row(conn, tx, name(owner))
    joint = conn.execute("SELECT * FROM joint_tickets WHERE joint=? AND tx=? AND state='waiting'",
                         (name(ticket), tx)).fetchone()
    if joint is None:
        raise Rejected('wait_not_owned', ticket=ticket)
    group = members(conn, joint['joint'])
    conn.execute("UPDATE joint_tickets SET state='withdrawn' WHERE joint=?", (joint['joint'],))
    for member in group:
        request = conn.execute('SELECT state FROM lock_requests WHERE ticket=?', (member['ticket'],)).fetchone()
        if request['state'] == 'waiting':
            transition(conn, member['ticket'], 'withdrawn', 'joint_withdraw:' + tx)
    # Only this request leaves the queues; locks held before it are never released.
    return {'status': 'joint_withdrawn', 'ticket': joint['joint'], 'identity': joint['identity'],
            'prior_locks_kept': sorted(resource for resource in held_before(conn, tx)
                                       if any(member['resource'] == resource for member in group)),
            'regranted': drain(conn, {member['resource'] for member in group}, 'joint_withdraw:' + tx)}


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
    for row in conn.execute("SELECT * FROM lock_requests WHERE tx=? AND state='waiting'", (tx,)).fetchall():
        resources.add(row['resource'])
        transition(conn, row['ticket'], 'cancelled', cause)
    conn.execute("UPDATE joint_tickets SET state='cancelled' WHERE tx=? AND state='waiting'", (tx,))
    conn.execute('DELETE FROM held_locks WHERE tx=?', (tx,))
    return drain(conn, resources, cause)
