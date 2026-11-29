"""Transaction ownership, fenced write intents and terminal resource revisions."""
from . import locks
from .blocks import adapter_for, reclaim_receipt
from .wire import Rejected, fingerprint, name, number

RECLAIM_FIRST = 'reclaim_first'
RETAIN_DEBT = 'retain_debt'
BLOCK_MODES = (RECLAIM_FIRST, RETAIN_DEBT)


def content(value):
    if not isinstance(value, str) or len(value) > 4096:
        raise Rejected('invalid_resource_value')
    return value


def resource(conn, resource, value):
    name(resource)
    content(value)
    if conn.execute('SELECT 1 FROM resources WHERE resource=?', (resource,)).fetchone():
        raise Rejected('resource_exists', resource=resource)
    conn.execute('INSERT INTO resources VALUES (?, ?, 0)', (resource, value))
    return {'status': 'resource_created', 'resource': resource, 'version': 0}


def begin(conn, tx, owner, team, importance=0, guarded=False):
    name(tx)
    name(owner)
    name(team)
    number(importance)
    if type(guarded) is not bool:
        raise Rejected('invalid_guarded_flag')
    if conn.execute('SELECT 1 FROM transactions WHERE tx=?', (tx,)).fetchone():
        raise Rejected('transaction_identity_used', tx=tx)
    sequence = conn.execute('SELECT coalesce(max(admission),0)+1 FROM transactions').fetchone()[0]
    conn.execute('INSERT INTO transactions VALUES (?, ?, ?, ?, ?, ?, ?)', (tx, owner, team, importance, guarded, sequence, 'active'))
    return {'status': 'transaction_begun', 'tx': tx, 'admission': sequence}


def stage(conn, tx, owner, resource, value):
    locks.transaction_row(conn, tx, name(owner))
    locks.resource_row(conn, resource)
    content(value)
    if locks.pending(conn, tx):
        raise Rejected('transaction_waiting', tx=tx)
    holder = conn.execute("SELECT 1 FROM held_locks WHERE resource=? AND tx=? AND mode='X'", (resource, tx)).fetchone()
    if holder is None:
        raise Rejected('exclusive_lock_required', resource=resource)
    conn.execute('INSERT INTO write_intents VALUES (?, ?, ?, ?) ON CONFLICT(tx,resource) DO UPDATE SET value=excluded.value',
                 (tx, resource, value, 'staged'))
    return {'status': 'write_staged', 'tx': tx, 'resource': resource}


def block_adapter(conn):
    adapter = adapter_for(conn)
    if adapter is None:
        raise Rejected('block_adapter_not_attached')
    return adapter


def block_gateway(conn, available):
    if type(available) is not bool:
        raise Rejected('invalid_gateway_flag')
    conn.execute('INSERT INTO block_gate VALUES (1, ?) ON CONFLICT(singleton) '
                 'DO UPDATE SET available=excluded.available', (1 if available else 0,))
    return {'status': 'block_gateway_changed', 'available': available}


def gateway_available(conn):
    row = conn.execute('SELECT available FROM block_gate WHERE singleton=1').fetchone()
    return row is None or row['available'] == 1


def block_open(conn, capacity):
    adapter = block_adapter(conn)
    result = adapter.open(number(capacity))
    conn.execute('INSERT INTO block_registry VALUES (1, ?) ON CONFLICT(singleton) '
                 'DO UPDATE SET capacity=excluded.capacity', (capacity,))
    return result


def block_allocate(conn, tx, owner):
    """Bind one external block slot generation to a lock transaction."""
    locks.transaction_row(conn, tx, name(owner))
    if not gateway_available(conn):
        raise Rejected('block_gateway_unavailable', tx=tx)
    existing = conn.execute("SELECT 1 FROM block_holds WHERE tx=? AND state='held'", (tx,)).fetchone()
    if existing:
        raise Rejected('block_already_held', tx=tx)
    adapter = block_adapter(conn)
    granted = adapter.allocate(tx)
    if granted is None:
        raise Rejected('block_capacity_exhausted', tx=tx)
    hold_id = fingerprint(['block-hold', tx, granted['slot'], granted['generation']])
    conn.execute('INSERT INTO block_holds VALUES (?, ?, ?, ?, ?, ?)',
                 (hold_id, tx, granted['slot'], granted['generation'],
                  granted['alloc_receipt'], 'held'))
    return {'status': 'block_allocated', 'tx': tx, 'hold_id': hold_id,
            'slot': granted['slot'], 'generation': granted['generation'],
            'alloc_receipt': granted['alloc_receipt']}


def block_publish(conn, tx, owner, resource):
    """Declare that publishing ``resource`` is backed by this tx's block."""
    locks.transaction_row(conn, tx, name(owner))
    locks.resource_row(conn, resource)
    if locks.pending(conn, tx):
        raise Rejected('transaction_waiting', tx=tx)
    holder = conn.execute("SELECT 1 FROM held_locks WHERE resource=? AND tx=? AND mode='X'", (resource, tx)).fetchone()
    if holder is None:
        raise Rejected('exclusive_lock_required', resource=resource)
    hold = conn.execute("SELECT * FROM block_holds WHERE tx=? AND state='held'", (tx,)).fetchone()
    if hold is None:
        raise Rejected('block_hold_required', tx=tx)
    conn.execute('INSERT INTO block_publish_intents VALUES (?, ?, ?, ?) '
                 "ON CONFLICT(tx,resource) DO UPDATE SET hold_id=excluded.hold_id, state='staged'",
                 (tx, resource, hold['hold_id'], 'staged'))
    return {'status': 'block_publish_staged', 'tx': tx, 'resource': resource,
            'hold_id': hold['hold_id'], 'slot': hold['slot'], 'generation': hold['generation']}


def _debt_id(tx, slot, generation):
    return fingerprint(['block-debt', tx, slot, generation])


def _dispose_hold(conn, adapter, hold, cause):
    """Create the durable reclaim responsibility for one held block.

    Returns the reclaim outcome dict plus the debt_id.  The debt is persisted
    inside the caller's local transaction before/after the external call so the
    responsibility survives either file's loss independently.
    """
    tx, slot, generation = hold['tx'], hold['slot'], hold['generation']
    alloc_receipt = hold['alloc_receipt']
    debt_id = _debt_id(tx, slot, generation)
    outcome = adapter.reclaim(alloc_receipt)
    physical = 1 if outcome['status'] == 'physical_reclaim' else 0
    state = 'done' if outcome['status'] in ('physical_reclaim', 'already_reclaimed') else 'pending'
    conn.execute(
        'INSERT INTO block_reclaim_debts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) '
        'ON CONFLICT(debt_id) DO UPDATE SET state=excluded.state, physical=excluded.physical, '
        'reclaim_receipt=excluded.reclaim_receipt',
        (debt_id, hold['hold_id'], tx, slot, generation, alloc_receipt, state, physical,
         outcome.get('reclaim_receipt'), cause))
    conn.execute("UPDATE block_holds SET state='reclaimed' WHERE hold_id=?", (hold['hold_id'],))
    return debt_id, outcome


def settle(conn, tx, commit, cause, block_mode=RECLAIM_FIRST):
    staged = conn.execute("SELECT * FROM write_intents WHERE tx=? AND state='staged' ORDER BY resource", (tx,)).fetchall()
    block_intents = conn.execute("SELECT * FROM block_publish_intents WHERE tx=? AND state='staged'", (tx,)).fetchall()
    holds = conn.execute("SELECT * FROM block_holds WHERE tx=? AND state='held'", (tx,)).fetchall()
    published = []
    block_outcome = None
    if commit:
        # Publishing resources backed by external blocks requires the slot to
        # still belong to this transaction's original generation.
        intent_holds = {intent['hold_id'] for intent in block_intents}
        staged_resources = {intent['resource'] for intent in staged}
        for intent in block_intents:
            if intent['resource'] not in staged_resources:
                raise Rejected('block_publish_without_write', tx=tx, resource=intent['resource'])
        for hold_id in intent_holds:
            hold = conn.execute('SELECT * FROM block_holds WHERE hold_id=?', (hold_id,)).fetchone()
            if hold is None or hold['state'] != 'held':
                raise Rejected('block_publish_ineligible', tx=tx, hold_id=hold_id)
            adapter = block_adapter(conn)
            truth = adapter.inspect(hold['alloc_receipt'])
            if truth is None or truth['reclaimed']:
                raise Rejected('block_publish_ineligible', tx=tx, hold_id=hold_id)
        hold_by_id = {hold['hold_id']: hold for hold in holds}
        for intent in staged:
            resource = intent['resource']
            prior = locks.resource_row(conn, resource)
            revision = prior['version'] + 1
            conn.execute('INSERT INTO committed_writes VALUES (?, ?, ?, ?, ?)',
                         (resource, revision, tx, prior['value'], intent['value']))
            conn.execute('UPDATE resources SET value=?, version=? WHERE resource=?', (intent['value'], revision, resource))
            published.append({'resource': resource, 'version': revision, 'value': intent['value']})
        for intent in block_intents:
            hold = hold_by_id[intent['hold_id']]
            resource = intent['resource']
            revision = conn.execute('SELECT version FROM resources WHERE resource=?', (resource,)).fetchone()['version']
            receipt_value = reclaim_receipt(hold['slot'], hold['generation'], tx)
            # The block publication rides the same revision as the staged write;
            # it only records which external generation authorized the release.
            conn.execute('INSERT INTO block_publications VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                         (resource, revision, tx, hold['hold_id'], hold['slot'], hold['generation'],
                          hold['alloc_receipt'], receipt_value))
        conn.execute("UPDATE block_publish_intents SET state='consumed' WHERE tx=? AND state='staged'", (tx,))
        # Commit closes the work too: the external blocks remain the tx's until
        # physically reclaimed under the same generational contract.
        if holds:
            adapter = block_adapter(conn)
            debts = [_dispose_hold(conn, adapter, hold, cause) for hold in holds]
            block_outcome = {'debts': [debt_id for debt_id, _ in debts],
                             'reclaims': [outcome for _, outcome in debts]}
    else:
        conn.execute("UPDATE block_publish_intents SET state='discarded' WHERE tx=? AND state='staged'", (tx,))
        if holds:
            if block_mode not in BLOCK_MODES:
                raise Rejected('invalid_block_mode', mode=block_mode)
            adapter = block_adapter(conn)
            if block_mode == RECLAIM_FIRST:
                # External reclaim must succeed before the victim's locks move.
                if not gateway_available(conn):
                    raise Rejected('block_gateway_unavailable', tx=tx)
                debts = [_dispose_hold(conn, adapter, hold, cause) for hold in holds]
                state = 'committed' if commit else 'aborted'
                conn.execute('UPDATE transactions SET state=? WHERE tx=?', (state, tx))
                conn.execute("UPDATE write_intents SET state=? WHERE tx=? AND state='staged'",
                             ('applied' if commit else 'discarded', tx))
                regranted = locks.release_transaction(conn, tx, cause)
                return {'status': 'transaction_' + state, 'tx': tx, 'published': published,
                        'regranted': regranted,
                        'block': {'debts': [debt_id for debt_id, _ in debts],
                                  'reclaims': [outcome for _, outcome in debts],
                                  'locks_released': True}}
            # retain_debt: terminate write authority and release locks now, but
            # keep any still-occupied external slot as an unusable reclaim debt.
            # When the allocator is reachable the reclaim is attempted and the
            # debt is born done; when it is down the slot stays occupied behind
            # a pending debt that block_recover settles later. In neither case
            # is a lock handed to a successor while the slot is still held.
            pending = []
            for hold in holds:
                debt_id = _debt_id(hold['tx'], hold['slot'], hold['generation'])
                if not gateway_available(conn):
                    conn.execute(
                        'INSERT INTO block_reclaim_debts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) '
                        'ON CONFLICT(debt_id) DO UPDATE SET state=excluded.state',
                        (debt_id, hold['hold_id'], hold['tx'], hold['slot'], hold['generation'],
                         hold['alloc_receipt'], 'pending', 0, None, cause))
                    conn.execute("UPDATE block_holds SET state='reclaimed' WHERE hold_id=?", (hold['hold_id'],))
                else:
                    debt_id, _ = _dispose_hold(conn, adapter, hold, cause)
                pending.append(debt_id)
            block_outcome = {'debts': pending, 'locks_released': True, 'retain_debt': True}
    state = 'committed' if commit else 'aborted'
    conn.execute('UPDATE transactions SET state=? WHERE tx=?', (state, tx))
    conn.execute("UPDATE write_intents SET state=? WHERE tx=? AND state='staged'",
                 ('applied' if commit else 'discarded', tx))
    regranted = locks.release_transaction(conn, tx, cause)
    result = {'status': 'transaction_' + state, 'tx': tx, 'published': published, 'regranted': regranted}
    if block_outcome is not None:
        result['block'] = block_outcome
    return result


def finish(conn, tx, owner, commit=True, block_mode=RECLAIM_FIRST):
    locks.transaction_row(conn, tx, name(owner))
    if type(commit) is not bool:
        raise Rejected('invalid_commit_flag')
    if block_mode not in BLOCK_MODES:
        raise Rejected('invalid_block_mode', mode=block_mode)
    if commit and locks.pending(conn, tx):
        raise Rejected('transaction_waiting', tx=tx)
    return settle(conn, tx, commit, 'owner:' + tx, block_mode)


def block_recover(conn):
    """Drain every local reclaim responsibility against the external adapter.

    Three cases are reconciled under one generational contract:

    * pending debts are physically reclaimed when the allocator is reachable;
    * local holds whose original generation was reclaimed in a previous helper
      process (crash between the two files) are adopted as completed debts;
    * the result is idempotent: repeated recovery reuses recorded events and
      never frees a slot that has since been reused.
    """
    adapter = block_adapter(conn)
    available = gateway_available(conn)
    settled, blocked = [], []
    for debt in conn.execute("SELECT * FROM block_reclaim_debts WHERE state='pending' ORDER BY debt_id").fetchall():
        if not available:
            blocked.append({'debt_id': debt['debt_id'], 'reason': 'block_gateway_unavailable'})
            continue
        outcome = adapter.reclaim(debt['alloc_receipt'])
        if outcome['status'] in ('physical_reclaim', 'already_reclaimed'):
            conn.execute('UPDATE block_reclaim_debts SET state=?, physical=?, reclaim_receipt=? WHERE debt_id=?',
                         ('done', 1 if outcome['status'] == 'physical_reclaim' else 0,
                          outcome.get('reclaim_receipt'), debt['debt_id']))
            settled.append({'debt_id': debt['debt_id'], 'outcome': outcome['status']})
        else:
            blocked.append({'debt_id': debt['debt_id'], 'reason': outcome['status']})
    adopted = []
    # Orphan reconciliation is a local read of the adapter's durable truth and
    # does not need the live gateway: a reclaim committed before a crash stays
    # visible even when the service is currently unreachable.
    for hold in conn.execute("SELECT * FROM block_holds WHERE state='held' ORDER BY hold_id").fetchall():
        truth = adapter.inspect(hold['alloc_receipt'])
        if truth is None or not truth['reclaimed']:
            continue
        debt_id = _debt_id(hold['tx'], hold['slot'], hold['generation'])
        conn.execute(
            'INSERT OR IGNORE INTO block_reclaim_debts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (debt_id, hold['hold_id'], hold['tx'], hold['slot'], hold['generation'],
             hold['alloc_receipt'], 'done', 0, truth['reclaim_receipt'], 'reconcile:orphan'))
        conn.execute("UPDATE block_holds SET state='reclaimed' WHERE hold_id=?", (hold['hold_id'],))
        tx_row = conn.execute("SELECT * FROM transactions WHERE tx=?", (hold['tx'],)).fetchone()
        if tx_row is not None and tx_row['state'] == 'active':
            # The local process never got to abort this tx: finish the rollback
            # and release its locks. The external slot is already reclaimed, so
            # retain_debt just records the local side of the same debt.
            conn.execute("UPDATE block_publish_intents SET state='discarded' WHERE tx=? AND state='staged'",
                         (hold['tx'],))
            conn.execute("UPDATE transactions SET state='aborted' WHERE tx=?", (hold['tx'],))
            conn.execute("UPDATE write_intents SET state='discarded' WHERE tx=? AND state='staged'",
                         (hold['tx'],))
            locks.release_transaction(conn, hold['tx'], 'reconcile:orphan')
        adopted.append({'hold_id': hold['hold_id'], 'tx': hold['tx'],
                        'slot': hold['slot'], 'generation': hold['generation']})
    return {'status': 'block_recovered', 'settled': settled, 'adopted': adopted, 'blocked': blocked}


def block_reclaim_present(conn, alloc_receipt):
    """Re-deliver a generational reclaim receipt without local mutation.

    Late receipts and duplicate recoveries are answered with the adapter's
    authoritative truth.  A receipt whose generation no longer owns the slot is
    refused and can never release the later generation now occupying it.
    """
    name(alloc_receipt)
    if not gateway_available(conn):
        raise Rejected('block_gateway_unavailable')
    adapter = block_adapter(conn)
    outcome = adapter.reclaim(alloc_receipt)
    if outcome['status'] in ('unknown_receipt',):
        raise Rejected('unknown_block_receipt', alloc_receipt=alloc_receipt)
    return outcome
