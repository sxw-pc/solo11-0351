"""Transaction ownership, fenced write intents, positioned occupancy and revisions."""
from . import locks
from .wire import Rejected, name, number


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


# ---------------------------------------------------------------- positioned slots

def require_position_hold(conn, tx, namespace, position):
    """Admission gate shared by every positioned create, move and delete."""
    if locks.pending(conn, tx):
        raise Rejected('transaction_waiting', tx=tx)
    row = conn.execute('SELECT mode FROM position_holds WHERE tx=? AND namespace=? AND position=?',
                       (tx, namespace, position)).fetchone()
    if row is None or row['mode'] != 'X':
        raise Rejected('exclusive_position_lock_required', namespace=namespace, position=position)


def slot_state(conn, namespace, position, tx):
    return conn.execute('SELECT * FROM positions WHERE namespace=? AND position=?',
                        (namespace, position)).fetchone()


def place(conn, tx, owner, namespace, position, value):
    """Register occupancy at one integer slot inside a namespace."""
    locks.transaction_row(conn, tx, name(owner))
    name(namespace)
    number(position)
    content(value)
    require_position_hold(conn, tx, namespace, position)
    row = slot_state(conn, namespace, position, tx)
    if row is not None:
        if row['creating_tx'] == tx or (row['deleting_tx'] is None and row['creating_tx'] is None):
            raise Rejected('position_occupied', namespace=namespace, position=position)
        if row['deleting_tx'] != tx:
            raise Rejected('position_occupied', namespace=namespace, position=position)
        # Re-creating a slot the same transaction is deleting turns the delete
        # over.  Keep the prior committed value/revision as the rollback image.
        conn.execute('UPDATE positions SET value=?, deleting_tx=NULL WHERE namespace=? AND position=?',
                     (value, namespace, position))
        conn.execute("UPDATE position_intents SET op='insert', value=?, prior_value=?, state='staged' "
                     'WHERE tx=? AND namespace=? AND position=?',
                     (value, row['value'], tx, namespace, position))
        return {'status': 'position_staged', 'tx': tx, 'namespace': namespace,
                'position': position, 'op': 'insert'}
    base_version = row['version'] if row is not None else 0
    conn.execute('INSERT INTO positions(namespace, position, value, version, creating_tx, deleting_tx) '
                 'VALUES (?, ?, ?, ?, ?, NULL)',
                 (namespace, position, value, base_version, tx))
    conn.execute('INSERT INTO position_intents VALUES (?, ?, ?, ?, ?, ?, ?, NULL)',
                 (tx, namespace, position, 'insert', value, base_version, 'staged'))
    return {'status': 'position_staged', 'tx': tx, 'namespace': namespace,
            'position': position, 'op': 'insert'}


def remove_position(conn, tx, owner, namespace, position):
    """Delete occupancy at one slot; the point X lock is the only admission path."""
    locks.transaction_row(conn, tx, name(owner))
    name(namespace)
    number(position)
    require_position_hold(conn, tx, namespace, position)
    row = slot_state(conn, namespace, position, tx)
    if row is None or row['deleting_tx'] is not None:
        raise Rejected('position_not_occupied', namespace=namespace, position=position)
    if row['creating_tx'] == tx:
        # The slot never committed; the insert is simply discarded.
        conn.execute('DELETE FROM positions WHERE namespace=? AND position=?', (namespace, position))
        conn.execute("UPDATE position_intents SET op='delete', state='staged' WHERE tx=? AND namespace=? AND position=?",
                     (tx, namespace, position))
        return {'status': 'position_staged', 'tx': tx, 'namespace': namespace,
                'position': position, 'op': 'delete'}
    conn.execute('UPDATE positions SET deleting_tx=? WHERE namespace=? AND position=?',
                 (tx, namespace, position))
    conn.execute('INSERT INTO position_intents VALUES (?, ?, ?, ?, ?, ?, ?, NULL) '
                 'ON CONFLICT(tx,namespace,position) DO UPDATE SET op=excluded.op, value=excluded.value, '
                 "base_version=excluded.base_version, state='staged', prior_value=NULL",
                 (tx, namespace, position, 'delete', row['value'], row['version'], 'staged'))
    return {'status': 'position_staged', 'tx': tx, 'namespace': namespace,
            'position': position, 'op': 'delete'}


def move_position(conn, tx, owner, namespace, source, target, value):
    """Relocate occupancy from source to target inside one namespace.

    Both slots must be exclusively held by this transaction, so both edges of
    the move participate in the same point/predicate conflict protocol.
    """
    locks.transaction_row(conn, tx, name(owner))
    name(namespace)
    number(source)
    number(target)
    content(value)
    if source == target:
        raise Rejected('move_requires_distinct_positions', namespace=namespace, position=source)
    for position in (source, target):
        require_position_hold(conn, tx, namespace, position)
    origin = slot_state(conn, namespace, source, tx)
    if origin is None or origin['deleting_tx'] is not None:
        raise Rejected('position_not_occupied', namespace=namespace, position=source)
    destination = slot_state(conn, namespace, target, tx)
    if destination is not None and destination['deleting_tx'] is None:
        raise Rejected('position_occupied', namespace=namespace, position=target)
    conn.execute('UPDATE positions SET deleting_tx=? WHERE namespace=? AND position=?',
                 (tx, namespace, source))
    conn.execute('INSERT INTO position_intents VALUES (?, ?, ?, ?, ?, ?, ?, NULL) '
                 'ON CONFLICT(tx,namespace,position) DO UPDATE SET op=excluded.op, value=excluded.value, '
                 "base_version=excluded.base_version, state='staged', prior_value=NULL",
                 (tx, namespace, source, 'move_out', origin['value'], origin['version'], 'staged'))
    if destination is None:
        conn.execute('INSERT INTO positions(namespace, position, value, version, creating_tx, deleting_tx) '
                     'VALUES (?, ?, ?, ?, ?, NULL)',
                     (namespace, target, value, origin['version'], tx))
        target_prior = None
    else:
        # Landing on a slot this same transaction is deleting: carry its prior
        # committed value as the rollback pre-image on the move_in intent.
        target_prior = destination['value']
        conn.execute('UPDATE positions SET value=?, version=version+1, deleting_tx=NULL WHERE namespace=? AND position=?',
                     (value, namespace, target))
    conn.execute('INSERT INTO position_intents VALUES (?, ?, ?, ?, ?, ?, ?, ?) '
                 'ON CONFLICT(tx,namespace,position) DO UPDATE SET op=excluded.op, value=excluded.value, '
                 "base_version=excluded.base_version, state='staged', prior_value=excluded.prior_value",
                 (tx, namespace, target, 'move_in', value, destination['version'] if destination is not None
                  else origin['version'], 'staged', target_prior))
    return {'status': 'position_staged', 'tx': tx, 'namespace': namespace,
            'source': source, 'target': target, 'op': 'move'}


def read_range(conn, tx, owner, namespace, lo, hi, ticket):
    """Read the committed members of half-open [lo, hi) plus this tx's intents.

    The read is protected by an S predicate lock whose boundary is exactly
    [lo, hi): position hi is not protected.  Every committed member's resource
    revision and every missing-key judgement are recorded; on commit they are
    revalidated against the live catalog so an empty interval can never lose a
    concurrent insert.
    """
    locks.transaction_row(conn, tx, name(owner))
    name(namespace)
    locks.check_bounds(lo, hi)
    if locks.pending(conn, tx):
        raise Rejected('transaction_waiting', tx=tx)
    outcome = locks.acquire_range(conn, tx, owner, namespace, lo, hi, 'S', ticket)
    conn.execute('INSERT INTO predicate_reads VALUES (?, ?, ?, ?, ?) '
                 'ON CONFLICT(tx,ticket) DO UPDATE SET namespace=excluded.namespace, '
                 'lo=excluded.lo, hi=excluded.hi',
                 (tx, ticket, namespace, lo, hi))
    rows = conn.execute('SELECT position, value, version, creating_tx, deleting_tx FROM positions '
                        'WHERE namespace=? AND position>=? AND position<? ORDER BY position',
                        (namespace, lo, hi)).fetchall()
    members, present = [], set()
    for row in rows:
        present.add(row['position'])
        own = row['creating_tx'] == tx or row['deleting_tx'] == tx
        if row['deleting_tx'] is not None and not own:
            continue
        members.append({'position': row['position'], 'value': row['value'],
                        'version': row['version'], 'own_intent': bool(own)})
        if not own:
            conn.execute('INSERT INTO predicate_read_versions VALUES (?, ?, ?, ?) '
                         'ON CONFLICT(tx,namespace,position) DO UPDATE SET version=excluded.version',
                         (tx, namespace, row['position'], row['version']))
    # Every integer key in the half-open interval without a visible committed
    # row is an explicit missing-key judgement, including the whole interval
    # when it is empty.  The width cap keeps this materialized judgement bounded.
    missing = [position for position in range(lo, hi) if position not in present]
    return {'status': 'range_read', 'tx': tx, 'namespace': namespace, 'lo': lo, 'hi': hi,
            'lock': outcome, 'members': members,
            'missing': missing, 'recorded_revisions': len(members)}


def validate_predicates(conn, tx):
    """Defence in depth alongside strict 2PL: prove every range read still holds.

    A serializable result requires each read's committed membership and each
    missing-key judgement to match the catalog at commit, after removing the
    committer's own intents (which legitimately coexist with its reads).  The
    comparison is set based and touches only rows that actually exist, so it
    stays cheap when the interval spans a huge integer span.
    """
    reads = conn.execute('SELECT * FROM predicate_reads WHERE tx=?', (tx,)).fetchall()
    intents = conn.execute('SELECT namespace, position FROM position_intents WHERE tx=?', (tx,)).fetchall()
    own = {(row['namespace'], row['position']) for row in intents}
    for read in reads:
        namespace, lo, hi = read['namespace'], read['lo'], read['hi']
        recorded = {row['position']: row['version'] for row in conn.execute(
            'SELECT position, version FROM predicate_read_versions WHERE tx=? AND namespace=?',
            (tx, namespace)).fetchall() if lo <= row['position'] < hi}
        live_rows = conn.execute(
            'SELECT position, version FROM positions WHERE namespace=? AND position>=? AND position<? '
            'AND creating_tx IS NULL AND deleting_tx IS NULL ORDER BY position',
            (namespace, lo, hi)).fetchall()
        live = {row['position']: row['version'] for row in live_rows
                if (namespace, row['position']) not in own}
        if live != recorded:
            raise Rejected('predicate_violation', namespace=namespace, lo=lo, hi=hi,
                           expected=sorted(recorded), observed=sorted(live))


def settle_positions(conn, tx, commit):
    staged = conn.execute("SELECT * FROM position_intents WHERE tx=? AND state='staged' ORDER BY namespace, position",
                          (tx,)).fetchall()
    published = []
    if commit:
        for intent in staged:
            namespace, position = intent['namespace'], intent['position']
            row = slot_state(conn, namespace, position, tx)
            if intent['op'] in ('insert', 'move_in'):
                if row is None:
                    raise Rejected('position_intent_lost', namespace=namespace, position=position)
                revision = row['version'] + 1
                prior = conn.execute('SELECT new_value FROM position_revisions WHERE namespace=? AND position=? '
                                     'ORDER BY revision DESC LIMIT 1', (namespace, position)).fetchone()
                conn.execute('INSERT INTO position_revisions VALUES (?, ?, ?, ?, ?, ?, ?)',
                             (namespace, position, revision, tx,
                              prior['new_value'] if prior else None,
                              intent['value'], intent['op']))
                conn.execute('UPDATE positions SET value=?, version=?, creating_tx=NULL, deleting_tx=NULL '
                             'WHERE namespace=? AND position=?',
                             (intent['value'], revision, namespace, position))
                published.append({'namespace': namespace, 'position': position,
                                  'version': revision, 'value': intent['value'], 'op': intent['op']})
            else:
                if row is None:
                    continue
                revision = row['version'] + 1
                conn.execute('INSERT INTO position_revisions VALUES (?, ?, ?, ?, ?, ?, ?)',
                             (namespace, position, revision, tx, row['value'], None, intent['op']))
                conn.execute('DELETE FROM positions WHERE namespace=? AND position=?', (namespace, position))
                published.append({'namespace': namespace, 'position': position,
                                  'version': revision, 'value': None, 'op': intent['op']})
    else:
        for intent in staged:
            namespace, position = intent['namespace'], intent['position']
            row = slot_state(conn, namespace, position, tx)
            if row is None:
                continue
            if row['creating_tx'] == tx:
                # Never committed (insert, move_in into an empty slot, or a
                # delete of an own insert): the provisional slot disappears.
                conn.execute('DELETE FROM positions WHERE namespace=? AND position=?', (namespace, position))
                continue
            # The slot was committed before this transaction.  An intent that
            # overwrote a slot the same transaction had first deleted (a
            # re-create or a move_in) carries that prior committed value as its
            # rollback pre-image; otherwise the slot only had a marker to clear.
            if intent['prior_value'] is not None:
                conn.execute('UPDATE positions SET value=?, version=?, deleting_tx=NULL '
                             'WHERE namespace=? AND position=?',
                             (intent['prior_value'], intent['base_version'], namespace, position))
            else:
                conn.execute('UPDATE positions SET deleting_tx=NULL WHERE namespace=? AND position=?',
                             (namespace, position))
    state = 'applied' if commit else 'discarded'
    conn.execute('UPDATE position_intents SET state=? WHERE tx=?', (state, tx))
    return published


def settle(conn, tx, commit, cause):
    staged = conn.execute("SELECT * FROM write_intents WHERE tx=? AND state='staged' ORDER BY resource", (tx,)).fetchall()
    published = []
    if commit:
        validate_predicates(conn, tx)
        for intent in staged:
            resource = intent['resource']
            prior = locks.resource_row(conn, resource)
            revision = prior['version'] + 1
            conn.execute('INSERT INTO committed_writes VALUES (?, ?, ?, ?, ?)',
                         (resource, revision, tx, prior['value'], intent['value']))
            conn.execute('UPDATE resources SET value=?, version=? WHERE resource=?', (intent['value'], revision, resource))
            published.append({'resource': resource, 'version': revision, 'value': intent['value']})
        published.extend(settle_positions(conn, tx, True))
    else:
        settle_positions(conn, tx, False)
    state = 'committed' if commit else 'aborted'
    conn.execute('UPDATE transactions SET state=? WHERE tx=?', (state, tx))
    conn.execute("UPDATE write_intents SET state=? WHERE tx=? AND state='staged'",
                 ('applied' if commit else 'discarded', tx))
    regranted = locks.release_transaction(conn, tx, cause)
    return {'status': 'transaction_' + state, 'tx': tx, 'published': published, 'regranted': regranted}


def finish(conn, tx, owner, commit=True):
    locks.transaction_row(conn, tx, name(owner))
    if type(commit) is not bool:
        raise Rejected('invalid_commit_flag')
    if commit and locks.pending(conn, tx):
        raise Rejected('transaction_waiting', tx=tx)
    return settle(conn, tx, commit, 'owner:' + tx)
