"""Transaction ownership, fenced write intents and terminal resource revisions."""
from . import lease, locks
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


def begin(conn, tx, owner, team, importance=0, guarded=False, lease_term=None):
    name(tx)
    name(owner)
    name(team)
    number(importance)
    if type(guarded) is not bool:
        raise Rejected('invalid_guarded_flag')
    if lease_term is not None:
        number(lease_term, 1)
    if conn.execute('SELECT 1 FROM transactions WHERE tx=?', (tx,)).fetchone():
        raise Rejected('transaction_identity_used', tx=tx)
    sequence = conn.execute('SELECT coalesce(max(admission),0)+1 FROM transactions').fetchone()[0]
    conn.execute('INSERT INTO transactions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                 (tx, owner, team, importance, guarded, sequence, 'active',
                  lease_term, 1 if lease_term is not None else None, None))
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
    # A lease boundary fences new writes even before an expiry event is run.
    lease.fence(conn, tx)
    conn.execute('INSERT INTO write_intents VALUES (?, ?, ?, ?) ON CONFLICT(tx,resource) DO UPDATE SET value=excluded.value',
                 (tx, resource, value, 'staged'))
    return {'status': 'write_staged', 'tx': tx, 'resource': resource}


def settle(conn, tx, commit, cause):
    staged = conn.execute("SELECT * FROM write_intents WHERE tx=? AND state='staged' ORDER BY resource", (tx,)).fetchall()
    published = []
    if commit:
        # Publication requires every staged resource to still hold a live
        # exclusive lease; one expired lock bars the whole commit.
        lease.fence(conn, tx, [intent['resource'] for intent in staged])
        for intent in staged:
            resource = intent['resource']
            prior = locks.resource_row(conn, resource)
            revision = prior['version'] + 1
            conn.execute('INSERT INTO committed_writes VALUES (?, ?, ?, ?, ?)',
                         (resource, revision, tx, prior['value'], intent['value']))
            conn.execute('UPDATE resources SET value=?, version=? WHERE resource=?', (intent['value'], revision, resource))
            published.append({'resource': resource, 'version': revision, 'value': intent['value']})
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
