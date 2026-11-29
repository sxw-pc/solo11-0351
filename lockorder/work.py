"""Transaction ownership, fenced write intents, terminal revisions and prepared branches."""
from . import locks
from .wire import Rejected, digest as require_digest, encode, fingerprint, name, number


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


def settle(conn, tx, commit, cause):
    staged = conn.execute("SELECT * FROM write_intents WHERE tx=? AND state='staged' ORDER BY resource", (tx,)).fetchall()
    published = []
    if commit:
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
    row = conn.execute('SELECT * FROM transactions WHERE tx=?', (name(tx),)).fetchone()
    if not row or row['owner'] != name(owner):
        raise Rejected('transaction_not_owned', tx=tx)
    if row['state'] == 'prepared':
        raise Rejected('branch_awaits_decision', tx=tx)
    if row['state'] != 'active':
        raise Rejected('transaction_terminal', tx=tx, state=row['state'])
    if type(commit) is not bool:
        raise Rejected('invalid_commit_flag')
    if commit and locks.pending(conn, tx):
        raise Rejected('transaction_waiting', tx=tx)
    return settle(conn, tx, commit, 'owner:' + tx)


def prepare(conn, tx, owner, coordinator, term):
    """Promise this branch's staged intents to an independent global decision.

    The branch keeps its write intents, its held locks and any outstanding
    wait, but freezes: the ordinary client finish can neither publish nor roll
    back, and only a decision bound to this exact prepare may settle it.
    """
    name(coordinator)
    number(term, 1)
    row = conn.execute('SELECT * FROM transactions WHERE tx=?', (name(tx),)).fetchone()
    if not row or row['owner'] != name(owner):
        raise Rejected('transaction_not_owned', tx=tx)
    if row['state'] == 'prepared':
        raise Rejected('branch_already_prepared', tx=tx)
    if row['state'] != 'active':
        raise Rejected('transaction_terminal', tx=tx, state=row['state'])
    staged = conn.execute("SELECT resource, value FROM write_intents WHERE tx=? AND state='staged' "
                          'ORDER BY resource', (tx,)).fetchall()
    intents = [[entry['resource'], entry['value']] for entry in staged]
    digest = fingerprint(intents)
    conn.execute('INSERT INTO prepared_branches VALUES (?, ?, ?, ?, NULL, NULL)',
                 (tx, coordinator, term, digest))
    conn.execute("UPDATE transactions SET state='prepared' WHERE tx=?", (tx,))
    return {'status': 'branch_prepared', 'tx': tx, 'coordinator': coordinator, 'term': term,
            'digest': digest, 'intents': [dict(resource=resource, value=value) for resource, value in intents]}


DECISION_FIELDS = ('tx', 'digest', 'term', 'outcome', 'issuer', 'kind')


def decision_record(value):
    if not isinstance(value, dict) or sorted(value) != sorted(DECISION_FIELDS):
        raise Rejected('invalid_decision_record')
    record = {key: value[key] for key in DECISION_FIELDS}
    name(record['tx'])
    name(record['issuer'])
    require_digest(record['digest'])
    number(record['term'], 1)
    if record['outcome'] not in ('commit', 'abort') or record['kind'] not in ('decision', 'close'):
        raise Rejected('invalid_decision_record')
    return record


def binds(prepared, record):
    return (record['tx'] == prepared['tx'] and record['digest'] == prepared['digest']
            and record['term'] == prepared['term']
            and (record['kind'] == 'close' or record['issuer'] == prepared['coordinator']))


def bind(prepared, record):
    tx = prepared['tx']
    if record['tx'] != tx or record['digest'] != prepared['digest']:
        raise Rejected('decision_not_bound', tx=tx)
    if record['term'] != prepared['term']:
        raise Rejected('decision_term_mismatch', tx=tx,
                       prepared_term=prepared['term'], decision_term=record['term'])
    if record['kind'] == 'decision' and record['issuer'] != prepared['coordinator']:
        raise Rejected('decision_not_bound', tx=tx)


def apply_decision(conn, prepared, record, cause):
    outcome = settle(conn, prepared['tx'], record['outcome'] == 'commit', cause)
    state = 'committed' if record['outcome'] == 'commit' else 'aborted'
    conn.execute('UPDATE prepared_branches SET outcome=?, decision=? WHERE tx=?',
                 (state, encode(record), prepared['tx']))
    return state, outcome


def import_decision(conn, tx, decision):
    """Settle one prepared branch from a decision recorded in the decision store."""
    record = decision_record(decision)
    prepared = conn.execute('SELECT * FROM prepared_branches WHERE tx=?', (name(tx),)).fetchone()
    if prepared is None:
        raise Rejected('branch_not_prepared', tx=tx)
    if prepared['outcome'] is not None:
        if prepared['decision'] == encode(record):
            return {'status': 'decision_already_imported', 'tx': tx, 'outcome': prepared['outcome']}
        raise Rejected('branch_decision_conflict', tx=tx)
    bind(prepared, record)
    state, outcome = apply_decision(conn, prepared, record,
                                    record['kind'] + ':' + record['issuer'])
    return {'status': 'branch_' + state, 'tx': tx, 'decision': record['outcome'],
            'published': outcome['published'], 'regranted': outcome['regranted']}


def recover(conn, decisions):
    """Settle every prepared branch whose durable decision is offered; report the rest.

    A prepared branch without a matching decision stays prepared: a missing
    decision is never confused with an explicit rollback.
    """
    if not isinstance(decisions, list):
        raise Rejected('invalid_decision_record')
    records = [decision_record(item) for item in decisions]
    rows = conn.execute('SELECT * FROM prepared_branches WHERE outcome IS NULL ORDER BY tx').fetchall()
    settled = []
    waiting = []
    for prepared in rows:
        match = next((record for record in records if binds(prepared, record)), None)
        if match is None:
            waiting.append({'tx': prepared['tx'], 'coordinator': prepared['coordinator'],
                            'term': prepared['term'], 'digest': prepared['digest']})
            continue
        state, outcome = apply_decision(conn, prepared, match,
                                        'recovery:' + match['kind'] + ':' + match['issuer'])
        settled.append({'tx': prepared['tx'], 'decision': match['outcome'],
                        'published': outcome['published'], 'regranted': outcome['regranted']})
    return {'status': 'recovery_complete', 'settled': settled, 'waiting': waiting}
