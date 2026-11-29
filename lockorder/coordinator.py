"""Freeze a graph and resolve only with independently granted abort authority."""
import json
from itertools import combinations

from . import graph, work
from .wire import Rejected, encode, name, number

MAX_COMPONENT = 12


def authorize(conn, principal, team, allow_guarded=False, enabled=True):
    name(principal)
    name(team)
    if type(allow_guarded) is not bool or type(enabled) is not bool:
        raise Rejected('invalid_authority_flags')
    conn.execute('INSERT INTO resolver_grants VALUES (?, ?, ?, ?) ON CONFLICT(principal,team) '
                 'DO UPDATE SET allow_guarded=excluded.allow_guarded, enabled=excluded.enabled',
                 (principal, team, allow_guarded, enabled))
    return {'status': 'resolver_grant_changed', 'principal': principal, 'team': team,
            'allow_guarded': allow_guarded, 'enabled': enabled}


def scan(conn, scan):
    name(scan)
    if conn.execute('SELECT 1 FROM graph_scans WHERE scan=?', (scan,)).fetchone():
        raise Rejected('scan_exists', scan=scan)
    edges, cycles, digest = graph.capture(conn)
    conn.execute('INSERT INTO graph_scans VALUES (?, ?, ?)', (scan, digest, encode(cycles)))
    conn.executemany('INSERT INTO graph_edges VALUES (?, ?, ?, ?, ?, ?)', ((scan, *edge) for edge in edges))
    return {'status': 'graph_captured', 'scan': scan, 'cycles': cycles,
            'edges': [dict(zip(('waiter', 'blocker', 'ticket', 'resource', 'basis'), edge)) for edge in edges]}


def record(conn, resolution, scan, principal, focus, disposition, victim=None, regranted=()):
    conn.execute('INSERT INTO resolutions VALUES (?, ?, ?, ?, ?, ?, ?)',
                 (resolution, scan, principal, focus, disposition, victim, encode(regranted)))
    return {'status': disposition, 'resolution': resolution, 'victim': victim, 'regranted': list(regranted)}


def permitted(conn, principal, cycle):
    authorized = []
    for tx in cycle:
        row = conn.execute('SELECT t.* FROM transactions t JOIN resolver_grants g ON t.team=g.team '
                           "WHERE t.tx=? AND t.state='active' AND g.principal=? AND g.enabled=1 "
                           'AND (t.guarded=0 OR g.allow_guarded=1)', (tx, principal)).fetchone()
        if row:
            authorized.append(row)
    return authorized


def resolve(conn, resolution, scan, focus, principal):
    for value in (resolution, scan, focus, principal):
        name(value)
    if conn.execute('SELECT 1 FROM resolutions WHERE resolution=?', (resolution,)).fetchone():
        raise Rejected('resolution_exists', resolution=resolution)
    saved = conn.execute('SELECT * FROM graph_scans WHERE scan=?', (scan,)).fetchone()
    if saved is None:
        raise Rejected('unknown_graph_scan', scan=scan)
    args = (conn, resolution, scan, principal, focus)
    if graph.capture(conn)[2] != saved['fingerprint']:
        return record(*args, 'stale_wait_graph')
    target = next((component for component in json.loads(saved['cycles']) if focus in component), None)
    if not target:
        return record(*args, 'no_cycle_for_focus')
    authorized = permitted(conn, principal, target)
    if not authorized:
        return record(*args, 'no_authorized_victim')
    victim = min(authorized, key=lambda row: (row['importance'], -row['admission'], row['tx']))['tx']
    aftermath = work.settle(conn, victim, False, 'resolution:' + resolution)
    return record(*args, 'victim_aborted', victim, aftermath['regranted'])


def weigh(conn, resource, weight):
    """Price the loss of discarding a staged write on the resource."""
    name(resource)
    number(weight)
    if conn.execute('SELECT 1 FROM resources WHERE resource=?', (resource,)).fetchone() is None:
        raise Rejected('unknown_resource', resource=resource)
    conn.execute('INSERT INTO resource_weights VALUES (?, ?) ON CONFLICT(resource) '
                 'DO UPDATE SET weight=excluded.weight', (resource, weight))
    return {'status': 'resource_weighed', 'resource': resource, 'weight': weight}


def losses(conn, txs):
    """Discard cost per transaction: weights of its staged resources, defaulting to 1."""
    weights = {row['resource']: row['weight']
               for row in conn.execute('SELECT resource, weight FROM resource_weights')}
    result = {}
    for tx in txs:
        staged = conn.execute("SELECT resource FROM write_intents WHERE tx=? AND state='staged'", (tx,)).fetchall()
        result[tx] = sum(weights.get(row['resource'], 1) for row in staged)
    return result


def clears(conn, component, victims):
    """True when really aborting victims would leave no cycle touching the component.

    The trial runs the genuine settle, lock release and queue drain inside a
    savepoint that is always rolled back, so queued survivors are really
    granted during evaluation instead of vertices being deleted from a graph.
    """
    conn.execute('SAVEPOINT plan_trial')
    try:
        for tx in sorted(victims):
            work.settle(conn, tx, False, 'plan-trial')
        return not graph.involving(graph.capture(conn)[1], component)
    finally:
        conn.execute('ROLLBACK TO plan_trial')
        conn.execute('RELEASE plan_trial')


def optimal_plan(conn, component, eligible, loss):
    """Lowest-loss authorized victim set clearing the component, or None."""
    names = sorted(row['tx'] for row in eligible)
    combos = [combo for size in range(1, len(names) + 1) for combo in combinations(names, size)]
    combos.sort(key=lambda combo: (sum(loss[tx] for tx in combo), len(combo), combo))
    for combo in combos:
        if clears(conn, component, combo):
            return list(combo)
    return None


def plan_outcome(row):
    victims = json.loads(row['victims'])
    executed = json.loads(row['executed'])
    done = set(executed)
    return {'status': row['status'], 'resolution': row['resolution'], 'scan': row['scan'],
            'focus': row['focus'], 'component': json.loads(row['component']), 'victims': victims,
            'quoted_loss': row['quoted_loss'], 'executed': executed,
            'remaining': [victim['tx'] for victim in victims if victim['tx'] not in done],
            'regranted': json.loads(row['regranted'])}


def record_plan(conn, resolution, scan, principal, focus, status, component=(), victims=(),
                quoted=0, executed=(), regranted=()):
    conn.execute('INSERT INTO group_plans VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                 (resolution, scan, principal, focus, encode(list(component)), encode(list(victims)),
                  quoted, encode(list(executed)), encode(list(regranted)), status))
    return plan_outcome(conn.execute('SELECT * FROM group_plans WHERE resolution=?', (resolution,)).fetchone())


def update_plan(conn, resolution, status, executed, regranted):
    conn.execute('UPDATE group_plans SET status=?, executed=?, regranted=? WHERE resolution=?',
                 (status, encode(executed), encode(regranted), resolution))
    return plan_outcome(conn.execute('SELECT * FROM group_plans WHERE resolution=?', (resolution,)).fetchone())


def continue_plan(conn, row, scan, focus, principal):
    if (scan, focus, principal) != (row['scan'], row['focus'], row['principal']):
        raise Rejected('plan_identity_conflict', resolution=row['resolution'])
    if row['status'] != 'plan_step_executed':
        return plan_outcome(row)
    resolution = row['resolution']
    component = json.loads(row['component'])
    victims = json.loads(row['victims'])
    executed = json.loads(row['executed'])
    regranted = json.loads(row['regranted'])
    remaining = [victim for victim in victims if victim['tx'] not in set(executed)]

    def halt(status):
        return update_plan(conn, resolution, status, executed, regranted)

    if not graph.involving(graph.capture(conn)[1], component):
        return halt('component_cleared')
    active = {row['tx'] for row in conn.execute("SELECT tx FROM transactions WHERE state='active'")}
    if any(victim['tx'] not in active for victim in remaining):
        return halt('plan_halted_graph_drift')
    authorized = {row['tx'] for row in permitted(conn, row['principal'], component)}
    if remaining[0]['tx'] not in authorized:
        return halt('plan_halted_unauthorized')
    current = losses(conn, [victim['tx'] for victim in remaining])
    if any(current[victim['tx']] != victim['loss'] for victim in remaining):
        return halt('plan_halted_quote_stale')
    if not clears(conn, component, [victim['tx'] for victim in remaining]):
        return halt('plan_halted_graph_drift')
    nxt = remaining[0]['tx']
    aftermath = work.settle(conn, nxt, False, 'resolution:' + resolution)
    executed.append(nxt)
    regranted.extend(aftermath['regranted'])
    status = 'component_cleared' if len(executed) == len(victims) else 'plan_step_executed'
    return update_plan(conn, resolution, status, executed, regranted)


def resolve_group(conn, resolution, scan, focus, principal):
    """Plan a bounded minimum-loss victim set for the focus component, then persist one abort per call.

    Victims come only from the focus component and the principal's current
    team and guarded grants. Each call with the same resolution id re-verifies
    the live graph, the remaining victims' authority and their quoted losses
    before executing the next item; completed steps and their queue transfers
    are never undone.
    """
    for value in (resolution, scan, focus, principal):
        name(value)
    existing = conn.execute('SELECT * FROM group_plans WHERE resolution=?', (resolution,)).fetchone()
    if existing:
        return continue_plan(conn, existing, scan, focus, principal)
    saved = conn.execute('SELECT * FROM graph_scans WHERE scan=?', (scan,)).fetchone()
    if saved is None:
        raise Rejected('unknown_graph_scan', scan=scan)
    if graph.capture(conn)[2] != saved['fingerprint']:
        return record_plan(conn, resolution, scan, principal, focus, 'stale_wait_graph')
    target = next((component for component in json.loads(saved['cycles']) if focus in component), None)
    if not target:
        return record_plan(conn, resolution, scan, principal, focus, 'no_cycle_for_focus')
    if len(target) > MAX_COMPONENT:
        return record_plan(conn, resolution, scan, principal, focus, 'component_too_large', component=target)
    eligible = permitted(conn, principal, target)
    loss = losses(conn, target)
    chosen = optimal_plan(conn, target, eligible, loss) if eligible else None
    if not chosen:
        return record_plan(conn, resolution, scan, principal, focus, 'no_authorized_plan', component=target)
    admission = {row['tx']: row['admission'] for row in eligible}
    ordered = sorted(chosen, key=lambda tx: (loss[tx], -admission[tx], tx))
    victims = [{'tx': tx, 'loss': loss[tx]} for tx in ordered]
    aftermath = work.settle(conn, ordered[0], False, 'resolution:' + resolution)
    status = 'component_cleared' if len(ordered) == 1 else 'plan_step_executed'
    return record_plan(conn, resolution, scan, principal, focus, status, component=target,
                       victims=victims, quoted=sum(victim['loss'] for victim in victims),
                       executed=ordered[:1], regranted=aftermath['regranted'])
