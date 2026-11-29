"""Freeze a graph and resolve only with independently granted abort authority."""
import json

from . import graph, work
from .wire import Rejected, encode, name, number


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


def scan(conn, scan, budget=None, mode='compact'):
    name(scan)
    if budget is not None:
        number(budget)
    if conn.execute('SELECT 1 FROM graph_scans WHERE scan=?', (scan,)).fetchone():
        raise Rejected('scan_exists', scan=scan)
    limit = graph.DEFAULT_BUDGET if budget is None else budget
    result = graph.capture(conn, budget=limit, mode=mode)
    conn.execute('INSERT INTO graph_scans VALUES (?, ?, ?, ?, ?, ?, ?)',
                 (scan, result.fingerprint, encode(result.cycles), result.mode, limit,
                  result.meter.checked, result.meter.stored))
    conn.executemany('INSERT INTO graph_records VALUES (?, ?, ?, ?)',
                     ((scan, ordinal, record['kind'], encode(record))
                      for ordinal, record in enumerate(result.records)))
    return {'status': 'graph_captured', 'scan': scan, 'mode': result.mode, 'cycles': result.cycles,
            'fingerprint': result.fingerprint,
            'edges': [dict(zip(('waiter', 'blocker', 'ticket', 'resource', 'basis'), edge))
                      for edge in result.edges],
            'records': result.records, 'budget': result.meter.report()}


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
    current = graph.capture(conn, budget=saved['budget'], mode=saved['mode'])
    if current.fingerprint != saved['fingerprint']:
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
