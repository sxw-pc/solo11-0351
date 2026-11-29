"""Freeze a graph and resolve only with independently granted abort authority."""
import json

from . import graph, work
from .wire import Rejected, encode, name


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


def record(conn, resolution, scan, principal, focus, disposition, victim=None, regranted=(), protected=()):
    conn.execute('INSERT INTO resolutions VALUES (?, ?, ?, ?, ?, ?, ?)',
                 (resolution, scan, principal, focus, disposition, victim, encode(regranted)))
    return {'status': disposition, 'resolution': resolution, 'victim': victim,
            'regranted': list(regranted), 'protected': list(protected)}


def permitted(conn, principal, cycle):
    """Active transactions the principal may sacrifice.

    Prepared branches keep state='prepared', so this query never returns them:
    a branch whose global decision is still unknown is not an ordinary victim.
    """
    authorized = []
    for tx in cycle:
        row = conn.execute('SELECT t.* FROM transactions t JOIN resolver_grants g ON t.team=g.team '
                           "WHERE t.tx=? AND t.state='active' AND g.principal=? AND g.enabled=1 "
                           'AND (t.guarded=0 OR g.allow_guarded=1)', (tx, principal)).fetchone()
        if row:
            authorized.append(row)
    return authorized


def protected(conn, cycle):
    """Prepared branches inside a captured component: visible blockers, never victims."""
    if not cycle:
        return []
    marks = ','.join('?' * len(cycle))
    return [row['tx'] for row in conn.execute(
        f"SELECT tx FROM transactions WHERE state='prepared' AND tx IN ({marks}) ORDER BY tx", cycle)]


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
    immune = protected(conn, target)
    if not authorized:
        return record(*args, 'no_authorized_victim', protected=immune)
    victim = min(authorized, key=lambda row: (row['importance'], -row['admission'], row['tx']))['tx']
    aftermath = work.settle(conn, victim, False, 'resolution:' + resolution)
    return record(*args, 'victim_aborted', victim, aftermath['regranted'], protected=immune)
