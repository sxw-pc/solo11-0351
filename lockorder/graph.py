"""Wait-for evidence: budgeted capture over compact queue segments and holder groups.

A scan must either prove the complete wait graph within an explicit record budget or
refuse without side effects.  Two evidence modes share one single-pass builder:

- ``compact`` stores queue segments and holder groups with witness pointers, so a
  long reader queue behind one writer costs one dependency record per reader instead
  of one stored edge per (waiter, blocker) pair.
- ``pairs`` keeps directly expandable per-edge evidence; dense dependencies may exceed
  the budget even though the same graph still fits its compact proof.

The meter counts graph records actually checked (queue and holder rows examined) and
stored (segments, memberships, dependencies, witnesses or pair edges).  It is never
advanced by hand.  ``legacy_edges`` retains the original per-ticket probing as an
independent correctness and cost oracle.
"""
from collections import namedtuple

from . import locks
from .locks import blocks
from .wire import Rejected, fingerprint

DEFAULT_BUDGET = 100_000
MODES = ('compact', 'pairs')


class Meter:
    """Counts graph records actually checked and stored against an explicit limit."""

    def __init__(self, limit):
        self.limit = limit
        self.checked = 0
        self.stored = 0

    def spend(self, *, checked=0, stored=0):
        self.checked += checked
        self.stored += stored
        if self.limit is not None and self.checked + self.stored > self.limit:
            raise Rejected('graph_budget_exceeded', limit=self.limit,
                           checked=self.checked, stored=self.stored)

    @property
    def total(self):
        return self.checked + self.stored

    def report(self):
        return {'limit': self.limit, 'checked': self.checked, 'stored': self.stored}


class Capture(namedtuple('Capture', ('mode', 'records', 'edges', 'cycles', 'fingerprint', 'meter'))):
    """One budgeted wait-graph observation.

    ``records`` is the stored evidence (compact segments, holder groups and witnessed
    dependencies, or one record per pair edge).  ``edges`` is the exact expansion of
    those records into (waiter, blocker, ticket, resource, basis) tuples; it is never
    truncated, so ``cycles`` is always computed from the complete graph.
    """

    __slots__ = ()


def postorder(adjacency):
    visited = set()
    for node in sorted(adjacency):
        if node in visited:
            continue
        visited.add(node)
        stack = [(node, iter(sorted(adjacency[node])))]
        while stack:
            current, neighbors = stack[-1]
            child = next(neighbors, None)
            if child is None:
                stack.pop()
                yield current
            elif child not in visited:
                visited.add(child)
                stack.append((child, iter(sorted(adjacency[child]))))


def cycles(edges):
    arcs = {(waiter, holder) for waiter, holder, *_ in edges}
    vertices = {vertex for arc in arcs for vertex in arc}
    adjacency = {vertex: set() for vertex in vertices}
    reverse = {vertex: set() for vertex in vertices}
    for waiter, holder in arcs:
        adjacency[waiter].add(holder)
        reverse[holder].add(waiter)
    assigned = set()
    groups = []
    for start in reversed(list(postorder(adjacency))):
        if start in assigned:
            continue
        stack = [start]
        assigned.add(start)
        component = []
        while stack:
            node = stack.pop()
            component.append(node)
            incoming = reverse[node] - assigned
            assigned.update(incoming)
            stack.extend(incoming)
        if len(component) > 1 or (start, start) in arcs:
            groups.append(sorted(component))
    return sorted(groups)


def _segments(queue):
    """Maximal same-mode runs of one resource queue; auxiliary proof nodes, never victims."""
    segments = []
    for row in queue:
        member = {'sequence': row['sequence'], 'ticket': row['ticket'], 'tx': row['tx']}
        if segments and segments[-1]['mode'] == row['mode']:
            segments[-1]['members'].append(member)
        else:
            segments.append({'index': len(segments), 'mode': row['mode'], 'members': [member]})
    return segments


def capture(conn, budget=DEFAULT_BUDGET, mode='compact'):
    """Observe the complete wait graph within ``budget`` checked+stored records.

    Raises ``graph_budget_exceeded`` before anything is stored when the evidence does
    not fit; callers must treat that as "no observation", never as "no cycle".
    """
    if mode not in MODES:
        raise Rejected('invalid_graph_mode', mode=mode)
    meter = Meter(budget)
    basis = locks.wait_basis(conn, meter)
    records = []
    edges = []
    for resource in sorted(basis):
        queue = basis[resource]['queue']
        groups = {}
        for tx, held_mode in basis[resource]['holders']:
            groups.setdefault(held_mode, []).append(tx)
        segments = _segments(queue)
        if mode == 'compact':
            for segment in segments:
                meter.spend(stored=1 + len(segment['members']))
                records.append({'kind': 'segment', 'resource': resource, 'index': segment['index'],
                                'mode': segment['mode'], 'members': segment['members']})
            for held_mode in sorted(groups):
                meter.spend(stored=1 + len(groups[held_mode]))
                records.append({'kind': 'holders', 'resource': resource,
                                'mode': held_mode, 'txs': groups[held_mode]})
        position = {member['ticket']: (segment['index'], member['sequence'])
                    for segment in segments for member in segment['members']}
        for request in queue:
            waiter, ticket, want = request['tx'], request['ticket'], request['mode']
            own, sequence = position[ticket]
            for segment in segments[:own + 1]:
                if not blocks(want, segment['mode']):
                    continue
                older = [member for member in segment['members'] if member['sequence'] < sequence]
                if not older:
                    continue
                if mode == 'compact':
                    witness = older[-1]
                    meter.spend(stored=1)
                    records.append({'kind': 'queue', 'resource': resource, 'segment': segment['index'],
                                    'waiter': waiter, 'ticket': ticket,
                                    'witness': {'tx': witness['tx'], 'ticket': witness['ticket']}})
                for member in older:
                    edges.append((waiter, member['tx'], ticket, resource, 'queue'))
                    if mode == 'pairs':
                        meter.spend(stored=1)
                        records.append({'kind': 'edge', 'waiter': waiter, 'blocker': member['tx'],
                                        'ticket': ticket, 'resource': resource, 'basis': 'queue'})
            for held_mode in sorted(groups):
                if not blocks(want, held_mode):
                    continue
                # Upgrader self-hold exception: a transaction never blocks itself.
                targets = [tx for tx in groups[held_mode] if tx != waiter]
                if not targets:
                    continue
                if mode == 'compact':
                    meter.spend(stored=1)
                    records.append({'kind': 'held', 'resource': resource, 'holder_mode': held_mode,
                                    'waiter': waiter, 'ticket': ticket,
                                    'witness': {'tx': targets[0]}})
                for tx in targets:
                    edges.append((waiter, tx, ticket, resource, 'held'))
                    if mode == 'pairs':
                        meter.spend(stored=1)
                        records.append({'kind': 'edge', 'waiter': waiter, 'blocker': tx,
                                        'ticket': ticket, 'resource': resource, 'basis': 'held'})
    edges.sort()
    digest = fingerprint({'mode': mode, 'records': records})
    return Capture(mode, records, edges, cycles(edges), digest, meter)


def legacy_edges(conn, meter=None):
    """The original per-ticket probing, retained as an independent oracle.

    Every waiting ticket re-scans its resource queue and the holders, which is the
    quadratic repeated probing the compact capture avoids.  Used by tests to prove
    the compact evidence expands to exactly the same complete edge set.
    """
    edges = []
    waiting = conn.execute("SELECT * FROM lock_requests WHERE state='waiting' ORDER BY sequence").fetchall()
    if meter is not None:
        meter.spend(checked=len(waiting))
    for request in waiting:
        held = conn.execute('SELECT tx, mode FROM held_locks WHERE resource=? AND tx<>? ORDER BY tx',
                            (request['resource'], request['tx'])).fetchall()
        older = conn.execute("SELECT tx, mode FROM lock_requests WHERE resource=? AND sequence<? AND state='waiting' "
                             'ORDER BY sequence', (request['resource'], request['sequence'])).fetchall()
        if meter is not None:
            meter.spend(checked=len(held) + len(older))
        for row in held:
            if blocks(request['mode'], row['mode']):
                edges.append((request['tx'], row['tx'], request['ticket'], request['resource'], 'held'))
        for row in older:
            if blocks(request['mode'], row['mode']):
                edges.append((request['tx'], row['tx'], request['ticket'], request['resource'], 'queue'))
    if meter is not None:
        meter.spend(stored=len(edges))
    return sorted(edges)
