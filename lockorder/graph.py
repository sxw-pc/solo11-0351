"""Wait-for edges and deterministic strongly connected components."""
from .locks import blockers
from .wire import fingerprint


def edge_resource(request):
    """Stable non-null label naming the conflict domain of a lock request."""
    kind = request['kind']
    if kind == 'resource':
        return request['resource']
    if kind == 'position':
        return f'pos:{request["namespace"]}:{request["position"]}'
    return f'range:{request["namespace"]}:[{request["lo"]},{request["hi"]})'


def observe(conn):
    waiting = conn.execute("SELECT * FROM lock_requests WHERE state='waiting' ORDER BY sequence").fetchall()
    edges = []
    for request in waiting:
        for blocker, basis in blockers(conn, request):
            edges.append((request['tx'], blocker, request['ticket'], edge_resource(request), basis))
    return sorted(edges)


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


def capture(conn):
    edges = observe(conn)
    return edges, cycles(edges), fingerprint(edges)
