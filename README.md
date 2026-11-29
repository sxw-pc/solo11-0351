# Distributed Lock Order

An offline coordinator models clients that acquire shared or exclusive resource locks in different orders. Its wait-for graph includes conflicting holders and older incompatible queue requests. A graph scan freezes the evidence for an independently authorized resolution.

```sh
python -B -m lockorder --db demo.sqlite demo
python -B -m lockorder --db demo.sqlite snapshot resources
python -B -m lockorder --db demo.sqlite audit
python -B -m unittest discover -s tests -t . -v
```

| Subsystem | Independent entry points | Durable entities |
| --- | --- | --- |
| Work and settlement | `command resource`, `command begin`, `command write`, `command finish` | Transactions, resources, write intents and committed revisions |
| Lock arbitration | `command acquire`, `command withdraw` | Held locks, lock requests and transition receipts |
| Deadlock recovery | `command authorize`, `command scan`, `command resolve` | Scope grants, graph observations, witnessed edges and resolutions |

Each invocation uses the form `python -B -m lockorder --db FILE command OP REQUEST_ID JSON_OBJECT`. The local CLI models trusted client and coordinator identities. A request ID is durable and belongs to the original operation and arguments. Retrying it returns its original outcome, including a recorded wait or rejection. Inspect the lock projections to see subsequent state changes. Submit a new request ID to evaluate new conditions.

- `resource` accepts `{resource, value}`. `begin` accepts `{tx, owner, team, importance, guarded}`. Importance defaults to zero. Guarded defaults to false.
- `acquire` accepts `{tx, owner, resource, mode, ticket}`. Shared holders coexist, exclusive holders conflict, and an older incompatible waiter blocks a later requester. A shared-to-exclusive upgrade keeps the shared lock while waiting. Each transaction has at most one outstanding wait.
- `withdraw` accepts `{tx, owner, ticket}`. An owner can withdraw its active wait without releasing held locks. Compatible successors may be granted during withdrawal.
- `write` accepts `{tx, owner, resource, value}`. A nonwaiting exclusive holder can stage a write. `finish` takes `{tx, owner, commit}`. Committing a waiting transaction fails. On commit, staged writes form the next resource revisions. On abort, staged writes are discarded. Both paths release locks and reconsider affected queues atomically.
- `authorize` takes `{principal, team, allow_guarded, enabled}`. `scan` takes `{scan}` plus optional `{budget, mode}` and archives strongly connected wait components with their evidence. Within the explicit record budget (checked plus stored graph records) a scan either proves the complete graph or rejects with `graph_budget_exceeded` and stores nothing; it never reports no cycle from a partial graph. The default `compact` mode stores queue segments and holder groups with witness pointers, so a long reader queue behind one writer is proven without per-pair records; `pairs` mode keeps directly expandable per-edge evidence and may reject denser graphs that still fit a compact proof. `resolve` takes `{resolution, scan, focus, principal}`. Resolution recaptures the current graph in the scan's mode and requires it to match the frozen fingerprint. It restricts the candidates to the focus transaction's wait component and the principal's current team grants. Guarded transactions require a separate grant capability. The least important eligible transaction is chosen, breaking ties by newest admission. Resolution aborts exactly one transaction. A complex component that remains cyclic requires a fresh scan.

Two-phase locking lasts until settlement. The demo creates opposing lock orders, refuses to abort a guarded transaction with ordinary authority and resolves the same graph with the incident grant. The surviving shipment receives the earlier queued lock and publishes its own value. Snapshot and audit open the original database read-only. Audit reexecutes all original requests against empty storage and compares archived outcomes, journal integrity and every business table.
