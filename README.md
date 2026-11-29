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
| Deadlock recovery | `command authorize`, `command scan`, `command resolve`, `command weigh`, `command resolve_group` | Scope grants, graph observations, witnessed edges, resolutions, loss weights and group plans |

Each invocation uses the form `python -B -m lockorder --db FILE command OP REQUEST_ID JSON_OBJECT`. The local CLI models trusted client and coordinator identities. A request ID is durable and belongs to the original operation and arguments. Retrying it returns its original outcome, including a recorded wait or rejection. Inspect the lock projections to see subsequent state changes. Submit a new request ID to evaluate new conditions.

- `resource` accepts `{resource, value}`. `begin` accepts `{tx, owner, team, importance, guarded}`. Importance defaults to zero. Guarded defaults to false.
- `acquire` accepts `{tx, owner, resource, mode, ticket}`. Shared holders coexist, exclusive holders conflict, and an older incompatible waiter blocks a later requester. A shared-to-exclusive upgrade keeps the shared lock while waiting. Each transaction has at most one outstanding wait.
- `withdraw` accepts `{tx, owner, ticket}`. An owner can withdraw its active wait without releasing held locks. Compatible successors may be granted during withdrawal.
- `write` accepts `{tx, owner, resource, value}`. A nonwaiting exclusive holder can stage a write. `finish` takes `{tx, owner, commit}`. Committing a waiting transaction fails. On commit, staged writes form the next resource revisions. On abort, staged writes are discarded. Both paths release locks and reconsider affected queues atomically.
- `authorize` takes `{principal, team, allow_guarded, enabled}`. `scan` takes `{scan}` and archives strongly connected wait components and their edges. `resolve` takes `{resolution, scan, focus, principal}`. Resolution requires the captured graph to match the current graph. It restricts the candidates to the focus transaction's wait component and the principal's current team grants. Guarded transactions require a separate grant capability. The least important eligible transaction is chosen, breaking ties by newest admission. Resolution aborts exactly one transaction. A complex component that remains cyclic requires a fresh scan.
- `weigh` accepts `{resource, weight}` and prices the loss of discarding a staged write on that resource. A staged resource without a weight row costs 1.
- `resolve_group` takes `{resolution, scan, focus, principal}` and plans the cheapest authorized victim set that breaks every cycle in the focus component, which may not exceed 12 transactions; larger components are refused without side effects. Candidate sets are evaluated by really settling, releasing locks and draining queues inside a rolled-back savepoint, never by deleting vertices from the frozen graph. Each call durably executes one planned abort; the next call with the same resolution id re-verifies the live graph, the remaining victims' authority and their quoted losses before continuing. A revoked grant or a changed intent cost halts the plan and keeps completed steps and their queue transfers.

Two-phase locking lasts until settlement. The demo creates opposing lock orders, refuses to abort a guarded transaction with ordinary authority and resolves the same graph with the incident grant. The surviving shipment receives the earlier queued lock and publishes its own value. A second cycle between restock and recount is then priced with `weigh` and cleared by one `resolve_group` plan that aborts only the cheaper victim and hands the queued lock to the survivor, which commits its own revisions. Snapshot and audit open the original database read-only. Audit reexecutes all original requests against empty storage and compares archived outcomes, journal integrity and every business table.
