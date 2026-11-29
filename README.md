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
| Lock arbitration | `command acquire`, `command withdraw`, `command renew` | Held locks, lock requests and transition receipts |
| Deadlock recovery | `command authorize`, `command scan`, `command resolve` | Scope grants, graph observations, witnessed edges and resolutions |
| Lease coordination | `command authorize_clock`, `command tick`, `command reap`, `command confirm` | Coordination clock, lease authority grants, lease events and lock isolations |

Each invocation uses the form `python -B -m lockorder --db FILE command OP REQUEST_ID JSON_OBJECT`. The local CLI models trusted client and coordinator identities. A request ID is durable and belongs to the original operation and arguments. Retrying it returns its original outcome, including a recorded wait or rejection. Inspect the lock projections to see subsequent state changes. Submit a new request ID to evaluate new conditions.

- `resource` accepts `{resource, value}`. `begin` accepts `{tx, owner, team, importance, guarded, lease_term}`. Importance defaults to zero. Guarded defaults to false. `lease_term` is optional: when omitted the transaction keeps the original term-less behavior and is never expired by the coordination clock.
- `acquire` accepts `{tx, owner, resource, mode, ticket, lease_term}`. An optional per-lock term overrides the transaction term for that lock. Shared holders coexist, exclusive holders conflict, and an older incompatible waiter blocks a later requester. A shared-to-exclusive upgrade keeps the shared lock while waiting. Each transaction has at most one outstanding wait.
- `withdraw` accepts `{tx, owner, ticket}`. An owner can withdraw its active wait without releasing held locks. Compatible successors may be granted during withdrawal.
- `write` accepts `{tx, owner, resource, value}`. A nonwaiting exclusive holder can stage a write. `finish` takes `{tx, owner, commit}`. Committing a waiting transaction fails. On commit, staged writes form the next resource revisions. On abort, staged writes are discarded. Both paths release locks and reconsider affected queues atomically.
- `authorize` takes `{principal, team, allow_guarded, enabled}`. `scan` takes `{scan}` and archives strongly connected wait components and their edges. `resolve` takes `{resolution, scan, focus, principal}`. Resolution requires the captured graph to match the current graph. It restricts the candidates to the focus transaction's wait component and the principal's current team grants. Guarded transactions require a separate grant capability. The least important eligible transaction is chosen, breaking ties by newest admission. Resolution aborts exactly one transaction. A complex component that remains cyclic requires a fresh scan.
- `authorize_clock` takes `{principal, role, enabled}` where `role` is `advance` or `confirm`. The two capabilities are independent.
- `tick` takes `{through, principal}` and moves the persisted coordination clock forward only. A lower value is rejected as a regression, and only an `advance` grantee may move it. Revoking a grant never rewinds a clock or a deadline.
- `renew` takes `{tx, owner, term}`. It extends live leases to a new deadline under a fresh generation. It is refused once the deadline is reached or the generation has been spent, so a heartbeat cannot revive an expired transaction.
- `reap` takes `{tx, event, principal, disposition, resume, through}` with `disposition` of `rollback` or `quarantine`. It requires an `advance` grantee, must find a genuinely expired transaction, and forfaits every lock of that generation, even unexpired ones, so a partially expiring transaction cannot commit the rest of its intents. `rollback` aborts, discards staged writes and drains the queues immediately. `quarantine` moves the locks into isolation rows that still block the queue. `resume` is recorded with the event.
- `confirm` takes `{event, principal}` and requires a `confirm` grantee. It releases an event's isolation rows exactly once, discards the quarantined intents and drains the queue so the successor can commit. Until then the old generation stays fenced from writing and publishing.

A lease deadline fences the holder even before any expiry event runs: once `clock >= deadline`, `write` and `finish` are rejected, and a commit requires every staged resource to still hold a live exclusive lease. Locks that were acquired without a term are untouched by the clock.

Two-phase locking lasts until settlement. The demo creates opposing lock orders, refuses to abort a guarded transaction with ordinary authority and resolves the same graph with the incident grant. The surviving shipment receives the earlier queued lock and publishes its own value. Snapshot and audit open the original database read-only. Audit reexecutes all original requests against empty storage and compares archived outcomes, journal integrity and every business table.
