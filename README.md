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
| Lock arbitration | `command acquire`, `command withdraw`, `command joint_acquire`, `command joint_status`, `command joint_withdraw` | Held locks, lock requests, joint tickets and transition receipts |
| Deadlock recovery | `command authorize`, `command scan`, `command resolve` | Scope grants, graph observations, witnessed edges and resolutions |

Each invocation uses the form `python -B -m lockorder --db FILE command OP REQUEST_ID JSON_OBJECT`. The local CLI models trusted client and coordinator identities. A request ID is durable and belongs to the original operation and arguments. Retrying it returns its original outcome, including a recorded wait or rejection. Inspect the lock projections to see subsequent state changes. Submit a new request ID to evaluate new conditions.

- `resource` accepts `{resource, value}`. `begin` accepts `{tx, owner, team, importance, guarded}`. Importance defaults to zero. Guarded defaults to false.
- `acquire` accepts `{tx, owner, resource, mode, ticket}`. Shared holders coexist, exclusive holders conflict, and an older incompatible waiter blocks a later requester. A shared-to-exclusive upgrade keeps the shared lock while waiting. Each transaction has at most one outstanding wait.
- `joint_acquire` accepts `{tx, owner, ticket, request}` where `request` is a list of `{resource, mode}` members. It registers one ticket that delivers either the whole set or nothing. Members get fixed queue positions at admission, so a later single request for a free joint member queues behind the ticket. The set identity is `(tx, sorted members)`: duplicate members, unknown resources, invalid modes, and a second live ticket for the same set are rejected. Resending the same ticket replays its original receipt and takes no new position. A joint upgrade keeps a pre-existing shared lock while it waits.
- `joint_status` takes `{tx, owner, ticket}` (`ticket` optional; newest ticket if omitted) and reports `joint_waiting`, `joint_granted`, `joint_withdrawn`, `joint_satisfied` or `joint_cancelled` with the members and the actually delivered resources. While waiting, `delivered` is always empty.
- `joint_withdraw` takes `{tx, owner, ticket}`. It withdraws only the new request: earlier locks stay held and `prior_locks_kept` names them. No waiting member row survives the withdrawal.
- `withdraw` accepts `{tx, owner, ticket}`. An owner can withdraw its active wait without releasing held locks. Compatible successors may be granted during withdrawal.
- `write` accepts `{tx, owner, resource, value}`. A nonwaiting exclusive holder can stage a write; a transaction with a waiting joint ticket cannot. `finish` takes `{tx, owner, commit}`. Committing a waiting transaction fails. On commit, staged writes form the next resource revisions. On abort, staged writes are discarded. Both paths release locks and re-adjudicate every affected joint ticket as a whole, then reconsider affected queues atomically.
- `authorize` takes `{principal, team, allow_guarded, enabled}`. `scan` takes `{scan}` and archives strongly connected wait components and their edges. `resolve` takes `{resolution, scan, focus, principal}`. Resolution requires the captured graph to match the current graph. It restricts the candidates to the focus transaction's wait component and the principal's current team grants. Guarded transactions require a separate grant capability. The least important eligible transaction is chosen, breaking ties by newest admission. Resolution aborts exactly one transaction. A complex component that remains cyclic requires a fresh scan.

Two-phase locking lasts until settlement. The demo creates opposing lock orders, refuses to abort a guarded transaction with ordinary authority and resolves the same graph with the incident grant. The surviving shipment receives the earlier queued lock and publishes its own value. Snapshot and audit open the original database read-only. Audit reexecutes all original requests against empty storage and compares archived outcomes, journal integrity and every business table.
