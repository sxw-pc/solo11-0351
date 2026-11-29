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
| Predicate occupancy | `command acquire_position`, `command acquire_range`, `command read_range`, `command place`, `command move_position`, `command remove_position` | Positioned slots, position intents/revisions, point and range holds, predicate reads and their recorded revisions |
| Deadlock recovery | `command authorize`, `command scan`, `command resolve` | Scope grants, graph observations, witnessed edges and resolutions |

Each invocation uses the form `python -B -m lockorder --db FILE command OP REQUEST_ID JSON_OBJECT`. The local CLI models trusted client and coordinator identities. A request ID is durable and belongs to the original operation and arguments. Retrying it returns its original outcome, including a recorded wait or rejection. Inspect the lock projections to see subsequent state changes. Submit a new request ID to evaluate new conditions.

- `resource` accepts `{resource, value}`. `begin` accepts `{tx, owner, team, importance, guarded}`. Importance defaults to zero. Guarded defaults to false.
- `acquire` accepts `{tx, owner, resource, mode, ticket}`. Shared holders coexist, exclusive holders conflict, and an older incompatible waiter blocks a later requester. A shared-to-exclusive upgrade keeps the shared lock while waiting. Each transaction has at most one outstanding wait.
- `withdraw` accepts `{tx, owner, ticket}`. An owner can withdraw its active wait without releasing held locks. Compatible successors may be granted during withdrawal.
- `write` accepts `{tx, owner, resource, value}`. A nonwaiting exclusive holder can stage a write. `finish` takes `{tx, owner, commit}`. Committing a waiting transaction fails. On commit, staged writes form the next resource revisions. On abort, staged writes are discarded. Both paths release locks and reconsider affected queues atomically.
- `authorize` takes `{principal, team, allow_guarded, enabled}`. `scan` takes `{scan}` and archives strongly connected wait components and their edges. `resolve` takes `{resolution, scan, focus, principal}`. Resolution requires the captured graph to match the current graph. It restricts the candidates to the focus transaction's wait component and the principal's current team grants. Guarded transactions require a separate grant capability. The least important eligible transaction is chosen, breaking ties by newest admission. Resolution aborts exactly one transaction. A complex component that remains cyclic requires a fresh scan.

Two-phase locking lasts until settlement. The demo creates opposing lock orders, refuses to abort a guarded transaction with ordinary authority and resolves the same graph with the incident grant. The surviving shipment receives the earlier queued lock and publishes its own value. It then runs a positioned move and leaves an active range scanner on durable predicate evidence. Snapshot and audit open the original database read-only. Audit reexecutes all original requests against empty storage and compares archived outcomes, journal integrity and every business table, including the predicate and position tables.

### Predicate occupancy (namespaced integer positions)

Positioned resources live in a `namespace` at an integer `position`, independent of the plain, position-less resources above. The chosen protection is **half-open predicate interval locking**, not next-key/gap locking. A `read_range` on `[lo, hi)` installs an S predicate whose boundary is exactly that interval: position `hi` is not protected, so with committed positions 5 and 25 a read of `[10,20)` permits a concurrent write at 22. A whole-adjacent-gap implementation would instead make that writer wait until the reader settles; this coordinator deliberately takes the tighter boundary. Conservative protection is always released at settlement — never converted into a permanent refusal.

- `acquire_position` takes `{tx, owner, namespace, position, mode, ticket}` and `acquire_range` takes `{tx, owner, namespace, lo, hi, mode, ticket}`. Point locks key `(namespace, position)`; range locks key `(namespace, [lo,hi))`. The two domains share one S/X compatibility matrix and one global fairness queue: a point and a range conflict exactly when the interval contains the point, and two ranges conflict on any overlap. Namespaces never conflict with each other.
- `read_range` takes `{tx, owner, namespace, lo, hi, ticket}`. It returns only committed members plus the reading transaction's own valid intents, lists every missing integer key in the half-open interval, and records the read predicate plus each depended-on resource revision in `predicate_reads` / `predicate_read_versions`. An empty interval is a real missing-key judgement over every key in `[lo, hi)`.
- `place`, `move_position` and `remove_position` take `{tx, owner, namespace, position, ...}` (a move names `source`, `target` and a new `value`). Each is admitted only when the transaction holds the exclusive point lock for every slot it touches — a move requires X on both source and target — so an ordinary point writer can never bypass a scanner's predicate. Positions are unique within a namespace.
- On commit, every range read is revalidated against the live catalog after removing the committer's own intents. A committed member or missing key that changed under the read raises `predicate_violation` instead of publishing, leaving the transaction active with its locks held. Under strict two-phase locking this is defence in depth: while a predicate is held, a conflicting insert, move or delete waits in the queue, so an empty interval cannot acquire a phantom before the reader settles.
- An S-to-X upgrade keeps the original shared protection while the upgrade waits. Withdrawing an upgrade cancels only that waiting request; the still-valid shared lock remains a real blocker. Waits, upgrades, withdrawals and settlement all update the same wait-for graph, so a deadlock resolution that aborts a range holder releases its predicate and the formerly waiting point write is granted and can stage and commit for real.
