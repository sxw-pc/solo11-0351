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
| External block reclaim | `command block_open`, `command block_gateway`, `command block_allocate`, `command block_publish`, `command block_recover`, `command block_reclaim_present` | Block holds, publish intents, publications, generational reclaim debts (catalog) and fixed-capacity slot generations with alloc/reclaim receipts (separate block SQLite file) |

Each invocation uses the form `python -B -m lockorder --db FILE command OP REQUEST_ID JSON_OBJECT`. The local CLI models trusted client and coordinator identities. A request ID is durable and belongs to the original operation and arguments. Retrying it returns its original outcome, including a recorded wait or rejection. Inspect the lock projections to see subsequent state changes. Submit a new request ID to evaluate new conditions.

- `resource` accepts `{resource, value}`. `begin` accepts `{tx, owner, team, importance, guarded}`. Importance defaults to zero. Guarded defaults to false.
- `acquire` accepts `{tx, owner, resource, mode, ticket}`. Shared holders coexist, exclusive holders conflict, and an older incompatible waiter blocks a later requester. A shared-to-exclusive upgrade keeps the shared lock while waiting. Each transaction has at most one outstanding wait.
- `withdraw` accepts `{tx, owner, ticket}`. An owner can withdraw its active wait without releasing held locks. Compatible successors may be granted during withdrawal.
- `write` accepts `{tx, owner, resource, value}`. A nonwaiting exclusive holder can stage a write. `finish` takes `{tx, owner, commit}`. Committing a waiting transaction fails. On commit, staged writes form the next resource revisions. On abort, staged writes are discarded. Both paths release locks and reconsider affected queues atomically.
- `authorize` takes `{principal, team, allow_guarded, enabled}`. `scan` takes `{scan}` and archives strongly connected wait components and their edges. `resolve` takes `{resolution, scan, focus, principal}`. Resolution requires the captured graph to match the current graph. It restricts the candidates to the focus transaction's wait component and the principal's current team grants. Guarded transactions require a separate grant capability. The least important eligible transaction is chosen, breaking ties by newest admission. Resolution aborts exactly one transaction. A complex component that remains cyclic requires a fresh scan.

Two-phase locking lasts until settlement. The demo creates opposing lock orders, refuses to abort a guarded transaction with ordinary authority and resolves the same graph with the incident grant. The surviving shipment receives the earlier queued lock and publishes its own value. Snapshot and audit open the original database read-only. Audit reexecutes all original requests against empty storage and compares archived outcomes, journal integrity and every business table.

## External block reclaim contract

An external block allocator is modelled in a second SQLite file passed with `--block-db`; no network or real cloud disk is involved. `block_open` fixes the slot capacity. `block_allocate` binds one slot, under a strictly increasing generation, to a lock transaction and returns a deterministic allocation receipt. The slot stays occupied until a physical reclaim is recorded by the adapter; discarding a local write intent or marking a transaction aborted never frees it on its own.

Settling a transaction that holds a block (`finish`, or a deadlock `resolve` aborting the victim) carries one reclaim contract through two selectable orders. `block_mode=reclaim_first` performs the external reclaim before releasing the victim's locks, so a successor waits on the original lock until the slot is genuinely free. `block_mode=retain_debt` terminates write authority and releases the locks immediately but leaves the still-occupied slot recorded as a `pending` reclaim debt, so a successor can take the lock yet is still refused a block. Every reclaim produces a non-reusable receipt bound to the original `(slot, generation)` and a local `block_reclaim_debts` row. `block_gateway` toggles allocator reachability; while unavailable, `reclaim_first` refuses and changes nothing locally, and `block_recover` reports the blocked debt instead of inventing completion.

`block_recover` drains pending debts and reconciles a helper process that died after the adapter committed the physical reclaim but before the catalog recorded it: reopening both files and reading the original receipt adopts the reclaim, aborts the stranded transaction locally and releases its locks without a second physical action. `block_reclaim_present` re-delivers a generational receipt: an already-recorded generation answers `already_reclaimed`, and a receipt whose slot has since been reused under a later generation answers `stale_receipt` and never frees the new owner's slot. `block_publish` gates committing a resource on the block still belonging to the transaction's live generation, so external reclaim completion changes whether later transactions can allocate and publish. Repeated recovery and late receipts are idempotent and cannot fabricate a physical reclaim that never happened.
