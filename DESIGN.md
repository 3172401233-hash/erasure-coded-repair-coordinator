# Design Notes

## State ownership

`RepairCoordinator` uses one reentrant lock for all state transitions. The map
`active[(stripe_id, shard_index)] -> RepairGeneration` is the single owner
registry. A duplicate request returns the existing generation and increments a
scalar coalescing counter. Terminal generations are moved out of the active map
and retained only in a bounded ring of recent IDs.

Active generations also reserve `(stripe_id, target_disk_id)`. This closes the
window between request validation and publication where two different shards
could target the same replacement disk. Reservations are released on every
terminal transition; successful publication is revalidated against the committed
placement table before the reference switch.

## Publication protocol

`REQUESTED -> REBUILDING -> PENDING_VERIFICATION -> VERIFIED -> PUBLISHED`

A candidate is a staging object with its own generation and epoch. Publication
validates the generation is still the active owner, rechecks checksum/size and
target disk state, performs optional revision CAS, evaluates the safety gate,
and only then replaces `Stripe.refs[index]`. The previous reference is retained
in `Stripe.previous[index]`; reclamation is a separate safety-checked operation.

## Safety accounting

The safety assessment is based on `Stripe.refs`, observed health, and online
topology. It never reads `RepairGeneration.candidate`. Worst-case analysis
enumerates single disk and fault-domain losses over the usable shard set. This
makes the reclaim decision conservative during degraded windows and prevents
the false redundancy count caused by unverified candidates.

## Resource control

The scheduler orders generations by whether they replace an unavailable shard
and then by the stripe's usable count. Each tick starts with a fixed byte
budget; a generation receives at most its remaining I/O cost and the budget's
remaining grant. Source-stream limits prevent too many repairs from reading the
same source disk. The foreground workload model charges background bytes against
the same deterministic capacity and records the delivered ratio.

A generation stores the logical source shard indices selected at request time
plus the initial source reference IDs. Scheduling resolves the logical indices
to the newest committed refs, so a concurrent source-shard migration does not
force the scheduler to use a removed reference. Reclamation additionally treats
initial source IDs of active generations as leases and blocks deletion of those
superseded refs until the repairing generation reaches a terminal state.

## Bounded memory

State cardinality is bounded by the number of stripes and shards in the
bootstrap topology plus fixed audit/history rings. Duplicate repair requests do
not create request records. Pending candidates are attached to their unique
active generation and cleared on every terminal transition.
