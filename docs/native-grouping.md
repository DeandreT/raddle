# Buffered native grouping

Native grouping is opt-in execution inside a process. It does not establish
exclusive cluster ownership, broker acknowledgements, durable ordering or a
foreign runtime's wire identity. A logical group is separate from a transport
partition key and from PostgreSQL/SQLite `Delivery.partition_key` predecessor
ordering.

Run the complete [in-memory example](../crates/messaging/examples/buffered_grouping.rs)
with `cargo run -p raddle-messaging --example buffered_grouping`. It composes the
real host, handlers, resolver and four admission paths, and waits for bounded
execution receipts before shutdown. It needs no broker or database.

```rust
use raddle::grouping::{GroupId, DispatchOptions};
use raddle::sequencing::SlotSet;
use raddle::routing::EndpointAlias;
use raddle::wire::WireMessage;
use raddle_messaging::{LocalQueue, QueueSettings, QueueMode};
use raddle_messaging::routing::{RoutingConfig, GroupingRule, MessageSelector};

# fn configure<M: WireMessage>() -> Result<(), Box<dyn std::error::Error>> {
let slots = SlotSet::new("orders", 7)?;
let (queue, runner) = LocalQueue::partitioned(
    QueueSettings { mode: QueueMode::Buffered, capacity: 128, parallelism: 4 },
    slots,
)?;
let mut routing = RoutingConfig::default();
// Declare concrete contracts and register their actual receiving handlers before
// freezing the bus. Family membership is explicit native metadata, not reflection.
routing.grouping().rule(GroupingRule::properties(vec!["orderId".into()])?)?;
routing.grouping().rule(GroupingRule::tenant())?;
// A topology contributes routes through the same compiled publication resolver.
routing.topology(
    "order-topology", MessageSelector::family("orders")?, vec![], vec![],
    vec![EndpointAlias::try_new("orders")?],
)?;
let explicit = DispatchOptions {
    group: Some(GroupId::new("order-42")), partition_key: None,
};
// builder.local("orders", queue); builder.handle(...); build_routed(routing);
// runner.attach(&mut host, "orders"); then poll host.run().
// bus.send_with_options(&message, trusted_origin, explicit).await;
# let _ = (queue, runner, explicit);
# Ok(()) }
```

## Resolution

`send`, `publish`, `send_to`, their additive `_with_options` variants and canonical
JSON `receive` all use the same compiled resolver before buffer custody. The
explicit destination bypasses publication selection, not grouping/protection or
capability checks. Configuration starts no tasks. Existing ordinary queues and
default envelopes retain their legacy behavior and encoded bytes.

The bus's Invoke/scoped paths refuse a grouped contract rather than running it
outside its buffered slot owner. The independent low-level caller-polled Runtime
is unchanged and does not interpret grouping configuration.

The first match wins: explicit/stamped group, the unique matching topology's
ordered rules, then additive application rules. A topology miss falls through;
it never hides global inference. Exclusions are checked before topology inclusion.
More than one matching topology defining rules is rejected for handled contracts
at build, and for publish-only contracts at send. Runtime no-match/explicit group
cannot bypass that ownership check. Concrete/family/predicate exemptions append;
they bypass only local sequencing, not stamping or tenant binding.

Property rules distinguish absent (fall through), present null (matched empty)
and empty string (matched empty). Property names are tried in declaration order.
Strings retain their spelling; other JSON values use compact native JSON text,
not arbitrary foreign `ToString()`. Custom and typed accessors must be synchronous,
pure and bounded; panics become input-local failures. Known protected framing is
refused before typed, property or custom access. Explicit decryption/canonical
ingress must finish first. Payload/header tenant values never authenticate origin.

`GroupingRule::inferred` registers an application's native saga or stream/aggregate
identity accessor. `sequenced` registers its order accessor; a missing order
derives a stable independently distributed group from tenant/message ID, not the
shared empty group. A genuinely absent group distributes using the message ID
without inventing a logical identity. No CLR/Marten inference is implied.

## Execution and cancellation

One `Arc<SlotSet>` is the actual owner. Same-group jobs never execute concurrently;
different groups on different slots can overlap up to queue parallelism. Hash
collisions serialize unrelated groups deliberately. The versioned native hash
uses tenant/group/domain; it is not a foreign hash-compatibility promise. Reusing
the same slot owner across queues shares process-local exclusion; identical
counts/hashes on independent owners do not. Multiple processes remain independent.

Exempt messages can overlap nonexempt messages with the same group when capacity
permits. Only exempt types with no ordering requirement relative to those writers.
Inline partitioning fails during construction. Raw `submit` on a partitioned
queue is refused because opaque futures have no group identity: use the canonical
envelope submission API or the application bus.

Waiting capacity covers channel contents, pending jobs and reserved send permits
together. Busy-slot waiters do not occupy handler concurrency. Accepted runnable
cold-slot and exempt work can pass a hot-slot backlog; work not yet accepted can
still face ordinary finite-buffer backpressure. No state grows per historical key.

A handler sending recursively to its own full slot backlog also backpressures:
waiting work cannot run until that handler releases the slot. Bound or cancel
that send instead of waiting indefinitely; an abandoned pending send enqueues
nothing, and shutdown closes waiting admission while draining accepted jobs.

Pause retains accepted work without starting new handlers. Shutdown closes
admission and drains accepted buffered work even when paused, including sends
through previously approved permits. Completion requires receiver exhaustion,
no pending jobs and joined active handlers. A waiting caller can cancel without
enqueueing; once accepted, the host owns the work even if its sender disappears.
Panic/failure/timeout releases execution ownership and does not cancel siblings.
Ordered effects must remain inside the handler future; detached tasks or external
effects are not fenced by an in-memory slot. Start the receiving owner before
relying on drain; stopping a host before its services start is not a running
receiver's graceful shutdown.
Forced host-grace expiry cannot promise completion or undo external side effects.
Buffered acknowledgement precedes execution; process death can lose buffered work.

## Wire compatibility and unavailable profiles

The optional versioned `dispatch` envelope field retains resolved-none separately
from unresolved input and empty group. `EnvelopeMetadata` and `QueueSettings`
literals are unchanged. `metadata()` is still the legacy metadata subset; codecs
requiring dispatch must use the explicit companion construction path. `rebody`
and correlation preserve dispatch. Projections retain supplied/stamped group and
outgoing key before final-branch preparation. Changed dispatch changes new content
fingerprints; dispatch-absent content fingerprints are byte-identical to legacy.
Old readers reject new dispatch-bearing envelopes: upgrade readers before opt-in
emission; do not assume transparent mixed-version operation.

## Publishing to shards

Use `BusBuilder::grouped_remote` to enroll a managed publisher in compiled
grouping. Declare the message, configure the rules and routes, then call
`build_routed`. Typed `send` and `publish` resolve the logical group before
publication. An explicit group, including an empty string, wins over the rules.
The transport must accept the authenticated tenant and the final dispatch
metadata before any sibling accepts custody. An adapter can refuse a missing
group. Once admission starts, a later broker failure cannot undo another
destination's acceptance.

This setting does not create or claim a shard. The adapter owns the physical
mapping, listener assignment and settlement. Contextual ingress cannot forward
received dispatch through this opt-in. Keep `remote` for ordinary publication.

## PostgreSQL durable grouping

Register the actual `DurableEndpoint` handlers, select typed policies if used,
then call `endpoint.partitioned(domain, slots)` and
`builder.partitioned_durable(&endpoint)`. Bind its bus for returned work and
attach the endpoint to `Host` as usual. A `builder.durable(name, store)` alias
without a receiving registration does not enable grouping. `Store` also exposes
prepared admission and `Worker::run_grouped_once` for direct transactional callers.

The same compiled resolver runs before canonical PostgreSQL custody. The accepted
branch retains its original canonical input, projected envelope, logical group bytes,
exemption and finite slot. A retried route using the same input and retained plan
skips successful branches and their conversion callbacks. Changed input or a
changed routing plan against retained receipts fails with an identity conflict
instead of staging a replacement. Apply configuration changes to new identities;
keep the original routing plan available to retry an incomplete publication.
All grouped branches of one publication must share the same SQLx pool; an
independent PostgreSQL store cannot attest another store's receipts. Use a stable
receipt store and grouped routes for redelivery. Moving custody to a different
store or removing all grouped routes requires draining those redeliveries first.
Pruning completed tombstones ends their receipt protection.

Processes connected to the same PostgreSQL database and canonical schema share
the domain. A worker tries the real database slot before any lease or attempt
starts. The independent session reservation spans the joined handler lifecycle;
the transaction also takes a slot fence before business SQL. Normal shutdown joins
cleanup, and a dead process releases its sessions. A worker never waits on a
busy slot while holding job locks. Plan connection capacity for a reservation
session per active slot in addition to the ordinary SQLx pool and a short-lived
commit-guard session. Use PostgreSQL sessions (or session pooling) and connection
options that grant access to the canonical schema; transaction-pooling proxies
cannot preserve these advisory locks. External effects still require explicit
idempotency if connections or processes fail. Visible-order scheduling does not
impose commit order between producers or prevent successors after a retry deferral.

Apply the additive migration and upgrade **all** claimers before activating
grouped admission. Use new aliases or stop legacy producers and drain old aliases
first. Changing how many slots a persisted domain uses requires a new domain and
alias. Under typed policies, grouped work uses the existing attempt, quota and
retry logic; the parallel receive-circuit startup restriction remains. A direct
uncertain commit is retained for `Store::recover_policy` after reconciliation and
lease expiry; batch commit recovery is described in [Batching](batching.md).

Grouped PostgreSQL handlers can use `context.returned_grouped(...)` with
`Effect::prepared` to commit children with their parent in the same configured
store. Compound handler and legacy `Outgoing` APIs retain their existing boundaries.

### Transport partition keys

By default the bus preserves the supplied transport key, including an empty
string. Choose one policy on `routing.grouping()` before `build_routed`;
the last selection wins.

* `propagate_group_to_partition_key()` copies the original parent's group only
  to a prepared PostgreSQL child with an absent key. An explicitly empty key
  wins. This option still requires a grouped durable subscription.
* `promote_group_to_partition_key()` applies to typed Send/Publish (including
  direct typed sends) and prepared PostgreSQL children. A nonempty outgoing
  key wins. Otherwise the bus copies the nonempty outgoing group resolved for
  that projection path. If neither supplies a key, a child uses its parent's
  partition key, consulting the parent's group only when that key is absent.
  An empty parent key therefore blocks its group. If no nonempty value wins,
  the outgoing key stays absent or empty as supplied. Whitespace is nonempty.

Promotion leaves logical groups, SQL predecessor keys and original receipt
identity unchanged. It does not rewrite ingress or replay, enable forwarding,
or grant an adapter permission to discard dispatch metadata. The existing
plaintext, endpoint capability and shared-store checks still apply.

SQLite supports prepared grouping for explicitly enrolled ordinary local
jobs. A file-wide slot is checked before consuming an attempt; SQLite still
serializes the write transactions that run handlers. Grouped children can be
staged on the same scope as the parent. An explicit SQL predecessor key still
blocks successors even when a retry leaves the execution slot free.

Migrate the file and upgrade **all** claimers before enabling grouped admission
because old claimers do not exclude grouped rows. Drain pending legacy jobs at
an alias before enrolling it or choose a new alias. Old dead letters at an
enrolled alias remain visible but cannot replay into the grouped domain.

Buffered, PostgreSQL and SQLite grouping are separate execution profiles. HTTP
full-response custody, volatile policy queues, remote outbox, native broker
acknowledgements, and metadata-losing codecs still refuse prepared grouping.
The PostgreSQL domain is shared across nodes using its canonical job store;
the ten broker/queue sharding topologies and literal .NET compatibility remain
separate integrations.
