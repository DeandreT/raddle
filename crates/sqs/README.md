# raddle-sqs

Native, at-least-once Amazon SQS transport for raddle.

See the [AWS messaging guide](https://github.com/DeandreT/raddle/blob/main/docs/aws-messaging.md)
for endpoint configuration, FIFO, scheduling, and custody.

With `managed-polling`, register a fresh receiver with
`receiver.attach_listener(&mut host, name, handler)` before starting the Host.
Use `batch_size: 1`, a positive long-poll wait and no fragment reassembly.
The serial handler takes an owned envelope and returns a future yielding
`Disposition`. `Receiver::process` still owns visibility and settlement.

After startup, `snapshot()` reports `Accepting`. `stop()` switches to
`TooBusy` and fences any unfinished poll, even across immediate `start()`.
Unadmitted receipts are left for broker redelivery. Already admitted callbacks
finish normally. Await `handback(budget)` for an idle pause; a timeout leaves
admission closed. Allow for the poll wait plus request deadline or the active
handler and settlement. `start()` resumes the same task. Successful polls
update `last_activity`; `last_delivery` excludes empty polls. Neither is an
acknowledgment. Receive or processing failure stops the service. Await the
Host on shutdown and allow enough grace for the active handler to finish.

## Assigned standard queues

With `assigned-shards`, use `shards::Shards::<M>::bind` to declare or resolve
one standard queue per slot. For base `letters` and prefix `app`, the first
queue is `app-letters1` and its PostgreSQL companion is `global-letters1`.
Register the transport under the base and configure all senders with the same
tenant, base, count and queue URLs. Independent topologies sharing a tenant
and jobs table need disjoint companion names, including across AWS accounts.

The resolved logical group selects the numbered queue. The canonical envelope
retains any explicit partition key. Standard shards use neither FIFO deduplication
nor fair-queue `MessageGroupId`. Send-only publication always uses SQS.

Register each destination with `AgentSpec::exclusive_inbox` and a typed
worker. After acquiring a grant, call `listen` on the shared `Arc<Shards<M>>`
with a verifier that authenticates producer authority for this tenant.
`intake` releases the probe before receiving one message, checks its slot,
then fences admission in the same transaction as custody. Only confirmed
commit permits `DeleteMessage`. Redelivery uses the original ID and queue URL.
`dispatch` drives the assigned worker. Renew externally and join operations
before transfer. Retry contention outside the handler.

`Listener::send` admits an owned original directly and sends other slots to SQS.
An uncertain local commit never triggers another send. Standard queues can
reorder and redeliver; the companion serializes durable admissions and cannot
order an original still in flight. FIFO and NativeAck use separate receipt paths.
