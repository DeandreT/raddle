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
