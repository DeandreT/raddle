# raddle-sqlserver

`RateLimitStore` is an application-constructed SQL Server store for shared
fixed-window counts. Provision the table with a DDL-authorized connection before
using it. Workers sharing a quota use the same store, key, window and limit
policy. A denied acquisition still counts its requested quantity in that window.

Each operation uses an owned Tiberius connection supplied by the application.
Use a connection with no active transaction. Treat database errors and timeouts
as an unknown result: no permit is returned, and blindly retrying can count
the quantity again. The store is a persistence API for callers that coordinate
their own dispatch and scheduling.
`logical_claims::Claims` uses an explicitly selected SQL Server schema and
comparison mode. Provision that mode once. Logical reservations can be
looked up, renewed by the same original envelope, released by their owner,
or reaped after the retention deadline.
