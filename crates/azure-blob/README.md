# raddle-azure-blob

Map typed JSON documents and sagas to a preconfigured Azure Blob container.
Supply an application-owned account URL, credential, request deadline and
payload bound. Plain HTTP is accepted only for a literal loopback endpoint.
The client does not follow redirects or retry ambiguous requests.

`Documents` writes immediately. `Sagas` creates with `If-None-Match: *` and
updates or completes using the original blob ETag. Neither participates in a
database unit of work. The caller authorizes the tenant and selects the
container; bindings do not come from envelope headers. A missing container
is an operational error rather than a missing document or saga. Provisioning
the container requires a separate explicit operation.

An Azurite fixture qualifies the local Azure protocol. Managed credential,
account lifecycle and production deployment behavior require separate gates.
