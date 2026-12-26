# Persistent catalog fixtures

`catalog-v1` is a physical database created through the typed API at commit [`db55c2a`](https://github.com/Lfu001/vitreon/commit/db55c2ad8d59b30d1e18851eb937c77f6411a259) (PR `#61`). It uses the initial versioned schema in the backup acceptance tests and has one committed row with ID 1 and amount 17. The request ID is recorded separately in `REQUEST_ID`. Tests install private modes because Git does not retain them.

Each other fixture is a full replacement for the active V1 snapshot. Its original pages, receipts, and identity reservation store are unchanged. The replacement contains an authenticated catalog with the indicated format or feature bits. Tests use its footer for both publication records. Unknown required and optional fixtures each add bit 42 to the corresponding set. The future format declares generation 9000.
