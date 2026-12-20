// Keep direct control of engine attempts for tests that interleave lock
// admission, publication, migration gates, and persistent recovery.
mod backup;
mod concurrency;
mod durability;
mod online_migration;
mod placement;
mod result_streams;
mod schema_history;
mod ticket_validation;
mod transaction_retries;
