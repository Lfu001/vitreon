mod sealed {
    pub trait Access {}
    pub trait Storage {}
    pub trait Allows<A> {}
}

/// The access granted by a database handle or required by an operation.
pub trait AccessMode: sealed::Access + Copy + Send + Sync + 'static {
    #[doc(hidden)]
    const READ_ONLY: bool;
}

/// Permission to read without acquiring write locks.
///
/// A read-only transaction rejects writes and locking reads when type checked.
///
/// ```compile_fail,E0308
/// # use vitreon::{Bound, Commands, ReadOnly, Schema, Tx, WriteOperation};
/// async fn write<S: Schema, O: WriteOperation>(tx: &mut Tx<'_, S, ReadOnly>, op: Bound<S, (), O>) {
///     tx.submit(Commands::write(op)).await.unwrap();
/// }
/// ```
///
/// ```compile_fail,E0277
/// # use vitreon::{Bound, ReadOnly, ReadOperation, ReadWrite, Schema, Tx, commands};
/// async fn lock<S: Schema, O: ReadOperation<Access = ReadWrite>>(
///     tx: &mut Tx<'_, S, ReadOnly>,
///     op: Bound<S, (), O>,
/// ) {
///     tx.submit(commands! { locked: read(op) }).await.unwrap();
/// }
/// ```
///
/// A locking selection keeps its access requirement through later builders.
///
/// ```compile_fail,E0277
/// use vitreon::{Commands, Database, ReadOnly, Schema, Table, pipeline};
///
/// #[derive(Table)]
/// struct Item { id: i64 }
///
/// #[derive(Schema)]
/// struct Shop { items: Item }
///
/// async fn lock(db: &Database<Shop, ReadOnly>) {
///     let pipeline = pipeline! {
///         schema: Shop,
///         operation: Item::select(Item::id).for_update().filter(Item::id.gt(0)),
///     };
///     let prepared = db.prepare(&pipeline).await.unwrap();
///     db.transaction(async |tx| {
///         tx.submit(Commands::read(prepared.bind(()).unwrap())).await.unwrap();
///         Ok::<_, ()>(tx.complete(()))
///     }).await.unwrap();
/// }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct ReadOnly;

/// Permission to read, acquire write locks, and write.
#[derive(Clone, Copy, Debug)]
pub struct ReadWrite;

impl sealed::Access for ReadOnly {}
impl AccessMode for ReadOnly {
    const READ_ONLY: bool = true;
}

impl sealed::Access for ReadWrite {}
impl AccessMode for ReadWrite {
    const READ_ONLY: bool = false;
}

/// An access mode that permits an operation's required access.
pub trait Allows<A: AccessMode>: AccessMode + sealed::Allows<A> {}

impl sealed::Allows<ReadOnly> for ReadOnly {}
impl Allows<ReadOnly> for ReadOnly {}
impl<A: AccessMode> sealed::Allows<A> for ReadWrite {}
impl<A: AccessMode> Allows<A> for ReadWrite {}

/// The lifetime and persistence of a database target.
pub trait StorageMode: sealed::Storage + Copy + Send + Sync + 'static {}

/// Durable storage with persistent request tracking.
///
/// Resubmitting a tracked request requires a writable handle.
///
/// ```compile_fail,E0599
/// # use vitreon::{Database, ReadOnly, RequestId, Schema};
/// async fn retry<S: Schema>(db: &Database<S, ReadOnly>, request: RequestId) {
///     db.transaction_with_request(request, async |tx| Ok::<_, ()>(tx.complete(())))
///         .await
///         .unwrap();
/// }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct PersistentStorage;

/// An in-process database that lives while a target or handle owns it.
///
/// Only persistent databases can track or look up a durable request.
///
/// ```compile_fail,E0599
/// # use vitreon::{Database, ReadWrite, RequestId, Schema, TemporaryStorage};
/// async fn status<S: Schema>(db: &Database<S, ReadWrite, TemporaryStorage>, request: RequestId) {
///     db.request_status(request).await.unwrap();
/// }
/// ```
///
/// ```compile_fail,E0599
/// # use vitreon::{ReadWrite, Schema, TemporaryStorage, Tx};
/// fn request<S: Schema>(tx: &Tx<'_, S, ReadWrite, TemporaryStorage>) {
///     let _ = tx.request_id();
/// }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct TemporaryStorage;

impl sealed::Storage for PersistentStorage {}
impl StorageMode for PersistentStorage {}
impl sealed::Storage for TemporaryStorage {}
impl StorageMode for TemporaryStorage {}
