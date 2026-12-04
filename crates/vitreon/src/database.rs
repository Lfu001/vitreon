use std::{
    any::TypeId,
    collections::HashMap,
    marker::PhantomData,
    sync::{Arc, Mutex},
};

use crate::{
    BeginError, Constraints, CreateError, EvalRow, ExecutionError, OpenError, Operation, Params,
    Pipeline, PrepareError, Prepared, RetryPolicy, Schema, Table, Transaction, schema::Invariant,
};

/// The location and lifetime of an embedded database.
#[derive(Clone)]
pub struct Target {
    temporary: Arc<Mutex<Option<Arc<Store>>>>,
}

impl Target {
    /// Create a fresh, independent target for a temporary database.
    ///
    /// The target and its clones refer to the same database once created. The
    /// data lives in this process while a target or database handle owns it.
    pub fn temporary() -> Self {
        Self {
            temporary: Arc::new(Mutex::new(None)),
        }
    }
}

/// A database handle whose table set is defined by `S`.
///
/// The schema type is fixed when opening or creating the database.
///
/// ```compile_fail
/// use std::{any::TypeId, marker::PhantomData};
/// use vitreon::{Database, Schema};
///
/// struct TypedSchema<T>(PhantomData<T>);
///
/// impl<T: Send + Sync + 'static> Schema for TypedSchema<T> {
///     fn __table_ids() -> &'static [TypeId] {
///         &[]
///     }
/// }
///
/// fn replace_schema(
///     db: Database<TypedSchema<fn(&u8)>>,
/// ) -> Database<TypedSchema<fn(&'static u8)>> {
///     db
/// }
/// ```
pub struct Database<S> {
    store: Arc<Store>,
    read_only: bool,
    schema: Invariant<S>,
}

impl<S: Schema> Clone for Database<S> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            read_only: self.read_only,
            schema: PhantomData,
        }
    }
}

impl<S: Schema> Database<S> {
    /// Create an empty database. Fails if the target already contains one.
    pub async fn create(target: &Target) -> Result<Self, CreateError> {
        if target.temporary.lock().unwrap().is_some() {
            return Err(CreateError::AlreadyExists);
        }

        S::__validate_columns()?;
        let constraints = S::__constraints();
        constraints.validate_schema::<S>()?;
        let mut slot = target.temporary.lock().unwrap();
        if slot.is_some() {
            return Err(CreateError::AlreadyExists);
        }
        let store = Arc::new(Store {
            schema: TypeId::of::<S>(),
            state: Mutex::new(Arc::new(Data {
                constraints: Arc::new(constraints),
                tables: HashMap::new(),
            })),
            identity: Arc::new(()),
        });
        *slot = Some(store.clone());
        Ok(Self {
            store,
            read_only: false,
            schema: PhantomData,
        })
    }

    /// Open an existing database, checking that its schema matches `S`.
    pub async fn open(target: &Target) -> Result<Self, OpenError> {
        Self::open_with_access(target, false)
    }

    /// Open an existing database for reading, checking that its schema matches `S`.
    pub async fn open_read_only(target: &Target) -> Result<Self, OpenError> {
        Self::open_with_access(target, true)
    }

    fn open_with_access(target: &Target, read_only: bool) -> Result<Self, OpenError> {
        let store = target
            .temporary
            .lock()
            .unwrap()
            .clone()
            .ok_or(OpenError::NotFound)?;
        if store.schema != TypeId::of::<S>() {
            return Err(OpenError::SchemaMismatch);
        }

        Ok(Self {
            store,
            read_only,
            schema: PhantomData,
        })
    }

    /// Validate a logical pipeline for this database and prepare it for binding.
    pub async fn prepare<P: Params, O: Operation>(
        &self,
        pipeline: &Pipeline<S, P, O>,
    ) -> Result<Prepared<S, P, O>, PrepareError> {
        if !pipeline
            .operation
            .tables()
            .into_iter()
            .all(|id| S::__table_ids().contains(&id))
        {
            return Err(PrepareError::TableNotInSchema);
        }

        if let Some(name) = P::__invalid_type() {
            return Err(PrepareError::InvalidParameterType(name));
        }
        pipeline.operation.validate(TypeId::of::<P>())?;
        Ok(Prepared::new(
            self.store.identity.clone(),
            pipeline.operation.clone(),
        ))
    }

    /// Begin a serializable transaction using the default [`RetryPolicy`].
    pub async fn begin(&self) -> Result<Transaction<S>, BeginError> {
        self.begin_with_retry_policy(RetryPolicy::default()).await
    }

    /// Begin a serializable transaction with a custom retry limit.
    pub async fn begin_with_retry_policy(
        &self,
        retry_policy: RetryPolicy,
    ) -> Result<Transaction<S>, BeginError> {
        Ok(Transaction::new(
            self.store.clone(),
            self.read_only,
            retry_policy,
        ))
    }
}

pub(crate) struct Store {
    schema: TypeId,
    state: Mutex<Arc<Data>>,
    pub(crate) identity: Arc<()>,
}

impl Store {
    pub(crate) fn snapshot(&self) -> Arc<Data> {
        self.state.lock().unwrap().clone()
    }

    pub(crate) fn publish(&self, base: &Arc<Data>, data: Data) -> bool {
        let mut current = self.state.lock().unwrap();
        if Arc::ptr_eq(&current, base) {
            *current = Arc::new(data);
            return true;
        }
        false
    }
}

#[derive(Clone)]
pub(crate) struct Data {
    constraints: Arc<Constraints>,
    tables: HashMap<TypeId, Arc<Vec<EvalRow>>>,
}

impl Data {
    pub(crate) fn validate(&self, changed: TypeId) -> Result<(), ExecutionError> {
        self.constraints.validate_data(self, changed)
    }

    pub(crate) fn rows<T: Table>(&self) -> &[EvalRow] {
        self.tables
            .get(&TypeId::of::<T>())
            .map_or(&[], |rows| rows.as_slice())
    }

    pub(crate) fn rows_mut<T: Table>(&mut self) -> &mut Vec<EvalRow> {
        let rows = self.tables.entry(TypeId::of::<T>()).or_default();
        Arc::make_mut(rows)
    }
}
