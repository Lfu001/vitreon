use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
    marker::PhantomData,
};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error, MapAccess, Visitor},
};
use sha2::{Digest, Sha256};

use super::{
    HistoryError, HistoryTable, LogicalSchema, ObjectId, SchemaHistory, SchemaPoint, TransformSpec,
    transform_contract,
};
use crate::{Schema, persistent_scalar::Value};

type MigrationData = (Vec<(ObjectId, Value)>, Vec<TransformSpec>);

const LOCK_MAGIC: &[u8; 8] = b"VTSLOCK2";
const LOCK_HEADER_LEN: usize = 16;

#[derive(Serialize, Deserialize)]
struct Lock<'a> {
    point: SchemaPoint,
    parent: Option<[u8; 32]>,
    logical: Cow<'a, LogicalSchema>,
    #[serde(deserialize_with = "unique_history_tables")]
    tables: Cow<'a, BTreeMap<String, HistoryTable>>,
    descriptor: [u8; 32],
    body_hash: [u8; 32],
    body_len: usize,
}

// Serde's ordinary map decoding replaces earlier duplicate keys. Reject
// those before validating the decoded history descriptor and its digest.
pub(super) fn unique_map<'de, D, K, V>(deserializer: D) -> Result<BTreeMap<K, V>, D::Error>
where
    D: Deserializer<'de>,
    K: Deserialize<'de> + Ord,
    V: Deserialize<'de>,
{
    struct UniqueMap<K, V>(PhantomData<fn() -> (K, V)>);

    impl<'de, K: Deserialize<'de> + Ord, V: Deserialize<'de>> Visitor<'de> for UniqueMap<K, V> {
        type Value = BTreeMap<K, V>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an object with distinct keys")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
            let mut map = BTreeMap::new();
            while let Some((key, value)) = access.next_entry()? {
                if map.insert(key, value).is_some() {
                    return Err(A::Error::custom("duplicate history object key"));
                }
            }
            Ok(map)
        }
    }

    deserializer.deserialize_map(UniqueMap(PhantomData))
}

fn unique_history_tables<'de, 'a, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Cow<'a, BTreeMap<String, HistoryTable>>, D::Error> {
    unique_map(deserializer).map(Cow::Owned)
}

impl SchemaHistory {
    pub(crate) fn read_points(
        mut body: &[u8],
        tip: SchemaPoint,
    ) -> Result<Vec<SchemaPoint>, HistoryError> {
        let mut points: Vec<SchemaPoint> = Vec::new();
        while !body.is_empty() {
            let record_len = read_size(&mut body)?;
            let record = read(&mut body, record_len)?;
            let mut fields = record;
            let domain_len = read_size(&mut fields)?;
            let domain = read(&mut fields, domain_len)?;
            match points.last() {
                None if domain == b"vitreon.schema.root.v1"
                    && read(&mut fields, 16)? == tip.lineage => {}
                Some(parent)
                    if migration_domain(domain) && read(&mut fields, 32)? == parent.record => {}
                _ => return Err(HistoryError::InvalidLock),
            }
            let version = u64::from_le_bytes(read(&mut fields, 8)?.try_into().unwrap());
            if points.last().is_some_and(|point| point.version >= version) {
                return Err(HistoryError::InvalidLock);
            }
            points.push(SchemaPoint {
                lineage: tip.lineage,
                version,
                record: Sha256::digest(record).into(),
            });
            let count = read_size(&mut body)?;
            read(
                &mut body,
                count.checked_mul(32).ok_or(HistoryError::InvalidLock)?,
            )?;
            let fills = read_size(&mut body)?;
            read(&mut body, fills)?;
            if read_size(&mut body)? != fills {
                return Err(HistoryError::InvalidLock);
            }
            read(&mut body, 32)?;
        }
        if points.last() == Some(&tip) {
            Ok(points)
        } else {
            Err(HistoryError::InvalidLock)
        }
    }

    /// Generate the first lock for a newly adopted history.
    ///
    /// Use [`Self::update_lock`] to extend an existing lock. Use this method
    /// only for a new database family or after explicitly discarding the
    /// old history and the databases that depend on it.
    pub fn initialize_lock<S: Schema>(&self) -> Result<Vec<u8>, HistoryError> {
        self.verify_schema::<S>()?;
        if !self.body_is_valid() {
            return Err(HistoryError::InvalidLock);
        }
        Ok(self.encode_lock())
    }

    /// Generate a replacement for a previously adopted lock.
    ///
    /// The existing lock is mandatory for an ordinary update. Write the
    /// returned bytes to a new file and publish it with an atomic rename.
    pub fn update_lock<S: Schema>(&self, previous: &[u8]) -> Result<Vec<u8>, HistoryError> {
        self.verify_schema::<S>()?;
        let (lock, body) = decode(previous)?;
        let descriptor = lock.mount(Cow::Borrowed(&[]))?;
        if descriptor.point.lineage != self.point.lineage
            || descriptor.point.version > self.point.version
            || (descriptor.point.version == self.point.version
                && (descriptor.point != self.point
                    || descriptor.fingerprint() != self.fingerprint()))
            || !self.bytes.starts_with(body)
            || blake3::hash(body).as_bytes() != &descriptor.body_hash
            || !self.body_is_valid()
        {
            return Err(HistoryError::RewrittenHistory);
        }
        Ok(self.encode_lock())
    }

    fn encode_lock(&self) -> Vec<u8> {
        let metadata = serde_json::to_vec(&Lock {
            point: self.point,
            parent: self.parent,
            logical: Cow::Borrowed(&self.logical),
            tables: Cow::Borrowed(&self.tables),
            descriptor: self.fingerprint(),
            body_hash: self.body_hash,
            body_len: self.bytes.len(),
        })
        .expect("schema lock metadata serializes");
        let mut bytes = Vec::with_capacity(LOCK_HEADER_LEN + metadata.len() + self.bytes.len());
        bytes.extend(LOCK_MAGIC);
        bytes.extend((metadata.len() as u64).to_le_bytes());
        bytes.extend(metadata);
        bytes.extend(self.bytes.as_ref());
        bytes
    }

    /// Mount the current descriptor from a generated lock.
    ///
    /// This checks the descriptor and reads the length of the history body
    /// without replaying the operations. Create, migration, and explicit
    /// history audit verify the history body before using it.
    pub fn from_lock(bytes: &'static [u8]) -> Result<Self, HistoryError> {
        let (lock, body) = decode(bytes)?;
        lock.mount(Cow::Borrowed(body))
    }

    /// Check that generation preserved every byte fixed by an existing lock.
    ///
    /// Call this against the previous generated lock before replacing it.
    /// This permits identical history or an extension of the same lineage.
    pub fn verify_append(&self, previous: &Self) -> Result<(), HistoryError> {
        if self.point.lineage == previous.point.lineage
            && ((self.point == previous.point && self.fingerprint() == previous.fingerprint())
                || self.point.version > previous.point.version)
            && self.bytes.starts_with(&previous.bytes)
            && self.body_is_valid()
            && previous.body_is_valid()
        {
            Ok(())
        } else {
            Err(HistoryError::RewrittenHistory)
        }
    }

    pub(super) fn resume_builder(&mut self) -> Result<(), HistoryError> {
        if self.builder_hash.is_some() {
            return Ok(());
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(self.bytes.as_ref());
        if hasher.finalize().as_bytes() != &self.body_hash {
            return Err(HistoryError::InvalidLock);
        }
        let mut body = self.bytes.as_ref();
        let mut last_record: Option<[u8; 32]> = None;
        let mut records = HashSet::new();
        let mut objects = HashSet::new();
        while !body.is_empty() {
            let record_len = read_size(&mut body)?;
            let record = read(&mut body, record_len)?;
            let mut fields = record;
            let domain_len = read_size(&mut fields)?;
            let domain = read(&mut fields, domain_len)?;
            match last_record {
                None if domain == b"vitreon.schema.root.v1"
                    && fields.starts_with(&self.point.lineage) => {}
                Some(last) if migration_domain(domain) && fields.starts_with(&last) => {}
                _ => return Err(HistoryError::InvalidLock),
            }
            let id: [u8; 32] = Sha256::digest(record).into();
            if !records.insert(id) {
                return Err(HistoryError::IdentityCollision);
            }
            last_record = Some(id);
            let count = read_size(&mut body)?;
            for _ in 0..count {
                let id = ObjectId(read(&mut body, 32)?.try_into().unwrap());
                if !objects.insert(id) {
                    return Err(HistoryError::IdentityCollision);
                }
            }
            let fills = read_size(&mut body)?;
            read(&mut body, fills)?;
            if read_size(&mut body)? != fills {
                return Err(HistoryError::InvalidLock);
            }
            read(&mut body, 32)?;
        }
        if last_record != Some(self.point.record)
            || self.tables.values().any(|table| {
                !objects.contains(&table.id)
                    || table.columns.values().any(|id| !objects.contains(id))
            })
        {
            return Err(HistoryError::InvalidLock);
        }
        self.records = records;
        self.objects = objects;
        self.builder_hash = Some(hasher);
        Ok(())
    }

    pub(crate) fn migration_fills(&self) -> Result<BTreeMap<ObjectId, Value>, HistoryError> {
        self.migration_data()
            .map(|(fills, _)| fills.into_iter().collect())
    }

    pub(super) fn migration_transforms(
        &self,
        previous: &Self,
    ) -> Result<Vec<TransformSpec>, HistoryError> {
        let mut appended = self
            .bytes
            .get(previous.bytes.len()..)
            .ok_or(HistoryError::InvalidLock)?;
        let record_len = read_size(&mut appended)?;
        let record = read(&mut appended, record_len)?;
        let mut fields = record;
        let domain_len = read_size(&mut fields)?;
        let domain = read(&mut fields, domain_len)?;
        let (_, transforms) = self.migration_data()?;
        let valid = match domain {
            b"vitreon.schema.migration.v1" => transforms.is_empty(),
            b"vitreon.schema.migration.v2" => {
                !transforms.is_empty() && record.ends_with(&transform_contract(&transforms))
            }
            _ => false,
        };
        if valid {
            Ok(transforms)
        } else {
            Err(HistoryError::InvalidLock)
        }
    }

    fn migration_data(&self) -> Result<MigrationData, HistoryError> {
        let end = self
            .bytes
            .len()
            .checked_sub(40)
            .ok_or(HistoryError::InvalidLock)?;
        let mut size = &self.bytes[end..];
        let len = read_size(&mut size)?;
        let start = end.checked_sub(len).ok_or(HistoryError::InvalidLock)?;
        let payload = &self.bytes[start..end];
        if let Ok(fills) = serde_json::from_slice::<Vec<(ObjectId, Value)>>(payload) {
            Ok((fills, Vec::new()))
        } else {
            serde_json::from_slice(payload).map_err(|_| HistoryError::InvalidLock)
        }
    }
}

fn migration_domain(domain: &[u8]) -> bool {
    matches!(
        domain,
        b"vitreon.schema.migration.v1" | b"vitreon.schema.migration.v2"
    )
}

impl Lock<'_> {
    fn mount(self, body: Cow<'static, [u8]>) -> Result<SchemaHistory, HistoryError> {
        let history = SchemaHistory {
            point: self.point,
            parent: self.parent,
            logical: self.logical.into_owned(),
            tables: self.tables.into_owned(),
            bindings: HashMap::new(),
            objects: HashSet::new(),
            records: HashSet::new(),
            created: Vec::new(),
            bytes: body,
            body_hash: self.body_hash,
            builder_hash: None,
        };
        if !history.valid_descriptor(self.descriptor) {
            return Err(HistoryError::InvalidLock);
        }
        Ok(history)
    }
}

fn read<'a>(bytes: &mut &'a [u8], len: usize) -> Result<&'a [u8], HistoryError> {
    let (front, rest) = bytes
        .split_at_checked(len)
        .ok_or(HistoryError::InvalidLock)?;
    *bytes = rest;
    Ok(front)
}

fn read_size(bytes: &mut &[u8]) -> Result<usize, HistoryError> {
    usize::try_from(u64::from_le_bytes(read(bytes, 8)?.try_into().unwrap()))
        .map_err(|_| HistoryError::InvalidLock)
}

fn decode(bytes: &[u8]) -> Result<(Lock<'_>, &[u8]), HistoryError> {
    let (header, payload) = bytes
        .split_at_checked(LOCK_HEADER_LEN)
        .ok_or(HistoryError::InvalidLock)?;
    if &header[..8] != LOCK_MAGIC {
        return Err(HistoryError::InvalidLock);
    }
    let len = usize::try_from(u64::from_le_bytes(header[8..].try_into().unwrap()))
        .map_err(|_| HistoryError::InvalidLock)?;
    let (metadata, body) = payload
        .split_at_checked(len)
        .ok_or(HistoryError::InvalidLock)?;
    let lock: Lock<'_> = serde_json::from_slice(metadata).map_err(|_| HistoryError::InvalidLock)?;
    if lock.body_len != body.len() || !body.ends_with(&lock.descriptor) {
        return Err(HistoryError::InvalidLock);
    }
    Ok((lock, body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Schema, Table, Uuid};

    #[derive(Table)]
    struct Item {
        id: i64,
    }

    #[derive(Schema)]
    #[allow(dead_code)]
    struct Shop {
        item: Item,
    }

    #[test]
    fn duplicate_map_entries_are_rejected_before_history_validation() {
        let lineage = Uuid::from_bytes([0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1]);
        let history = SchemaHistory::initial::<Shop>(lineage, 1).unwrap();
        let lock = history.encode_lock();
        let metadata_len = u64::from_le_bytes(lock[8..16].try_into().unwrap()) as usize;
        let (metadata, body) = lock[LOCK_HEADER_LEN..].split_at(metadata_len);
        let metadata: serde_json::Value = serde_json::from_slice(metadata).unwrap();
        let text = serde_json::to_string(&metadata).unwrap();
        for (name, value) in [
            ("item", &metadata["logical"]["tables"]["item"]),
            ("item", &metadata["tables"]["item"]),
            (
                "id",
                &metadata["logical"]["tables"]["item"]["columns"]["id"],
            ),
            ("id", &metadata["tables"]["item"]["columns"]["id"]),
        ] {
            let entry = format!("\"{name}\":{}", serde_json::to_string(value).unwrap());
            assert_eq!(text.matches(&entry).count(), 1);
            let text = text.replacen(&entry, &format!("{entry},{entry}"), 1);
            let mut duplicated = Vec::new();
            duplicated.extend(LOCK_MAGIC);
            duplicated.extend((text.len() as u64).to_le_bytes());
            duplicated.extend(text.as_bytes());
            duplicated.extend(body);
            // The repeated entry has the same value, so an overwriting map
            // decoder would leave a valid descriptor and unchanged body.
            assert!(matches!(
                decode(&duplicated),
                Err(HistoryError::InvalidLock)
            ));
        }
    }

    #[test]
    fn a_layout_with_duplicate_names_cannot_become_a_lossy_history() {
        use crate::{SchemaError, StoredTable, persistent::Layout};
        #[derive(Table)]
        struct Different {
            label: String,
        }

        let mut layout =
            Layout::unbound::<Shop>(&crate::membership::constraints::<Shop>(), true).unwrap();
        layout
            .tables
            .push(StoredTable::__new::<Different>("r#item").unwrap());
        assert_eq!(
            LogicalSchema::from_layout(&layout).err(),
            Some(SchemaError::DuplicateTableName("item".into()))
        );
    }

    #[test]
    fn a_lock_cannot_describe_noncanonical_or_duplicate_foreign_pairs() {
        use crate::persistent::{ConstraintDefinition, ConstraintKind};
        #[derive(Table)]
        struct Parent {
            #[vitreon(primary_key)]
            tenant: i64,
            #[vitreon(primary_key)]
            id: i64,
        }
        #[derive(Table)]
        #[vitreon(foreign_key((parent, tenant), (Parent::id, Parent::tenant)))]
        struct Child {
            tenant: i64,
            parent: i64,
        }
        #[derive(Schema)]
        #[allow(dead_code)]
        struct Root {
            child: Child,
            parent: Parent,
        }

        let lineage = Uuid::from_bytes([0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1]);
        let canonical = SchemaHistory::initial::<Root>(lineage, 1).unwrap();
        for duplicate in [false, true] {
            let mut history = canonical.clone();
            let mut reversed = history.logical.constraints[0].clone();
            reversed.columns.reverse();
            if let ConstraintKind::Foreign { columns, .. } = &mut reversed.kind {
                columns.reverse();
            }
            if duplicate {
                history.logical.constraints.push(reversed);
                history
                    .logical
                    .constraints
                    .sort_by(ConstraintDefinition::compare);
            } else {
                history.logical.constraints[0] = reversed;
            }

            // Repair the descriptor commitment and body checksum, so decoding
            // fails on the logical constraint structure rather than framing.
            let descriptor = history.fingerprint();
            let body = history.bytes.to_mut();
            let footer = body.len() - descriptor.len();
            body[footer..].copy_from_slice(&descriptor);
            history.body_hash = *blake3::hash(body).as_bytes();
            let lock = Box::leak(history.encode_lock().into_boxed_slice());
            assert!(matches!(
                SchemaHistory::from_lock(lock),
                Err(HistoryError::InvalidLock)
            ));
        }
    }

    #[test]
    fn a_repaired_descriptor_checksum_cannot_replace_a_recorded_identity() {
        let lineage = Uuid::from_bytes([0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1]);
        let mut history = SchemaHistory::initial::<Shop>(lineage, 1).unwrap();
        history.tables.get_mut("item").unwrap().id = ObjectId([7; 32]);
        let lock = Box::leak(history.encode_lock().into_boxed_slice());
        assert!(matches!(
            SchemaHistory::from_lock(lock),
            Err(HistoryError::InvalidLock)
        ));
    }
}
