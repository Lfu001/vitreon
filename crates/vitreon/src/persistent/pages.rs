use std::{collections::HashMap, sync::Arc};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use vitreon_storage::SnapshotReader;

use crate::{
    EncodedRow, EncodedScalar, EvalRow, ExecutionError, StorageError, concurrency::RowId,
    persistent_scalar::Value,
};

use super::StoredColumn;

const FANOUT: usize = 32;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) struct Page {
    offset: u64,
    len: u64,
    hash: [u8; 32],
}

impl Page {
    pub(super) fn write<T: Serialize>(bytes: &mut Vec<u8>, data: &T) -> Self {
        let offset = bytes.len();
        serde_json::to_writer(&mut *bytes, data).expect("page values are serializable");
        let page = &bytes[offset..];
        Self {
            offset: offset as u64,
            len: page.len() as u64,
            hash: *blake3::hash(page).as_bytes(),
        }
    }

    pub(super) fn read<T: DeserializeOwned>(
        self,
        reader: &SnapshotReader,
    ) -> Result<T, StorageError> {
        let bytes = reader.page(self.offset, self.len, self.hash)?;
        serde_json::from_slice(&bytes)
            .map_err(|_| reader.corruption("invalid snapshot page").into())
    }
}

#[derive(Serialize, Deserialize)]
enum Node<K, V> {
    Leaf(Vec<(K, V)>),
    Branch(Vec<(K, Page)>),
}

fn write_tree<K: Ord + Clone + Serialize, V: Clone + Serialize>(
    bytes: &mut Vec<u8>,
    items: &[(K, V)],
) -> Option<Page> {
    if items.is_empty() {
        return None;
    }
    let mut level: Vec<_> = items
        .chunks(FANOUT)
        .map(|chunk| {
            (
                chunk.last().unwrap().0.clone(),
                Page::write(bytes, &Node::Leaf(chunk.to_vec())),
            )
        })
        .collect();
    while level.len() > 1 {
        level = level
            .chunks(FANOUT)
            .map(|chunk| {
                (
                    chunk.last().unwrap().0.clone(),
                    Page::write(bytes, &Node::<K, V>::Branch(chunk.to_vec())),
                )
            })
            .collect();
    }
    Some(level[0].1)
}

fn find<K: Ord + DeserializeOwned, V: DeserializeOwned>(
    reader: &SnapshotReader,
    root: Option<Page>,
    key: &K,
) -> Result<Option<V>, StorageError> {
    let Some(mut page) = root else {
        return Ok(None);
    };
    loop {
        match page.read::<Node<K, V>>(reader)? {
            Node::Leaf(mut items) => {
                return Ok(items
                    .binary_search_by(|(item, _)| item.cmp(key))
                    .ok()
                    .map(|position| items.swap_remove(position).1));
            }
            Node::Branch(children) => {
                let position = children.partition_point(|(upper, _)| upper < key);
                let Some((_, child)) = children.get(position) else {
                    return Ok(None);
                };
                if child.offset >= page.offset {
                    return Err(reader
                        .corruption("snapshot tree child does not precede its parent")
                        .into());
                }
                page = *child;
            }
        }
    }
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
pub(super) struct ReceiptIndex(Option<Page>);

impl ReceiptIndex {
    pub(super) fn write(bytes: &mut Vec<u8>, ids: &[[u8; 16]]) -> Self {
        let mut items: Vec<_> = ids.iter().copied().zip(1_u64..).collect();
        items.sort_unstable_by_key(|(id, _)| *id);
        Self(write_tree(bytes, &items))
    }

    pub(super) fn contains(
        &self,
        reader: &SnapshotReader,
        id: [u8; 16],
    ) -> Result<bool, StorageError> {
        let Some(generation) = find(reader, self.0, &id)? else {
            return Ok(false);
        };
        reader.verify_receipt(generation, id)?;
        Ok(true)
    }
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
pub(super) struct MigrationReceipts(Option<Page>);

impl MigrationReceipts {
    pub(super) fn write(bytes: &mut Vec<u8>, receipts: &[[u8; 32]]) -> Self {
        let items: Vec<_> = receipts.iter().map(|&receipt| (receipt, ())).collect();
        Self(write_tree(bytes, &items))
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub(super) fn contains(
        &self,
        reader: &SnapshotReader,
        key: [u8; 32],
    ) -> Result<bool, StorageError> {
        Ok(find::<_, ()>(reader, self.0, &key)?.is_some())
    }

    pub(super) fn entries(&self, reader: &SnapshotReader) -> Result<Vec<[u8; 32]>, StorageError> {
        let mut nodes: Vec<_> = self.0.into_iter().collect();
        let mut receipts = Vec::new();
        while let Some(page) = nodes.pop() {
            match page.read::<Node<[u8; 32], ()>>(reader)? {
                Node::Leaf(entries) => receipts.extend(entries.into_iter().map(|(key, _)| key)),
                Node::Branch(children) => {
                    for (_, child) in children.into_iter().rev() {
                        if child.offset >= page.offset {
                            return Err(reader
                                .corruption("migration receipt child does not precede its parent")
                                .into());
                        }
                        nodes.push(child);
                    }
                }
            }
        }
        if !receipts.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(reader.corruption("invalid migration receipt index").into());
        }
        Ok(receipts)
    }
}

#[derive(Clone)]
pub(crate) enum RowIdentities {
    Ordinal(Arc<()>),
    Existing(Arc<[RowId]>),
}

impl RowIdentities {
    pub(crate) fn new() -> Self {
        Self::Ordinal(Arc::default())
    }

    fn row(&self, index: usize) -> RowId {
        match self {
            Self::Ordinal(namespace) => RowId::at(namespace.clone(), index),
            Self::Existing(ids) => ids[index].clone(),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct TablePages {
    count: usize,
    rows: Option<Page>,
    indexes: Vec<Option<Page>>,
}

impl TablePages {
    pub(super) fn len(&self) -> usize {
        self.count
    }

    pub(super) fn row_values(
        &self,
        reader: &SnapshotReader,
        index: usize,
    ) -> Result<Option<Vec<Value>>, StorageError> {
        if index >= self.count {
            return Ok(None);
        }
        let invalid =
            || StorageError::from(reader.corruption("row does not match its published layout"));
        let page: Page = find(reader, self.rows, &index)?.ok_or_else(invalid)?;
        let values: Vec<Value> = page.read(reader)?;
        if values.len() != self.indexes.len() {
            return Err(invalid());
        }
        Ok(Some(values))
    }

    pub(super) fn matches_columns(&self, count: usize) -> bool {
        self.indexes.len() == count && self.rows.is_some() == (self.count != 0)
    }

    pub(super) fn end(&self) -> Option<u64> {
        self.rows
            .iter()
            .chain(self.indexes.iter().flatten())
            .try_fold(0, |end, page| {
                Some(end.max(page.offset.checked_add(page.len)?))
            })
    }

    pub(super) fn write(bytes: &mut Vec<u8>, rows: &[EvalRow], columns: &[StoredColumn]) -> Self {
        let mut indexes = vec![HashMap::<_, Vec<usize>>::new(); columns.len()];
        let mut order: Vec<_> = (0..columns.len()).collect();
        order.sort_by_key(|&runtime| columns[runtime].disk_index);
        let row_pages: Vec<_> = rows
            .iter()
            .enumerate()
            .map(|(position, row)| {
                let fields = row.get::<EncodedRow>();
                let values: Vec<_> = order
                    .iter()
                    .map(|&runtime| fields[runtime].persistent_value())
                    .collect();
                for (index, value) in indexes.iter_mut().zip(&values) {
                    if !matches!(value, Value::Null) {
                        index.entry(value_hash(value)).or_default().push(position);
                    }
                }
                (position, Page::write(bytes, &values))
            })
            .collect();
        let row_root = write_tree(bytes, &row_pages);
        let indexes = indexes
            .into_iter()
            .map(|index| {
                let mut entries: Vec<_> = index.into_iter().collect();
                entries.sort_unstable_by_key(|(key, _)| *key);
                let pages: Vec<_> = entries
                    .into_iter()
                    .map(|(key, positions)| {
                        let count = positions.len();
                        let entries: Vec<_> = positions.into_iter().enumerate().collect();
                        let root = write_tree(bytes, &entries);
                        (key, MatchPages { count, root })
                    })
                    .collect();
                write_tree(bytes, &pages)
            })
            .collect();
        Self {
            count: rows.len(),
            rows: row_root,
            indexes,
        }
    }
}

#[derive(Clone)]
pub(crate) struct StoredRows {
    pages: Arc<TablePages>,
    reader: SnapshotReader,
    columns: Arc<[StoredColumn]>,
    identities: RowIdentities,
}

impl StoredRows {
    pub(super) fn new(
        pages: TablePages,
        reader: SnapshotReader,
        columns: Arc<[StoredColumn]>,
        identities: RowIdentities,
    ) -> Self {
        Self {
            pages: Arc::new(pages),
            reader,
            columns,
            identities,
        }
    }

    pub(crate) fn identities(&self) -> RowIdentities {
        self.identities.clone()
    }

    pub(crate) fn rebind(&self, columns: Arc<[StoredColumn]>) -> Self {
        Self {
            columns,
            ..self.clone()
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.pages.count
    }

    pub(crate) fn row(&self, index: usize) -> Result<Option<EvalRow>, ExecutionError> {
        let Some(mut values) = self.pages.row_values(&self.reader, index)? else {
            return Ok(None);
        };
        let invalid = || {
            StorageError::from(
                self.reader
                    .corruption("row does not match its published layout"),
            )
        };
        let values = self
            .columns
            .iter()
            .map(|column| {
                let value = std::mem::replace(&mut values[column.disk_index], Value::Null);
                (column.decode)(value)
            })
            .collect::<Option<EncodedRow>>()
            .ok_or_else(invalid)?;
        let id = self.identities.row(index);
        Ok(Some(EvalRow::indexed_table(values, id)))
    }

    pub(crate) fn positions(
        &self,
        column: usize,
        value: &EncodedScalar,
    ) -> Result<LookupPositions, ExecutionError> {
        let root = self.pages.indexes[self.columns[column].disk_index];
        let key = value_hash(&value.persistent_value());
        let Some(pages): Option<MatchPages> = find(&self.reader, root, &key)? else {
            return Ok(LookupPositions::default());
        };
        Ok(LookupPositions::Stored(StoredPositions {
            pages,
            reader: self.reader.clone(),
            table_rows: self.pages.count,
        }))
    }
}

pub(crate) enum LookupPositions {
    Loaded(Arc<Vec<usize>>),
    Stored(StoredPositions),
}

impl Default for LookupPositions {
    fn default() -> Self {
        Self::Loaded(Arc::default())
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct MatchPages {
    count: usize,
    root: Option<Page>,
}

pub(crate) struct StoredPositions {
    pages: MatchPages,
    reader: SnapshotReader,
    table_rows: usize,
}

impl LookupPositions {
    pub(crate) fn at(&self, index: usize) -> Result<Option<usize>, ExecutionError> {
        match self {
            Self::Loaded(positions) => Ok(positions.get(index).copied()),
            Self::Stored(stored) if index >= stored.pages.count => Ok(None),
            Self::Stored(stored) => {
                let position: Option<usize> = find(&stored.reader, stored.pages.root, &index)?;
                if position.is_none_or(|position| position >= stored.table_rows) {
                    return Err(StorageError::from(
                        stored.reader.corruption("invalid equality lookup position"),
                    )
                    .into());
                }
                Ok(position)
            }
        }
    }
}

fn value_hash(value: &Value) -> [u8; 32] {
    let bytes = serde_json::to_vec(value).expect("scalar is serializable");
    *blake3::hash(&bytes).as_bytes()
}
