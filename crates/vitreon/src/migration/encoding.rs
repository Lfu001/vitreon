use sha2::{Digest, Sha256};

use crate::persistent::{ConstraintDefinition, ConstraintKind};

use super::LogicalTable;

// The encoding uses distinct length-prefixed domains, one-byte tags, little-endian
// integers, and length-prefixed UTF-8 strings and counts. Tables and columns
// are name-sorted. Constraints use their canonical identities and foreign keys
// retain the order of paired columns. Operations retain their recorded order.
pub(crate) struct Encoding(pub(super) Vec<u8>);

impl Encoding {
    pub(crate) fn new(domain: &[u8]) -> Self {
        let mut bytes = Self(Vec::new());
        bytes.bytes(domain);
        bytes
    }

    pub(crate) fn raw(&mut self, bytes: &[u8]) {
        self.0.extend(bytes);
    }

    pub(crate) fn tag(&mut self, tag: u8) {
        self.0.push(tag);
    }

    pub(crate) fn u64(&mut self, value: u64) {
        self.raw(&value.to_le_bytes());
    }

    pub(crate) fn bytes(&mut self, bytes: &[u8]) {
        self.u64(bytes.len() as u64);
        self.raw(bytes);
    }

    pub(crate) fn string(&mut self, value: &str) {
        self.bytes(value.as_bytes());
    }

    fn strings(&mut self, values: &[String]) {
        self.u64(values.len() as u64);
        for value in values {
            self.string(value);
        }
    }

    pub(super) fn table(&mut self, table: &LogicalTable) {
        self.u64(table.columns.len() as u64);
        for (name, ty) in &table.columns {
            self.string(name);
            ty.encode_history(self);
        }
        self.strings(&table.key);
    }

    pub(super) fn constraints(&mut self, values: &[ConstraintDefinition]) {
        self.u64(values.len() as u64);
        for constraint in values {
            self.string(&constraint.table);
            self.strings(&constraint.columns);
            match &constraint.kind {
                ConstraintKind::Unique => self.tag(0),
                ConstraintKind::Foreign { table, columns } => {
                    self.tag(1);
                    self.string(table);
                    self.strings(columns);
                }
                ConstraintKind::Check { fingerprint, .. } => {
                    self.tag(2);
                    self.raw(fingerprint);
                }
            }
        }
    }

    pub(crate) fn digest(&self) -> [u8; 32] {
        Sha256::digest(&self.0).into()
    }
}
