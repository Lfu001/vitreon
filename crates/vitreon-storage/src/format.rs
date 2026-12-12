use crate::RequestId;

pub(crate) const STORE_MAGIC_PREFIX: &[u8; 6] = b"VITRDB";
const MAGIC: &[u8; 8] = b"VITRDB04";
const HEADER_SIZE: usize = 136;
pub(crate) const MANIFEST_SIZE: usize = HEADER_SIZE + blake3::OUT_LEN;
pub(crate) const REQUEST_SIZE: usize = 16;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Manifest {
    pub generation: u64,
    pub payload_len: u64,
    pub payload_hash: blake3::Hash,
    pub requests_hash: blake3::Hash,
    pub catalog_len: u64,
    pub catalog_hash: blake3::Hash,
    pub receipt_count: u64,
}

#[derive(Debug)]
pub(crate) enum ManifestError {
    Digest,
    Extent,
    Unsupported,
}

impl Manifest {
    pub fn new(generation: u64, payload: &[u8], catalog_len: usize, requests: &Requests) -> Self {
        Self {
            generation,
            payload_len: payload.len() as u64,
            payload_hash: blake3::hash(payload),
            requests_hash: blake3::hash(requests.bytes()),
            catalog_len: catalog_len as u64,
            catalog_hash: blake3::hash(&payload[payload.len() - catalog_len..]),
            receipt_count: (requests.bytes().len() / REQUEST_SIZE) as u64,
        }
    }

    pub fn forked(prefix_len: u64, mut hash: blake3::Hasher, catalog: &[u8]) -> Option<Self> {
        hash.update(catalog);
        let payload_len = prefix_len.checked_add(catalog.len() as u64)?;
        let manifest = Self {
            generation: 0,
            payload_len,
            payload_hash: hash.finalize(),
            requests_hash: blake3::hash(&[]),
            catalog_len: catalog.len() as u64,
            catalog_hash: blake3::hash(catalog),
            receipt_count: 0,
        };
        manifest.snapshot_len()?;
        Some(manifest)
    }

    pub fn encode(&self) -> [u8; MANIFEST_SIZE] {
        let mut bytes = [0; MANIFEST_SIZE];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..16].copy_from_slice(&self.generation.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.payload_len.to_le_bytes());
        bytes[24..56].copy_from_slice(self.payload_hash.as_bytes());
        bytes[56..88].copy_from_slice(self.requests_hash.as_bytes());
        bytes[88..96].copy_from_slice(&self.catalog_len.to_le_bytes());
        bytes[96..128].copy_from_slice(self.catalog_hash.as_bytes());
        bytes[128..136].copy_from_slice(&self.receipt_count.to_le_bytes());
        let digest = blake3::hash(&bytes[..HEADER_SIZE]);
        bytes[HEADER_SIZE..].copy_from_slice(digest.as_bytes());
        bytes
    }

    pub fn decode(bytes: &[u8; MANIFEST_SIZE]) -> Result<Self, ManifestError> {
        if bytes[HEADER_SIZE..] != blake3::hash(&bytes[..HEADER_SIZE]).as_bytes()[..] {
            return Err(ManifestError::Digest);
        }
        if &bytes[..8] != MAGIC {
            return Err(ManifestError::Unsupported);
        }

        let manifest = Self {
            generation: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            payload_len: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            payload_hash: blake3::Hash::from_bytes(bytes[24..56].try_into().unwrap()),
            requests_hash: blake3::Hash::from_bytes(bytes[56..88].try_into().unwrap()),
            catalog_len: u64::from_le_bytes(bytes[88..96].try_into().unwrap()),
            catalog_hash: blake3::Hash::from_bytes(bytes[96..128].try_into().unwrap()),
            receipt_count: u64::from_le_bytes(bytes[128..136].try_into().unwrap()),
        };
        if manifest.catalog_len > manifest.payload_len
            || manifest.receipt_count > manifest.generation
            || manifest.snapshot_len().is_none()
        {
            return Err(ManifestError::Extent);
        }
        Ok(manifest)
    }

    pub fn slot(&self) -> u8 {
        (self.generation % 2) as u8
    }

    pub fn immediately_precedes(&self, later: &Self) -> bool {
        self.generation.checked_add(1) == Some(later.generation)
    }

    pub fn requests_len(&self) -> u64 {
        self.receipt_count * REQUEST_SIZE as u64
    }

    fn snapshot_len(&self) -> Option<u64> {
        let receipts = self.receipt_count.checked_mul(REQUEST_SIZE as u64)?;
        self.payload_len
            .checked_add(receipts)?
            .checked_add(MANIFEST_SIZE as u64)
    }

    pub fn matches_snapshot_len(&self, len: u64) -> bool {
        self.snapshot_len() == Some(len)
    }
}

#[derive(Default)]
pub(crate) struct Requests(Vec<u8>);

impl Requests {
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn push(&mut self, request: RequestId) {
        self.0.extend_from_slice(&request.0.to_le_bytes());
    }

    pub fn generation_of(&self, request: RequestId) -> Option<u64> {
        let id = request.0.to_le_bytes();
        self.0
            .as_chunks::<REQUEST_SIZE>()
            .0
            .iter()
            .position(|bytes| *bytes == id)
            .map(|position| position as u64 + 1)
    }
}
