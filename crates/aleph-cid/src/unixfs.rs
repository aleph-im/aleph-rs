//! Reading UnixFS: what the data of a dag-pb node says of a file or a folder.
//!
//! Reference: <https://specs.ipfs.tech/unixfs/>

use crate::wire::{Fields, Malformed, Value, uvarint};

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UnixFsError {
    #[error("malformed protobuf")]
    MalformedProtobuf,
    #[error("field of the wrong type")]
    UnexpectedField,
    #[error("no kind of node")]
    MissingKind,
    #[error("unknown kind of node: {0}")]
    UnknownKind(u64),
}

impl From<Malformed> for UnixFsError {
    fn from(_: Malformed) -> Self {
        Self::MalformedProtobuf
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnixFsKind {
    /// A piece of a file, as old programs wrote it. Read it as a `File`.
    Raw,
    Directory,
    File,
    /// Never used in practice.
    Metadata,
    Symlink,
    /// A part of a sharded folder: see [`hamt`](crate::hamt).
    HamtShard,
}

/// A UnixFS node. The sizes are those the block tells: nothing proves that the
/// blocks below agree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnixFs<'a> {
    pub kind: UnixFsKind,
    /// Of a file, the content that is in this node; of a symlink, its target;
    /// of a shard, which slots are taken.
    pub data: Option<&'a [u8]>,
    /// Size of the content of the file, all the links included.
    pub file_size: Option<u64>,
    /// How much of the content is under each link.
    pub block_sizes: Vec<u64>,
    /// Of a shard: the multihash code of the hash that places names.
    pub hash_type: Option<u64>,
    /// Of a shard: how many slots it has.
    pub fanout: Option<u64>,
}

impl<'a> UnixFs<'a> {
    /// Reads the data of a dag-pb node.
    ///
    /// UnixFS has no canonical form: as in any protobuf message, fields come in
    /// any order, the last of a repeated one counts, and unknown ones are
    /// skipped (kubo adds a mode and a time).
    pub fn parse(data: &'a [u8]) -> Result<Self, UnixFsError> {
        let mut kind = None;
        let mut node = Self {
            kind: UnixFsKind::Raw,
            data: None,
            file_size: None,
            block_sizes: Vec::new(),
            hash_type: None,
            fanout: None,
        };
        let mut fields = Fields::new(data);
        while let Some(field) = fields.next()? {
            match field {
                (1, Value::Number(number)) => {
                    kind = Some(match number {
                        0 => UnixFsKind::Raw,
                        1 => UnixFsKind::Directory,
                        2 => UnixFsKind::File,
                        3 => UnixFsKind::Metadata,
                        4 => UnixFsKind::Symlink,
                        5 => UnixFsKind::HamtShard,
                        other => return Err(UnixFsError::UnknownKind(other)),
                    });
                }
                (2, Value::Bytes(bytes)) => node.data = Some(bytes),
                (3, Value::Number(size)) => node.file_size = Some(size),
                (4, Value::Number(size)) => node.block_sizes.push(size),
                // Packed: protobuf asks to accept both forms.
                (4, Value::Bytes(mut sizes)) => {
                    while !sizes.is_empty() {
                        let (size, len) = uvarint(sizes)?.ok_or(Malformed)?;
                        node.block_sizes.push(size);
                        sizes = &sizes[len..];
                    }
                }
                (5, Value::Number(code)) => node.hash_type = Some(code),
                (6, Value::Number(fanout)) => node.fanout = Some(fanout),
                (1..=6, _) => return Err(UnixFsError::UnexpectedField),
                _ => {}
            }
        }
        node.kind = kind.ok_or(UnixFsError::MissingKind)?;
        Ok(node)
    }
}
