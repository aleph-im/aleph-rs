//! Reading dag-pb blocks: the nodes of files and folders.
//!
//! Reference: <https://ipld.io/specs/codecs/dag-pb/spec/>

use crate::cid::{BinaryCid, read_binary_cid};
use crate::wire::{Fields, Malformed, Value};

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DagPbError {
    #[error("malformed protobuf")]
    MalformedProtobuf,
    #[error("unknown, repeated or misplaced field")]
    UnexpectedField,
    #[error("link without a CID")]
    MissingCid,
    #[error("link with a malformed CID")]
    MalformedCid,
}

impl From<Malformed> for DagPbError {
    fn from(_: Malformed) -> Self {
        Self::MalformedProtobuf
    }
}

/// A link of a [`PbNode`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PbLink<'a> {
    pub cid: BinaryCid,
    /// Empty when the link has none. Bytes and not text: kubo makes folders
    /// with file names that are not UTF-8.
    pub name: &'a [u8],
    /// Size of all the blocks under the link, as whoever made the node tells
    /// it. Nothing proves it.
    pub size: Option<u64>,
}

/// A dag-pb node, read without copying its data.
///
/// The links can take 30 times the memory of the bytes they are read from: bound the size of blocks that come from an untrusted source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PbNode<'a> {
    links: Vec<PbLink<'a>>,
    data: Option<&'a [u8]>,
}

impl<'a> PbNode<'a> {
    /// Reads a block, as strictly as the specification asks: no unknown field,
    /// none twice, those of a link in order, the links together.
    ///
    /// The data may come before the links as well as after them: the
    /// specification asks to accept both. It says nothing of numbers written
    /// longer than needed, which kubo accepts, so they are accepted here.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, DagPbError> {
        let mut node = Self {
            links: Vec::new(),
            data: None,
        };
        let mut links_ended = false;
        let mut fields = Fields::new(bytes);
        while let Some(field) = fields.next()? {
            match field {
                (2, Value::Bytes(link)) if !links_ended => node.links.push(PbLink::parse(link)?),
                (1, Value::Bytes(data)) if node.data.is_none() => {
                    node.data = Some(data);
                    links_ended = !node.links.is_empty();
                }
                _ => return Err(DagPbError::UnexpectedField),
            }
        }
        Ok(node)
    }

    /// The links, in the order of the block.
    pub fn links(&self) -> &[PbLink<'a>] {
        &self.links
    }

    /// The data: for files and folders, what
    /// [`UnixFs::parse`](crate::unixfs::UnixFs::parse) reads.
    pub fn data(&self) -> Option<&'a [u8]> {
        self.data
    }
}

impl<'a> PbLink<'a> {
    fn parse(bytes: &'a [u8]) -> Result<Self, DagPbError> {
        let (mut cid, mut name, mut size) = (None, &[][..], None);
        let mut last = 0;
        let mut fields = Fields::new(bytes);
        while let Some((number, value)) = fields.next()? {
            // Refuses a field that is repeated and one out of order.
            if number <= last {
                return Err(DagPbError::UnexpectedField);
            }
            last = number;
            match (number, value) {
                (1, Value::Bytes(mut hash)) => {
                    cid = read_binary_cid(&mut hash).filter(|_| hash.is_empty());
                    if cid.is_none() {
                        return Err(DagPbError::MalformedCid);
                    }
                }
                (2, Value::Bytes(bytes)) => name = bytes,
                (3, Value::Number(number)) => size = Some(number),
                _ => return Err(DagPbError::UnexpectedField),
            }
        }
        Ok(Self {
            cid: cid.ok_or(DagPbError::MissingCid)?,
            name,
            size,
        })
    }
}
