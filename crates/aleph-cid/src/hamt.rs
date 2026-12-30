//! Reading sharded folders: finding one name, and listing all of them.
//!
//! A large folder is a tree of shards (a HAMT), each a block. The bits of the
//! hash of a name say in which slot it is at each level.
//!
//! This crate has no async code and does not know where blocks are, so
//! [`Lookup`] and [`Listing`] only say which block they want next, and the
//! caller reads it, from memory, a disk or the network:
//!
//! ```
//! # use aleph_cid::{cid::BinaryCid, hamt::{HamtError, Lookup}};
//! # fn read_block(_: &BinaryCid) -> Vec<u8> { vec![] }
//! # fn find(folder: BinaryCid) -> Result<(), HamtError> {
//! let mut lookup = Lookup::new(folder, "photo.jpg");
//! while let Some(cid) = lookup.wanted() {
//!     lookup.feed(&read_block(&cid))?;
//! }
//! let entry = lookup.found();
//! # Ok(())
//! # }
//! ```
//!
//! The blocks are not checked against their CID: do it before, with
//! [`verify_block`](crate::verify::verify_block), when the source is untrusted.
//!
//! A shard is accepted only when its bitfield and its links agree. Every fanout
//! that kubo reads is accepted: the powers of two from 8 to 1024.

use crate::cid::BinaryCid;
use crate::dag_pb::{DagPbError, PbNode};
use crate::folder_hash::{HAMT_HASH_TYPE, hamt_hash_name};
use crate::unixfs::{UnixFs, UnixFsError, UnixFsKind};
use crate::verify::DAG_PB_CODEC;

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HamtError {
    #[error("invalid dag-pb node: {0}")]
    Node(#[from] DagPbError),
    #[error("invalid UnixFS data: {0}")]
    UnixFs(#[from] UnixFsError),
    #[error("not a part of a sharded folder")]
    NotAShard,
    #[error("sharded with an unsupported hash")]
    UnsupportedHash,
    #[error("sharded with an unsupported fanout")]
    UnsupportedFanout,
    #[error("the bitfield and the links of a shard differ")]
    LinksMismatch,
    #[error("a name is in a slot that is not its own")]
    MisplacedName,
    #[error("a shard below the root is empty")]
    EmptyShard,
    #[error("shards deeper than the hash of a name")]
    TooDeep,
    #[error("no block was wanted")]
    NotWanted,
}

/// A file or a folder inside a sharded folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HamtEntry {
    /// The name, without the slot that the shard writes before it.
    pub name: Vec<u8>,
    pub cid: BinaryCid,
    /// As [`PbLink::size`](crate::dag_pb::PbLink::size).
    pub size: Option<u64>,
}

/// A shard to read, and the slots that lead to it.
#[derive(Debug, Clone, Copy)]
struct Place {
    cid: BinaryCid,
    /// How many bits of the hash were used above it.
    depth: u32,
    /// These bits: the names below all have a hash that begins with them.
    path: u64,
}

/// What a slot of a shard holds.
enum Slot {
    Entry(HamtEntry),
    Shard(Place),
}

impl Place {
    fn root(cid: BinaryCid) -> Self {
        Self {
            cid,
            depth: 0,
            path: 0,
        }
    }

    /// Reads the shard that is here: the slots that are taken, in order.
    ///
    /// The `path` of each is that of the shard and its own slot. All use
    /// `depth` bits: the second value returned.
    fn read(&self, block: &[u8]) -> Result<(Vec<(u64, Slot)>, u32), HamtError> {
        if self.cid.codec() != DAG_PB_CODEC {
            return Err(HamtError::NotAShard);
        }
        let node = PbNode::parse(block)?;
        let shard = UnixFs::parse(node.data().ok_or(HamtError::NotAShard)?)?;
        if shard.kind != UnixFsKind::HamtShard {
            return Err(HamtError::NotAShard);
        }
        if shard.hash_type != Some(HAMT_HASH_TYPE) {
            return Err(HamtError::UnsupportedHash);
        }
        let fanout = shard
            .fanout
            .filter(|n| n.is_power_of_two() && (8..=1024).contains(n))
            .ok_or(HamtError::UnsupportedFanout)?;
        let depth = self.depth + fanout.trailing_zeros();
        if depth > u64::BITS {
            return Err(HamtError::TooDeep);
        }
        // An empty shard is an empty folder. Below the root nobody writes one,
        // and refusing them bounds a listing: see `Listing`.
        if self.depth > 0 && node.links().is_empty() {
            return Err(HamtError::EmptyShard);
        }

        // The bitfield is one big-endian number, without its first zeros.
        let bitfield = shard.data.unwrap_or_default();
        if bitfield.len() as u64 * 8 > fanout {
            return Err(HamtError::LinksMismatch);
        }
        let taken = bitfield.iter().rev().enumerate().flat_map(|(i, byte)| {
            (0..8)
                .filter(move |bit| byte & (1 << bit) != 0)
                .map(move |bit| i as u64 * 8 + bit)
        });
        let hex_digits = format!("{:X}", fanout - 1).len();

        let mut links = node.links().iter();
        let mut slots = Vec::new();
        for slot in taken {
            let link = links.next().ok_or(HamtError::LinksMismatch)?;
            let name = link
                .name
                .strip_prefix(format!("{slot:0hex_digits$X}").as_bytes())
                .ok_or(HamtError::LinksMismatch)?;
            let path = self.path * fanout + slot;
            let held = if name.is_empty() {
                Slot::Shard(Place {
                    cid: link.cid,
                    depth,
                    path,
                })
            } else {
                Slot::Entry(HamtEntry {
                    name: name.to_vec(),
                    cid: link.cid,
                    size: link.size,
                })
            };
            slots.push((path, held));
        }
        if links.next().is_some() {
            return Err(HamtError::LinksMismatch);
        }
        Ok((slots, depth))
    }
}

/// The first `depth` bits of a hash, 1 to 64.
fn first_bits(hash: u64, depth: u32) -> u64 {
    hash >> (u64::BITS - depth)
}

/// Finds one name in a sharded folder. It reads one block for each level.
#[derive(Debug, Clone)]
pub struct Lookup {
    name: Vec<u8>,
    hash: u64,
    wanted: Option<Place>,
    found: Option<HamtEntry>,
}

impl Lookup {
    /// `root` is the CID of the folder.
    pub fn new(root: BinaryCid, name: impl AsRef<[u8]>) -> Self {
        let name = name.as_ref();
        Self {
            name: name.to_vec(),
            hash: hamt_hash_name(name),
            wanted: Some(Place::root(root)),
            found: None,
        }
    }

    /// The block to give to [`feed`](Self::feed), or `None` at the end.
    pub fn wanted(&self) -> Option<BinaryCid> {
        self.wanted.map(|place| place.cid)
    }

    /// Reads the block that was wanted. After an error it is still wanted.
    pub fn feed(&mut self, block: &[u8]) -> Result<(), HamtError> {
        let place = self.wanted.ok_or(HamtError::NotWanted)?;
        let (slots, depth) = place.read(block)?;
        let own = first_bits(self.hash, depth);
        self.wanted = None;
        match slots.into_iter().find(|(path, _)| *path == own) {
            Some((_, Slot::Shard(next))) => self.wanted = Some(next),
            Some((_, Slot::Entry(entry))) if entry.name == self.name => self.found = Some(entry),
            _ => {}
        }
        Ok(())
    }

    /// What has the name. `None` means that the folder does not have it only
    /// once no block is [`wanted`](Self::wanted).
    pub fn found(&self) -> Option<&HamtEntry> {
        self.found.as_ref()
    }
}

/// Lists a sharded folder, one shard at a time.
///
/// Each name is checked to be in its own slot. So what is listed can be found,
/// no name comes twice, and a few blocks that link to each other in all their
/// slots cannot make a listing of billions of steps: only one of the ways to a
/// name is right.
#[derive(Debug, Clone)]
pub struct Listing {
    /// The next one is last.
    wanted: Vec<Place>,
}

impl Listing {
    /// `root` is the CID of the folder.
    pub fn new(root: BinaryCid) -> Self {
        Self {
            wanted: vec![Place::root(root)],
        }
    }

    /// The block to give to [`feed`](Self::feed), or `None` at the end.
    pub fn wanted(&self) -> Option<BinaryCid> {
        self.wanted.last().map(|place| place.cid)
    }

    /// Reads the block that was wanted, and returns the entries that are in it.
    /// After an error it is still wanted.
    ///
    /// The entries come in the order of their hashes, not of their names.
    pub fn feed(&mut self, block: &[u8]) -> Result<Vec<HamtEntry>, HamtError> {
        let place = self.wanted.last().ok_or(HamtError::NotWanted)?;
        let (slots, depth) = place.read(block)?;
        let mut entries = Vec::new();
        let mut shards = Vec::new();
        for (path, slot) in slots {
            match slot {
                Slot::Shard(place) => shards.push(place),
                Slot::Entry(entry) => {
                    if first_bits(hamt_hash_name(&entry.name), depth) != path {
                        return Err(HamtError::MisplacedName);
                    }
                    entries.push(entry);
                }
            }
        }
        self.wanted.pop();
        self.wanted.extend(shards.into_iter().rev());
        Ok(entries)
    }
}
