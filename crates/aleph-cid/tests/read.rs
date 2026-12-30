//! Reading what kubo wrote: dag-pb, UnixFS, sharded folders and CARs.
//!
//! The vectors in `tests/vectors/` and the CIDs below come from kubo 0.43.2,
//! through `tests/regen-read-vectors.sh`.

use aleph_cid::car::{
    CarBlock, CarDecoder, CarReader, InvalidCarFile, MAX_CAR_SECTION_BYTES, write_block_frame,
    write_carv1_header,
};
use aleph_cid::cid::{BinaryCid, Cid, to_v1};
use aleph_cid::dag_pb::{DagPbError, PbNode};
use aleph_cid::folder_hash::{NamedFile, build_folder_dag_from_roots};
use aleph_cid::hamt::{HamtEntry, HamtError, Listing, Lookup};
use aleph_cid::unixfs::{UnixFs, UnixFsError, UnixFsKind};
use aleph_cid::verify::{FileBlocks, verify_block};
use cid::multibase::Base;
use std::collections::{BTreeSet, HashMap};

const ONE_BLOCK: &str = "QmZULkCELmmk5XNfCgTnCyFgAVxBRBXyDHGGMVoLFLiXEN";
const LEVELS: &str = "bafybeiclpdwwzkfykacg3siux5qhirxpy6f7w5stnyhozxh3gnq7wqjdse";
const FOLDER: &str = "QmZohGLUqrukeSr4TGXNDXkdXG4P4FodTTqKBfCQpfxJJf";
const SHARDED: &str = "bafybeigxepgfhp5gfisoxyekl6wlfy5d5fpddnnnal65jyymhcgrnszr5a";
const SHARDED_8: &str = "bafybeiftxl72bxytlnzeqxcritvwov5tbgn3q5y5oqzktq7432azgaeoee";
const SHARDED_256: &str = "bafybeiadubgr66d45flycztq7gkif5vaxppfdklpmofrnaqrffnbyuciwq";
const SHARDED_1024: &str = "bafybeibdgblgc247crxgakiyp7dugoi6o5se7il5xexycf66g4xzfer7vi";

struct Vector {
    root: &'static str,
    car: &'static [u8],
    json: &'static str,
}

macro_rules! vector {
    ($root:expr, $name:literal) => {
        Vector {
            root: $root,
            car: include_bytes!(concat!("vectors/", $name, ".car")),
            json: include_str!(concat!("vectors/", $name, ".json")),
        }
    };
}

fn vectors() -> [Vector; 6] {
    [
        vector!(ONE_BLOCK, "one-block"),
        vector!(LEVELS, "levels"),
        vector!(FOLDER, "folder"),
        vector!(SHARDED_8, "sharded-8"),
        vector!(SHARDED_256, "sharded-256"),
        vector!(SHARDED_1024, "sharded-1024"),
    ]
}

type Blocks = HashMap<BinaryCid, Vec<u8>>;

fn cid(text: &str) -> BinaryCid {
    text.parse().unwrap()
}

fn read_car(car: &[u8]) -> Result<(Vec<BinaryCid>, Vec<CarBlock>), InvalidCarFile> {
    let mut reader = CarReader::new(car)?;
    let mut blocks = Vec::new();
    while let Some(block) = reader.next_block()? {
        blocks.push(block);
    }
    Ok((reader.roots().to_vec(), blocks))
}

fn blocks_of(vector: &Vector) -> Blocks {
    let (_, blocks) = read_car(vector.car).unwrap();
    blocks.into_iter().map(|b| (b.cid, b.data)).collect()
}

/// A protobuf field of bytes shorter than 128.
fn field(number: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![number << 3 | 2, bytes.len() as u8];
    out.extend_from_slice(bytes);
    out
}

/// A binary CID for links that are never followed.
fn some_cid() -> Vec<u8> {
    cid(ONE_BLOCK).to_bytes()
}

// === dag-pb ===

#[test]
fn dag_pb_reads_what_kubo_reads() {
    for vector in vectors() {
        let blocks = blocks_of(&vector);
        let expected: serde_json::Value = serde_json::from_str(vector.json).unwrap();
        let expected = expected.as_object().unwrap();
        let nodes = blocks.keys().filter(|cid| cid.codec() == 0x70).count();
        assert_eq!(nodes, expected.len());

        for (name, json) in expected {
            let node = PbNode::parse(&blocks[&cid(name)]).unwrap();
            let data = json["Data"]["/"]["bytes"].as_str().unwrap();
            assert_eq!(node.data().unwrap(), Base::Base64.decode(data).unwrap());
            let links = json["Links"].as_array().unwrap();
            assert_eq!(node.links().len(), links.len());
            for (link, json) in node.links().iter().zip(links) {
                assert_eq!(link.cid, cid(json["Hash"]["/"].as_str().unwrap()));
                // JSON has U+FFFD for the bytes that are not UTF-8.
                assert_eq!(json["Name"], *String::from_utf8_lossy(link.name));
                assert_eq!(link.size, json["Tsize"].as_u64());
            }
        }
    }
}

#[test]
fn dag_pb_keeps_names_that_are_not_utf8() {
    let blocks = blocks_of(&vector!(FOLDER, "folder"));
    let node = PbNode::parse(&blocks[&cid(FOLDER)]).unwrap();
    let names: Vec<&[u8]> = node.links().iter().map(|l| l.name).collect();
    assert_eq!(names, [&b"a.txt"[..], b"caf\xe9", b"link", b"sub"]);
}

#[test]
fn dag_pb_accepts_all_the_forms_of_the_specification() {
    let empty = PbNode::parse(b"").unwrap();
    assert!(empty.links().is_empty());
    assert_eq!(empty.data(), None);
    assert_eq!(
        PbNode::parse(&field(1, b"")).unwrap().data(),
        Some(&b""[..])
    );

    // Without a name and a size.
    let link = field(2, &field(1, &some_cid()));
    let bare = PbNode::parse(&link).unwrap();
    assert_eq!(bare.links()[0].name, b"");
    assert_eq!(bare.links()[0].size, None);

    // The specification asks to accept Data first too, and kubo does.
    let data = field(1, b"data");
    let last = [link.clone(), link.clone(), data.clone()].concat();
    let first = [data, link.clone(), link].concat();
    assert_eq!(
        PbNode::parse(&first).unwrap(),
        PbNode::parse(&last).unwrap()
    );
}

#[test]
fn dag_pb_refuses_what_the_specification_refuses() {
    use DagPbError::*;
    let hash = field(1, &some_cid());
    let name = field(2, b"name");
    let size = vec![3 << 3, 5];
    let link = field(2, &hash);
    let data = field(1, b"data");
    let mut trailing = some_cid();
    trailing.push(0);

    let cases: Vec<(&str, Vec<u8>, DagPbError)> = vec![
        ("no CID", field(2, &name), MissingCid),
        ("empty link", field(2, b""), MissingCid),
        ("bad CID", field(2, &field(1, b"\x01\x70")), MalformedCid),
        ("empty CID", field(2, &field(1, b"")), MalformedCid),
        (
            "bytes after the CID",
            field(2, &field(1, &trailing)),
            MalformedCid,
        ),
        (
            "name before the CID",
            field(2, &[name.clone(), hash.clone()].concat()),
            UnexpectedField,
        ),
        (
            "size before the name",
            field(2, &[hash.clone(), size.clone(), name.clone()].concat()),
            UnexpectedField,
        ),
        (
            "two names",
            field(2, &[hash.clone(), name.clone(), name].concat()),
            UnexpectedField,
        ),
        (
            "two CIDs",
            field(2, &[hash.clone(), hash.clone()].concat()),
            UnexpectedField,
        ),
        (
            "unknown field of a link",
            field(2, &[hash.clone(), vec![4 << 3, 1]].concat()),
            UnexpectedField,
        ),
        (
            "size as bytes",
            field(2, &[hash, field(3, b"x")].concat()),
            UnexpectedField,
        ),
        (
            "two Data",
            [data.clone(), data.clone()].concat(),
            UnexpectedField,
        ),
        (
            "Data between links",
            [link.clone(), data, link].concat(),
            UnexpectedField,
        ),
        ("unknown field", field(3, b"x"), UnexpectedField),
        ("Data as a number", vec![1 << 3, 1], UnexpectedField),
        ("Data as 4 bytes", vec![13, 0, 0, 0, 0], UnexpectedField),
        ("group", vec![11], MalformedProtobuf),
        ("length past the end", vec![10, 5, 1], MalformedProtobuf),
        (
            "length of 2^64 - 1",
            [&[10][..], &[0xff; 9], &[1]].concat(),
            MalformedProtobuf,
        ),
        (
            "length over 64 bits",
            [&[10][..], &[0xff; 9], &[2]].concat(),
            MalformedProtobuf,
        ),
        ("endless number", vec![0xff; 20], MalformedProtobuf),
        ("tag alone", vec![10], MalformedProtobuf),
    ];
    for (what, bytes, expected) in cases {
        assert_eq!(PbNode::parse(&bytes), Err(expected), "{what}");
    }
}

// === UnixFS ===

#[test]
fn unixfs_reads_files() {
    let blocks = blocks_of(&vector!(ONE_BLOCK, "one-block"));
    let node = PbNode::parse(&blocks[&cid(ONE_BLOCK)]).unwrap();
    let file = UnixFs::parse(node.data().unwrap()).unwrap();
    assert_eq!(file.kind, UnixFsKind::File);
    assert_eq!(file.data, Some(&b"hello\n"[..]));
    assert_eq!(file.file_size, Some(6));
    assert!(file.block_sizes.is_empty());

    let blocks = blocks_of(&vector!(LEVELS, "levels"));
    let node = PbNode::parse(&blocks[&cid(LEVELS)]).unwrap();
    let file = UnixFs::parse(node.data().unwrap()).unwrap();
    assert_eq!(file.kind, UnixFsKind::File);
    assert_eq!(file.data, None);
    assert_eq!(file.file_size, Some(100));
    assert_eq!(file.block_sizes, [90, 10]);

    // The whole file, through its three levels.
    fn content(blocks: &Blocks, cid: &BinaryCid, out: &mut Vec<u8>) {
        if cid.codec() == 0x55 {
            return out.extend_from_slice(&blocks[cid]);
        }
        for link in PbNode::parse(&blocks[cid]).unwrap().links() {
            content(blocks, &link.cid, out);
        }
    }
    let mut whole = Vec::new();
    content(&blocks, &cid(LEVELS), &mut whole);
    let expected: String = (0..10).map(|i| format!("block {i:03}\n")).collect();
    assert_eq!(whole, expected.as_bytes());
}

#[test]
fn unixfs_reads_folders_and_links() {
    let blocks = blocks_of(&vector!(FOLDER, "folder"));
    let root = PbNode::parse(&blocks[&cid(FOLDER)]).unwrap();
    // These have a mode and a time, fields that are skipped.
    let folder = UnixFs::parse(root.data().unwrap()).unwrap();
    assert_eq!(folder.kind, UnixFsKind::Directory);
    assert_eq!((folder.fanout, folder.hash_type), (None, None));

    let link = root.links().iter().find(|l| l.name == b"link").unwrap();
    let link = PbNode::parse(&blocks[&link.cid]).unwrap();
    let link = UnixFs::parse(link.data().unwrap()).unwrap();
    assert_eq!(link.kind, UnixFsKind::Symlink);
    assert_eq!(link.data, Some(&b"a.txt"[..]));

    let blocks = blocks_of(&vector!(SHARDED_1024, "sharded-1024"));
    let root = PbNode::parse(&blocks[&cid(SHARDED_1024)]).unwrap();
    let folder = UnixFs::parse(root.data().unwrap()).unwrap();
    assert_eq!(folder.kind, UnixFsKind::HamtShard);
    assert_eq!(folder.fanout, Some(1024));
    assert_eq!(folder.hash_type, Some(0x22));
}

#[test]
fn unixfs_reads_every_kind_and_packed_sizes() {
    for (number, kind) in [
        (0, UnixFsKind::Raw),
        (1, UnixFsKind::Directory),
        (2, UnixFsKind::File),
        (3, UnixFsKind::Metadata),
        (4, UnixFsKind::Symlink),
        (5, UnixFsKind::HamtShard),
    ] {
        assert_eq!(UnixFs::parse(&[8, number]).unwrap().kind, kind);
    }
    let packed = [&[8, 2][..], &field(4, &[5, 0x80, 1])].concat();
    assert_eq!(UnixFs::parse(&packed).unwrap().block_sizes, [5, 128]);
}

#[test]
fn unixfs_refuses_malformed_data() {
    for (bytes, expected) in [
        (&b""[..], UnixFsError::MissingKind),
        (&[24, 5], UnixFsError::MissingKind),
        (&[8, 6], UnixFsError::UnknownKind(6)),
        (&[8], UnixFsError::MalformedProtobuf),
        (&[8, 2, 18, 9, 1], UnixFsError::MalformedProtobuf),
        // A packed list whose last number is cut.
        (&[8, 2, 34, 1, 0x80], UnixFsError::MalformedProtobuf),
        // Known fields of another type.
        (&[10, 1, 2], UnixFsError::UnexpectedField),
        (&[8, 2, 16, 1], UnixFsError::UnexpectedField),
        (&[8, 2, 26, 0], UnixFsError::UnexpectedField),
    ] {
        assert_eq!(UnixFs::parse(bytes), Err(expected), "{bytes:?}");
    }
}

// === Sharded folders ===

fn find(blocks: &Blocks, root: &str, name: &str) -> Result<Option<HamtEntry>, HamtError> {
    let mut lookup = Lookup::new(cid(root), name);
    while let Some(wanted) = lookup.wanted() {
        lookup.feed(&blocks[&wanted])?;
    }
    Ok(lookup.found().cloned())
}

fn list(blocks: &Blocks, root: BinaryCid) -> Result<Vec<HamtEntry>, HamtError> {
    let mut listing = Listing::new(root);
    let mut entries = Vec::new();
    while let Some(wanted) = listing.wanted() {
        entries.extend(listing.feed(&blocks[&wanted])?);
    }
    Ok(entries)
}

fn assert_holds(blocks: &Blocks, root: &str, names: &BTreeSet<String>) {
    let entries = list(blocks, cid(root)).unwrap();
    assert_eq!(entries.len(), names.len());
    let listed: BTreeSet<String> = entries
        .iter()
        .map(|e| String::from_utf8(e.name.clone()).unwrap())
        .collect();
    assert_eq!(&listed, names);
    for entry in &entries {
        let name = std::str::from_utf8(&entry.name).unwrap();
        assert_eq!(find(blocks, root, name).unwrap().as_ref(), Some(entry));
    }
    for absent in ["", "nothing", "file-40.txt", "0", "00"] {
        assert_eq!(find(blocks, root, absent).unwrap(), None, "{absent:?}");
    }
}

#[test]
fn hamt_reads_the_shards_of_kubo_with_every_fanout() {
    let names = (0..40).map(|i| format!("file-{i}.txt")).collect();
    for vector in &vectors()[3..] {
        assert_holds(&blocks_of(vector), vector.root, &names);
    }
}

/// The sharded folder of 3,000 names that kubo makes too: `SHARDED`.
fn sharded() -> (Vec<u8>, BTreeSet<String>) {
    let mut car = Vec::new();
    write_carv1_header(&mut car, &cid(SHARDED).to_bytes()).unwrap();
    let mut sink = |cid: &[u8], block: &[u8]| write_block_frame(&mut car, cid, block);
    let mut file = FileBlocks::new();
    file.update(b"x", &mut sink).unwrap();
    let file = file.finish(&mut sink).unwrap();
    let names: BTreeSet<String> = (0..3000)
        .map(|i| format!("a name long enough to pass the threshold of 256 KiB, {i:04}"))
        .collect();
    let files: Vec<NamedFile> = names
        .iter()
        .map(|name| NamedFile {
            relative_path: name.clone(),
            root: file.clone(),
        })
        .collect();
    let root = build_folder_dag_from_roots(&files, true, &mut sink).unwrap();
    assert_eq!(root.as_str(), SHARDED);
    (car, names)
}

#[test]
fn hamt_finds_and_lists_3000_names() {
    let (car, names) = sharded();
    let (roots, blocks) = read_car(&car).unwrap();
    assert_eq!(roots, [cid(SHARDED)]);
    assert!(blocks.iter().all(|b| verify_block(&b.cid, &b.data)));
    let blocks = blocks.into_iter().map(|b| (b.cid, b.data)).collect();
    assert_holds(&blocks, SHARDED, &names);
}

/// A shard of 256 slots holding `links`, each with its slot and the rest of
/// its name. `bitfield` is the one the links ask for, unless given.
fn shard(links: &[(u8, &str, BinaryCid)], bitfield: Option<&[u8]>) -> (BinaryCid, Vec<u8>) {
    let mut bits = [0u8; 32];
    let mut node = Vec::new();
    for (slot, name, cid) in links {
        bits[31 - usize::from(slot / 8)] |= 1 << (slot % 8);
        let name = format!("{slot:02X}{name}");
        let link = [field(1, &cid.to_bytes()), field(2, name.as_bytes())].concat();
        node.extend(field(2, &link));
    }
    let data = [
        &[8, 5][..],
        &field(2, bitfield.unwrap_or(&bits)),
        &[40, 0x22, 48, 0x80, 2],
    ]
    .concat();
    node.extend(field(1, &data));
    (cid_of(&node), node)
}

fn cid_of(node: &[u8]) -> BinaryCid {
    use multihash_codetable::{Code, MultihashDigest};
    BinaryCid::new_v1(0x70, Code::Sha2_256.digest(node))
}

/// The slots of a name, one for each level.
fn slots(name: &str) -> [u8; 8] {
    let hash = murmur3::murmur3_x64_128(&mut name.as_bytes(), 0).unwrap();
    (hash as u64).to_be_bytes()
}

#[test]
fn hamt_refuses_shards_that_lie() {
    let leaf = cid(ONE_BLOCK);
    let slot = slots("name")[0];
    let good = shard(&[(slot, "name", leaf)], None);
    let blocks = Blocks::from([good.clone()]);
    assert_eq!(list(&blocks, good.0).unwrap().len(), 1);

    let feed = |block: &[u8]| Listing::new(good.0).feed(block).unwrap_err();
    let with = |links: &[(u8, &str, BinaryCid)], bits: Option<&[u8]>| feed(&shard(links, bits).1);

    // The bitfield and the links have to say the same.
    let link = (slot, "name", leaf);
    assert_eq!(with(&[link], Some(&[])), HamtError::LinksMismatch);
    assert_eq!(with(&[link], Some(&[0xff; 32])), HamtError::LinksMismatch);
    assert_eq!(with(&[link], Some(&[0; 33])), HamtError::LinksMismatch);
    assert_eq!(with(&[link, link], None), HamtError::LinksMismatch);
    let (low, high) = ((1, "", leaf), (2, "", leaf));
    assert_eq!(with(&[high, low], None), HamtError::LinksMismatch);

    // A name in a slot that is not its own would be listed and never found.
    assert_eq!(
        with(&[(slot ^ 1, "name", leaf)], None),
        HamtError::MisplacedName
    );

    let folder = field(1, &[8, 1]);
    assert_eq!(feed(&folder), HamtError::NotAShard);
    assert_eq!(feed(b""), HamtError::NotAShard);
    assert!(matches!(feed(b"\xff"), HamtError::Node(_)));
    assert!(matches!(feed(&field(1, b"\xff")), HamtError::UnixFs(_)));
    let odd_hash = field(1, &[8, 5, 40, 0x12, 48, 8]);
    assert_eq!(feed(&odd_hash), HamtError::UnsupportedHash);
    for fanout in [&[0][..], &[1], &[4], &[12], &[0x80, 0x10]] {
        let block = field(1, &[&[8, 5, 40, 0x22, 48][..], fanout].concat());
        assert_eq!(feed(&block), HamtError::UnsupportedFanout, "{fanout:?}");
    }

    let mut raw = Listing::new(BinaryCid::new_v1(0x55, *good.0.hash()));
    assert_eq!(raw.feed(&good.1), Err(HamtError::NotAShard));
}

#[test]
fn hamt_ends_on_shards_made_to_never_end() {
    // Each level links to the next one from all 256 slots: 256^7 paths in 8
    // blocks. Only one of them can lead to the name at the end.
    let name = slots("name");
    let mut last = shard(&[(name[7], "name", cid(ONE_BLOCK))], None);
    let mut blocks = Blocks::from([last.clone()]);
    for _ in 0..7 {
        let links: Vec<_> = (0..=255).map(|slot| (slot, "", last.0)).collect();
        last = shard(&links, None);
        blocks.insert(last.0, last.1.clone());
    }
    assert_eq!(list(&blocks, last.0), Err(HamtError::MisplacedName));

    // The same with nothing at the end.
    last = shard(&[], None);
    blocks.insert(last.0, last.1.clone());
    assert_eq!(list(&blocks, last.0).unwrap(), []);
    last = shard(&[(name[0], "", last.0)], None);
    blocks.insert(last.0, last.1.clone());
    assert_eq!(list(&blocks, last.0), Err(HamtError::EmptyShard));
    assert_eq!(
        find(&blocks, &last.0.to_string(), "name"),
        Err(HamtError::EmptyShard)
    );

    // Deeper than the bits of a hash.
    for level in (0..9).rev() {
        last = shard(&[(name[level % 8], "", last.0)], None);
        blocks.insert(last.0, last.1.clone());
    }
    assert_eq!(list(&blocks, last.0), Err(HamtError::TooDeep));
    assert_eq!(
        find(&blocks, &last.0.to_string(), "name"),
        Err(HamtError::TooDeep)
    );
}

#[test]
fn hamt_refuses_a_block_it_did_not_ask_for() {
    let (root, block) = shard(&[], None);
    let mut lookup = Lookup::new(root, "name");
    lookup.feed(&block).unwrap();
    assert_eq!(lookup.wanted(), None);
    assert_eq!(lookup.feed(&block), Err(HamtError::NotWanted));
    let mut listing = Listing::new(root);
    listing.feed(&block).unwrap();
    assert_eq!(listing.feed(&block), Err(HamtError::NotWanted));
}

// === CIDs ===

#[test]
fn verify_block_checks_every_hash() {
    let sha2_256 = "bafkreicysg23kiwv34eg2d7qweipxwosdo2py4ldv42nbauguluen5v6am";
    let sha2_512 = "bafkrgqhhyivzstcz3hhswshfjgy6ertgmnqeleynhwt4dlfsthi4hn7zgh4uvlsb5xncykzapi3ocd4lzogukir6ksdy6wzrnz6ohnv4aglcs";
    let identity = "bafkqabtimvwgy3yk";
    for name in [sha2_256, sha2_512, identity] {
        assert!(verify_block(&cid(name), b"hello\n"), "{name}");
        assert!(!verify_block(&cid(name), b"hello"), "{name}");
        assert!(!verify_block(&cid(name), b""), "{name}");
    }
    for vector in vectors() {
        assert!(blocks_of(&vector).iter().all(|(c, b)| verify_block(c, b)));
    }

    let blake3 = cid("bafkr4ieojr6bxgo37viopkkrqx7k2xxbish2sbfc7xlxr2xv6ln72yu2te");
    assert_eq!(verify_block(&blake3, b"hello\n"), cfg!(feature = "blake3"));
    assert!(!verify_block(&blake3, b"hello"));
}

#[test]
fn verify_block_refuses_short_and_unknown_hashes() {
    let whole = cid("bafkreicysg23kiwv34eg2d7qweipxwosdo2py4ldv42nbauguluen5v6am");
    for size in [0, 1, 20, 31] {
        let short = BinaryCid::new_v1(0x55, whole.hash().truncate(size));
        assert!(!verify_block(&short, b"hello\n"), "{size}");
    }
    let sha1 = multihash::Multihash::wrap(0x11, &[0; 20]).unwrap();
    assert!(!verify_block(&BinaryCid::new_v1(0x55, sha1), b"hello\n"));
}

#[test]
fn to_v1_gives_one_name_to_one_content() {
    let v0 = cid("QmdfTbBqBPQ7VNxZEYEj14VmRuZBkqFbiwReogJgS1zR1n");
    let v1 = cid("bafybeihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku");
    assert_eq!(to_v1(&v0), v1);
    assert_eq!(to_v1(&v1), v1);
}

#[test]
fn cids_convert_between_text_and_binary() {
    for text in [ONE_BLOCK, LEVELS, "bafkqaaa"] {
        let binary = cid(text);
        let named = Cid::from(binary);
        assert_eq!(named.as_str(), text);
        assert_eq!(named.is_v0(), text.starts_with("Qm"));
        assert_eq!(BinaryCid::try_from(&named).unwrap(), binary);
    }
    // `Cid` checks only the shape of its text.
    let bad = Cid::try_from("b".repeat(59)).unwrap();
    assert!(BinaryCid::try_from(&bad).is_err());
    let path = Cid::try_from(format!("b/ipfs/{ONE_BLOCK}")).unwrap();
    assert!(BinaryCid::try_from(&path).is_err());
}

// === CARs ===

#[test]
fn car_reads_what_kubo_exports() {
    for (vector, count) in vectors().iter().zip([1, 17, 6, 17, 2, 2]) {
        let (roots, blocks) = read_car(vector.car).unwrap();
        assert_eq!(roots, [cid(vector.root)]);
        assert_eq!(blocks.len(), count, "{}", vector.root);
        assert_eq!(blocks[0].cid, cid(vector.root));
    }
}

#[test]
fn car_decoder_takes_the_bytes_in_any_pieces() {
    for vector in vectors() {
        let whole = read_car(vector.car).unwrap();
        for size in [1, 7, 100, 4096] {
            let mut decoder = CarDecoder::new();
            let mut blocks = Vec::new();
            for piece in vector.car.chunks(size) {
                decoder.push(piece);
                while let Some(block) = decoder.next_block().unwrap() {
                    blocks.push(block);
                }
            }
            let roots = decoder.roots().unwrap().unwrap().to_vec();
            decoder.finish().unwrap();
            assert_eq!((roots, blocks), whole);
        }
    }
}

/// A CARv1 header with `count` roots.
fn header(count: u8) -> Vec<u8> {
    let mut cbor = b"\xa2\x65roots".to_vec();
    cbor.push(0x80 | count);
    for _ in 0..count {
        cbor.extend([0xd8, 0x2a, 0x58, 35, 0]);
        cbor.extend(some_cid());
    }
    cbor.extend(b"\x67version\x01");
    let mut out = vec![cbor.len() as u8];
    out.extend(cbor);
    out
}

#[test]
fn car_reads_headers_without_a_root_and_with_several() {
    for count in [0, 1, 2] {
        let mut car = header(count);
        write_block_frame(&mut car, &some_cid(), b"data").unwrap();
        let (roots, blocks) = read_car(&car).unwrap();
        assert_eq!(roots, vec![cid(ONE_BLOCK); count.into()]);
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].cid, cid(ONE_BLOCK));
        assert_eq!(blocks[0].data, b"data");
    }
    let (roots, blocks) = read_car(&header(0)).unwrap();
    assert!(roots.is_empty() && blocks.is_empty());
}

#[test]
fn car_refuses_malformed_files() {
    let after_header = |bytes: &[u8]| read_car(&[&header(0), bytes].concat()).unwrap_err();
    use InvalidCarFile::*;

    assert!(matches!(read_car(b""), Err(TruncatedHeader)));
    assert!(matches!(read_car(b"\x05\xa2"), Err(TruncatedHeader)));
    assert!(matches!(read_car(b"\xff\xff\x7f"), Err(HeaderTooLarge)));
    assert!(matches!(read_car(b"\x01\xa1"), Err(MalformedHeader)));

    assert!(matches!(after_header(b"\x80"), TruncatedBlock));
    assert!(matches!(after_header(b"\x26\x01"), TruncatedBlock));
    assert!(matches!(after_header(b"\x00"), MalformedBlockCid));
    assert!(matches!(after_header(b"\x02\x01\x55"), MalformedBlockCid));
    // A CID that goes past the end of its section, into the next one.
    let past = [&[10][..], &some_cid()].concat();
    assert!(matches!(after_header(&past), MalformedBlockCid));
    // 5 written on two bytes, and a number of more than 64 bits.
    assert!(matches!(after_header(b"\x85\x00"), MalformedVarint));
    assert!(matches!(after_header(&[0xff; 11]), MalformedVarint));

    // Refused from the length alone, before the bytes come.
    let mut length = MAX_CAR_SECTION_BYTES as u64 + 1;
    let mut section = Vec::new();
    while length > 0x7f {
        section.push(length as u8 | 0x80);
        length >>= 7;
    }
    section.push(length as u8);
    assert!(matches!(after_header(&section), BlockTooLarge));
}

#[test]
fn car_reader_passes_on_the_errors_of_its_source() {
    struct Broken;
    impl std::io::Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::ConnectionReset.into())
        }
    }
    use std::io::Read;
    assert!(matches!(CarReader::new(Broken), Err(InvalidCarFile::Io(_))));
    let car = header(0);
    let mut reader = CarReader::new(car.chain(Broken)).unwrap();
    assert!(matches!(reader.next_block(), Err(InvalidCarFile::Io(_))));
}

// === Bytes of strangers ===

/// Gives `bytes` to every reader of blocks. They may refuse, not panic.
fn read_as_everything(bytes: &[u8]) {
    let root = cid(SHARDED_256);
    if let Ok(node) = PbNode::parse(bytes) {
        let _ = node.data().map(UnixFs::parse);
    }
    let _ = UnixFs::parse(bytes);
    let _ = Listing::new(root).feed(bytes);
    let _ = Lookup::new(root, "file-1.txt").feed(bytes);
}

#[test]
fn cut_and_changed_blocks_never_panic() {
    for vector in vectors() {
        for block in blocks_of(&vector).values() {
            for end in 0..block.len() {
                read_as_everything(&block[..end]);
            }
            let mut changed = block.clone();
            for bit in 0..block.len() * 8 {
                changed[bit / 8] ^= 1 << (bit % 8);
                read_as_everything(&changed);
                changed[bit / 8] ^= 1 << (bit % 8);
            }
        }
    }
}

#[test]
fn cut_and_changed_cars_never_panic() {
    for vector in vectors() {
        // Where a cut leaves a whole CAR: after the header and each block.
        let (_, blocks) = read_car(vector.car).unwrap();
        let mut whole = BTreeSet::from([vector.car.len()]);
        let mut at = vector.car.len();
        for block in blocks.iter().rev() {
            let length = block.cid.encoded_len() + block.data.len();
            at -= length + if length < 128 { 1 } else { 2 };
            whole.insert(at);
        }
        for end in 0..=vector.car.len() {
            let cut = read_car(&vector.car[..end]);
            assert_eq!(cut.is_ok(), whole.contains(&end), "cut at {end}");
        }
        let mut changed = vector.car.to_vec();
        // One bit of each byte: all of them take too long in a debug build.
        for byte in 0..changed.len() {
            let bit = 1 << (byte % 8);
            changed[byte] ^= bit;
            if let Ok((_, blocks)) = read_car(&changed) {
                for block in blocks {
                    verify_block(&block.cid, &block.data);
                    read_as_everything(&block.data);
                }
            }
            changed[byte] ^= bit;
        }
    }
}
