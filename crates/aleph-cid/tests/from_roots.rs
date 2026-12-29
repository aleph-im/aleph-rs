//! `FileBlocks` and `build_folder_dag_from_roots` must produce the CIDs and
//! blocks of the entry points that read from disk, whose CIDs are pinned to
//! kubo by the goldens in `tests/folder_hash.rs`.

use aleph_cid::folder_hash::{
    FolderHashError, NamedFile, build_folder_dag, build_folder_dag_from_roots,
};
use aleph_cid::verify::{FileBlocks, FileRoot, Hasher};
use aleph_cid::{CidVersion, UploadFolderOptions, collect_folder_files};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use tempfile::TempDir;

/// One emitted block: `(cid_bytes, block_bytes)`.
type Block = (Vec<u8>, Vec<u8>);

const CHUNK: usize = 262144;

/// Bytes whose 256 KiB pieces all differ.
fn sample(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn cut(data: &[u8], blocks: &mut Vec<Block>) -> FileRoot {
    let mut sink = |cid: &[u8], block: &[u8]| {
        blocks.push((cid.to_vec(), block.to_vec()));
        Ok(())
    };
    let mut file = FileBlocks::new();
    for piece in data.chunks(1000) {
        file.update(piece, &mut sink).unwrap();
    }
    file.finish(&mut sink).unwrap()
}

/// Named files that all share the root of a one-byte file.
fn named(paths: &[&str]) -> Vec<NamedFile> {
    let root = cut(b"x", &mut Vec::new());
    paths
        .iter()
        .map(|p| NamedFile {
            relative_path: p.to_string(),
            root: root.clone(),
        })
        .collect()
}

fn root_error(paths: &[&str]) -> FolderHashError {
    build_folder_dag_from_roots(&named(paths), true, &mut |_, _| Ok(())).unwrap_err()
}

/// Builds the folder at `root` both ways and asserts that the CIDs and the
/// blocks are the same.
fn assert_same_as_disk(root: &Path) {
    let entries = collect_folder_files(root, true).unwrap();

    let mut opts = UploadFolderOptions::default();
    opts.cid_version = CidVersion::V1;
    let mut blocks_from_disk: BTreeSet<Block> = BTreeSet::new();
    let cid_from_disk = build_folder_dag(&entries, &opts, &mut |cid, block| {
        blocks_from_disk.insert((cid.to_vec(), block.to_vec()));
        Ok(())
    })
    .unwrap();

    let mut file_blocks = Vec::new();
    let files: Vec<NamedFile> = entries
        .iter()
        .map(|e| NamedFile {
            relative_path: e.relative_path.clone(),
            root: cut(&fs::read(&e.absolute_path).unwrap(), &mut file_blocks),
        })
        .collect();
    let mut directory_blocks = Vec::new();
    let cid_from_roots = build_folder_dag_from_roots(&files, true, &mut |cid, block| {
        directory_blocks.push((cid.to_vec(), block.to_vec()));
        Ok(())
    })
    .unwrap();

    // The directory sink gets no block of a file: every one is dag-pb, and
    // none was already given to the files' sink.
    assert!(directory_blocks.iter().all(|(cid, _)| cid[1] == 0x70));
    assert!(directory_blocks.iter().all(|b| !file_blocks.contains(b)));

    let blocks_from_roots: BTreeSet<Block> =
        file_blocks.into_iter().chain(directory_blocks).collect();
    assert_eq!(cid_from_roots, cid_from_disk);
    // Not assert_eq: a failure would print megabytes of block bytes.
    assert!(
        blocks_from_roots == blocks_from_disk,
        "the blocks differ from those of the folder on disk"
    );
}

#[test]
fn file_blocks_match_the_hasher() {
    for size in [0, 1, CHUNK, CHUNK + 1, 3 * CHUNK + 7, 200 * CHUNK] {
        let data = sample(size);
        let mut blocks = Vec::new();
        let root = cut(&data, &mut blocks);

        assert_eq!(root.cid(), {
            let mut h = Hasher::for_ipfs_v1_raw_leaves();
            h.update(&data);
            h.finalize()
        });
        assert_eq!(root.data_size, data.len() as u64);
        assert_eq!(
            root.cumulative_size,
            blocks.iter().map(|(_, b)| b.len() as u64).sum::<u64>()
        );
        for (cid, block) in &blocks {
            // CIDv1 binary: version, codec, then the sha2-256 multihash.
            assert_eq!(cid[2..4], [0x12, 0x20]);
            assert_eq!(cid[4..], Sha256::digest(block)[..]);
        }
        assert_eq!(blocks.last().unwrap().0, root.cid_bytes);
    }
}

#[test]
fn from_roots_matches_the_folder_on_disk() {
    let dir = TempDir::new().unwrap();
    fs::create_dir_all(dir.path().join("a/b")).unwrap();
    fs::write(dir.path().join("a/x.txt"), b"x\n").unwrap();
    fs::write(dir.path().join("a/b/y.bin"), sample(600 * 1024)).unwrap();
    fs::write(dir.path().join("z"), b"z\n").unwrap();

    assert_same_as_disk(dir.path());
}

#[test]
fn from_roots_shards_like_the_folder_on_disk() {
    let dir = TempDir::new().unwrap();
    for i in 0..12000 {
        fs::write(dir.path().join(format!("{i:08}")), [i as u8]).unwrap();
    }

    assert_same_as_disk(dir.path());
}

#[test]
fn conflict_is_an_error() {
    for paths in [["a", "a/b"], ["a/b", "a"]] {
        let err = root_error(&paths);
        assert!(
            matches!(&err, FolderHashError::Conflict(p) if p == "a"),
            "{paths:?}: {err:?}"
        );
    }
}

#[test]
fn conflict_from_disk_entries_is_an_error() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("1"), b"1").unwrap();
    fs::write(dir.path().join("2"), b"2").unwrap();
    let mut entries = collect_folder_files(dir.path(), true).unwrap();
    entries[0].relative_path = "a".to_string();
    entries[1].relative_path = "a/b".to_string();

    let err = build_folder_dag(
        &entries,
        &UploadFolderOptions::default(),
        &mut |_, _| Ok(()),
    )
    .unwrap_err();
    assert!(matches!(err, FolderHashError::Conflict(_)), "{err:?}");
}

#[test]
fn bad_paths_are_errors() {
    for path in ["", "/a", "a//b", "a/../b", "./a", "a/"] {
        let err = root_error(&[path]);
        assert!(
            matches!(&err, FolderHashError::BadPath(p) if p == path),
            "{path:?}: {err:?}"
        );
    }

    let err = root_error(&["a", "a"]);
    assert!(
        matches!(&err, FolderHashError::Duplicate(p) if p == "a"),
        "{err:?}"
    );
}
