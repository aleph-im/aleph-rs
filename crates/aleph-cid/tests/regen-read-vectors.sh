#!/usr/bin/env bash
#
# Regenerates tests/vectors/ and prints the CIDs written in tests/read.rs, by
# running real kubo over small fixtures. Each vector is a CAR from
# `ipfs dag export` and, beside it, what `ipfs dag get` says of its dag-pb
# blocks. Everything is offline: no daemon, no network.
#
# Requires: kubo 0.43.2 (the program in $IPFS, `ipfs` by default).
#
# Usage:
#   IPFS=/path/to/ipfs bash crates/aleph-cid/tests/regen-read-vectors.sh

set -euo pipefail

IPFS="${IPFS:-ipfs}"
OUT="$(cd "$(dirname "$0")" && pwd)/vectors"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
export IPFS_PATH="$WORK/repo"

"$IPFS" init --profile=test >/dev/null
mkdir -p "$OUT"

add() { "$IPFS" add --offline -Q "$@"; }

# $1 = vector name, $2 = root CID
vector() {
    local name="$1" root="$2" separator="" cid
    "$IPFS" dag export --offline --progress=false "$root" > "$OUT/$name.car"
    {
        echo "{"
        for cid in "$root" $("$IPFS" refs --offline -r -u "$root"); do
            [[ "$("$IPFS" cid format -f '%c' "$cid")" == "dag-pb" ]] || continue
            printf '%s"%s": %s' "$separator" "$cid" "$("$IPFS" dag get --offline "$cid")"
            separator=$',\n'
        done
        printf '\n}\n'
    } > "$OUT/$name.json"
    echo "$name: $root, $(($("$IPFS" refs --offline -r -u "$root" | wc -l) + 1)) blocks"
}

cd "$WORK"

printf 'hello\n' > hello.txt
vector one-block "$(add hello.txt)"

# 10 different blocks of 10 bytes, 3 links in a node at most: 3 levels above them.
for i in $(seq 0 9); do printf 'block %03d\n' "$i"; done > levels.txt
vector levels "$(add --cid-version=1 --chunker=size-10 --max-file-links=3 levels.txt)"

# A name that is not UTF-8, a link, and the mode and time fields of UnixFS 1.5.
mkdir -p folder/sub
printf 'a\n' > folder/a.txt
printf 'b\n' > folder/sub/b.txt
printf 'c\n' > folder/"$(printf 'caf\xe9')"
ln -s a.txt folder/link
vector folder "$(add -r --mode=0644 --mtime=1700000000 folder)"

# Too large to keep: the test builds it with this crate, and compares the root.
mkdir sharded
for i in $(seq 0 2999); do
    printf 'x' > "sharded/$(printf 'a name long enough to pass the threshold of 256 KiB, %04d' "$i")"
done
echo "sharded: $(add -r --cid-version=1 sharded)"

"$IPFS" config Import.UnixFSHAMTDirectorySizeThreshold 1B
mkdir names
for i in $(seq 0 39); do printf 'x' > "names/file-$i.txt"; done
for fanout in 8 256 1024; do
    vector "sharded-$fanout" "$(add -r --cid-version=1 --max-hamt-fanout="$fanout" names)"
done

for hash in sha2-256 sha2-512 blake3 identity; do
    echo "hello with $hash: $(add --cid-version=1 --raw-leaves --hash="$hash" hello.txt)"
done
