#!/bin/sh
# Build target/release/oceanfs, statically linked on Linux GNU hosts when static
# libc is available (cuts per-CLI ld.so startup overhead for fork/mount bursts),
# falling back cleanly to a standard dynamic release build otherwise.
set -eu
cd "$(dirname "$0")"

host=$(rustc -vV | sed -n 's/^host: //p')
case "$host" in
*-linux-gnu)
    flags="-C target-feature=+crt-static -C relocation-model=static"
    probe=$(mktemp -d)
    trap 'rm -rf "$probe"' EXIT
    if echo 'fn main() {}' | rustc $flags --crate-name probe -o "$probe/probe" - 2>/dev/null && "$probe/probe" 2>/dev/null; then
        RUSTFLAGS="$flags" cargo build --release --target "$host"
        mkdir -p target/release
        cp -f "target/$host/release/oceanfs" target/release/oceanfs.new
        command -v strip >/dev/null 2>&1 && strip target/release/oceanfs.new || true
        mv -f target/release/oceanfs.new target/release/oceanfs
        exit 0
    fi
    echo "build.sh: static libc unavailable, falling back to dynamic build" >&2
    ;;
esac

cargo build --release
