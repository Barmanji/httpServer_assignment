#!/usr/bin/env bash
set -euo pipefail

destination="${1:-target/load/update.bin}"
if [[ -e "$destination" || -L "$destination" ]]; then
    printf 'Refusing to overwrite %s\n' "$destination" >&2
    exit 1
fi

mkdir -p "$(dirname "$destination")"
dd if=/dev/urandom of="$destination" bs=4M count=512 iflag=fullblock status=progress
sha256sum "$destination"
