#!/usr/bin/env bash
set -euo pipefail

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tools_dir="$root_dir/.tools"
mkdir -p "$tools_dir"

# Use versioned releases and verify their SHA-256. Upstream deletes old
# continuous assets when replacing them, which also breaks asset-ID URLs.
fetch() {
    local name="$1" sha256="$2" url="$3" destination="$tools_dir/$1"
    if [[ -f "$destination" ]] && echo "$sha256  $destination" | sha256sum --check --status; then
        return
    fi
    local temporary="$destination.part"
    rm -f "$temporary"
    printf 'Downloading %s from %s\n' "$name" "$url"
    if ! curl --fail --location --retry 3 --silent --show-error --output "$temporary" "$url"; then
        rm -f "$temporary"
        printf 'Download failed for %s\n' "$name" >&2
        return 1
    fi
    echo "$sha256  $temporary" | sha256sum --check --status || {
        rm -f "$temporary"
        echo "SHA-256 verification failed for $name" >&2
        return 1
    }
    chmod 0755 "$temporary"
    mv "$temporary" "$destination"
}

fetch linuxdeploy-x86_64.AppImage \
    c20cd71e3a4e3b80c3483cef793cda3f4e990aca14014d23c544ca3ce1270b4d \
    https://github.com/linuxdeploy/linuxdeploy/releases/download/1-alpha-20251107-1/linuxdeploy-x86_64.AppImage
fetch linuxdeploy-plugin-qt-x86_64.AppImage \
    15106be885c1c48a021198e7e1e9a48ce9d02a86dd0a1848f00bdbf3c1c92724 \
    https://github.com/linuxdeploy/linuxdeploy-plugin-qt/releases/download/1-alpha-20250213-1/linuxdeploy-plugin-qt-x86_64.AppImage
fetch linuxdeploy-plugin-appimage-x86_64.AppImage \
    992d502a248e14ab185448ddf6f6e7d25558cb84d4623c354c3af350c25fccb3 \
    https://github.com/linuxdeploy/linuxdeploy-plugin-appimage/releases/download/1-alpha-20250213-1/linuxdeploy-plugin-appimage-x86_64.AppImage
fetch appimage-runtime-x86_64 \
    2fca8b443c92510f1483a883f60061ad09b46b978b2631c807cd873a47ec260d \
    https://github.com/AppImage/type2-runtime/releases/download/20251108/runtime-x86_64
