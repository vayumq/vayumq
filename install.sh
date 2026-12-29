#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 The VayuMQ Authors
#
# Install `vayu`.
#   curl -fsSL https://vayumq.com/install.sh | sh
#       downloads the prebuilt binary for this OS/CPU from the latest GitHub release,
#       checks its SHA-256 and installs it to ~/.local/bin (no Rust needed).
#   ./install.sh                  run inside a source checkout: builds from source with cargo
#
# Environment:
#   PREFIX=/usr/local       install into $PREFIX/bin instead of ~/.local/bin
#   VAYU_VERSION=v0.1.0     a specific release instead of the latest
#   VAYU_FROM_SOURCE=1      force a source build (needs a checkout and Rust)
#   VAYU_DOWNLOAD_URL=...   download base URL (mirror); default is the GitHub release
set -eu

REPO=${VAYU_REPO:-vayumq/vayumq}

if [ -t 1 ] && [ -z "${NO_COLOR:-}" ]; then
    B=$(printf '\033[1m') D=$(printf '\033[2m') G=$(printf '\033[32m') R=$(printf '\033[31m') O=$(printf '\033[38;5;208m') N=$(printf '\033[0m')
else
    B='' D='' G='' R='' O='' N=''
fi
say() { printf '%s\n' "$*"; }
ok() { printf '  %s✓%s %s\n' "$G" "$N" "$*"; }
row() { printf '  %s%-10s%s %s\n' "$D" "$1" "$N" "$2"; }
die() { printf '\n  %s✗ %s%s\n' "$R" "$*" "$N" >&2; exit 1; }
tilde() { case $1 in "$HOME"/*) printf '~%s' "${1#"$HOME"}" ;; *) printf '%s' "$1" ;; esac; }

# --- source build (running from a checkout) -------------------------------------------
here=$(cd "$(dirname "$0")" 2>/dev/null && pwd || true)
if [ -n "$here" ] && [ -f "$here/Cargo.toml" ] && grep -q 'name = "vayu"' "$here/Cargo.toml" && [ -z "${VAYU_VERSION:-}" ] && [ -z "${VAYU_DOWNLOAD_URL:-}" ] || [ -n "${VAYU_FROM_SOURCE:-}" ]; then
    [ -f "$here/Cargo.toml" ] || die "VAYU_FROM_SOURCE needs a source checkout"
    CARGO=$(command -v cargo || echo "$HOME/.cargo/bin/cargo")
    [ -x "$CARGO" ] || die "cargo not found: install Rust from https://rustup.rs, or run without a checkout to download a binary"
    cd "$here"
    if [ -n "${PREFIX:-}" ]; then "$CARGO" install --locked --path . --root "$PREFIX"; else "$CARGO" install --locked --path .; fi
    BIN=${PREFIX:-${CARGO_HOME:-$HOME/.cargo}}/bin/vayu
else
    # --- prebuilt binary ---------------------------------------------------------------
    case "$(uname -s)" in
        Linux) os=unknown-linux-gnu ;;
        Darwin) os=apple-darwin ;;
        *) die "no prebuilt binary for $(uname -s) yet; use Docker (docker run -p 9092:9092 cr.vayumq.com/vayumq) or build from source" ;;
    esac
    case "$(uname -m)" in
        x86_64 | amd64) arch=x86_64 ;;
        aarch64 | arm64) arch=aarch64 ;;
        *) die "no prebuilt binary for CPU $(uname -m) yet; build from source instead" ;;
    esac
    [ "$arch-$os" = x86_64-apple-darwin ] && die "no prebuilt binary for Intel Macs; use Docker (docker run -p 9092:9092 cr.vayumq.com/vayumq) or build from source"
    target=$arch-$os
    if [ -n "${VAYU_DOWNLOAD_URL:-}" ]; then base=$VAYU_DOWNLOAD_URL
    elif [ -n "${VAYU_VERSION:-}" ]; then base=https://github.com/$REPO/releases/download/$VAYU_VERSION
    else base=https://github.com/$REPO/releases/latest/download
    fi
    file=vayu-$target.tar.gz

    # fetch quietly; fetch_bar shows a progress bar on a terminal
    if command -v curl >/dev/null 2>&1; then
        fetch() { curl -fsSL "$1" -o "$2"; }
        if [ -t 2 ]; then fetch_bar() { curl -fL --progress-bar "$1" -o "$2"; }; else fetch_bar() { fetch "$@"; }; fi
    elif command -v wget >/dev/null 2>&1; then
        fetch() { wget -qO "$2" "$1"; }
        fetch_bar() { wget -q --show-progress -O "$2" "$1" 2>/dev/null || fetch "$@"; }
    else die "need curl or wget"
    fi
    if command -v sha256sum >/dev/null 2>&1; then sum() { sha256sum "$1" | cut -d' ' -f1; }
    elif command -v shasum >/dev/null 2>&1; then sum() { shasum -a 256 "$1" | cut -d' ' -f1; }
    else die "need sha256sum or shasum to verify the download"
    fi

    dir=${PREFIX:+$PREFIX/bin}
    dir=${dir:-$HOME/.local/bin}
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT

    say ""
    say "  ${B}${O}VayuMQ${N}${B} installer${N}"
    say ""
    row Platform "$(uname -s | tr '[:upper:]' '[:lower:]') $arch"
    row Release "${VAYU_VERSION:-latest}"
    row Location "$(tilde "$dir")/vayu"
    say ""
    fetch_bar "$base/$file" "$tmp/$file" || die "download failed: $base/$file"
    size=$(wc -c < "$tmp/$file" | awk '{ printf "%.1f MB", $1 / 1048576 }')
    ok "Downloaded $file ($size)"
    fetch "$base/$file.sha256" "$tmp/$file.sha256" || die "checksum download failed: $base/$file.sha256"
    want=$(cut -d' ' -f1 "$tmp/$file.sha256")
    got=$(sum "$tmp/$file")
    [ "$want" = "$got" ] || die "checksum mismatch for $file (expected $want, got $got); not installing"
    ok "Checksum verified (SHA-256)"
    tar -xzf "$tmp/$file" -C "$tmp"
    mkdir -p "$dir" || die "cannot create $dir (try PREFIX=\$HOME/.local or run with sudo)"
    install -m 0755 "$tmp/vayu-$target/vayu" "$dir/vayu" 2>/dev/null || cp "$tmp/vayu-$target/vayu" "$dir/vayu"
    chmod 0755 "$dir/vayu"
    BIN=$dir/vayu
    ok "Installed $(tilde "$BIN")"
fi

version=$("$BIN" version 2>/dev/null || echo vayu)
next() {
    say ""
    say "  ${B}${version} is ready.${N}"
    say ""
    say "  Get started:"
    say "    ${B}vayu start${N}             ${D}# broker on :9092${N}"
    say "    ${B}vayu --help${N}            ${D}# every command${N}"
    say ""
    say "  Docs: https://docs.vayumq.com"
    say ""
}
FOUND=$(command -v vayu || true)
if [ "$FOUND" = "$BIN" ]; then
    next
    exit 0
fi
# Not on PATH (or an older vayu comes first): add the directory in the shell's startup file,
# as rustup and bun do. VAYU_NO_MODIFY_PATH=1 skips it.
bindir=$(dirname "$BIN")
case "${SHELL:-}" in
    */zsh) rc=$HOME/.zshrc line="export PATH=\"$bindir:\$PATH\"" ;;
    */bash) rc=$HOME/.bashrc line="export PATH=\"$bindir:\$PATH\""
        [ "$(uname -s)" = Darwin ] && rc=$HOME/.bash_profile ;;
    */fish) rc=$HOME/.config/fish/conf.d/vayu.fish line="fish_add_path $bindir" ;;
    *) rc=$HOME/.profile line="export PATH=\"$bindir:\$PATH\"" ;;
esac
if [ -z "${VAYU_NO_MODIFY_PATH:-}" ] && ! grep -qsF "$line" "$rc"; then
    mkdir -p "$(dirname "$rc")"
    printf '\n# vayu\n%s\n' "$line" >> "$rc" && ok "Added $(tilde "$bindir") to PATH in $(tilde "$rc")"
fi
next
say "  New terminals find vayu on their own. To use it in this one, run:"
say "    ${B}export PATH=\"$bindir:\$PATH\"${N}"
say ""
