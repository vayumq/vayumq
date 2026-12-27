// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The `vayu` binary: the broker and its tools, with no extensions (see `lib.rs`).

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    vayumq::main().await
}
