//! The live catalog tests need the service's vault client, which the catalog itself must not
//! depend on. `scripts/rust-test-gate.sh` excludes the `live` binary to avoid real model calls.
//! To select a module by hand, use
//! `cargo test -p broca-module-serve --test live <name>:: -- --nocapture`.
//!
//! Both files install the same vendored snapshot as the process-global catalog, so they can share a
//! process. It is one binary rather than one per file for the same reason as the crate's main `it`
//! binary: every test executable is linked separately and, on macOS, pays a code-signing check on its
//! first run.

#[path = "../../../broca-catalog/tests/common/mod.rs"]
mod common;

mod catalog_live_e2e;
mod catalog_native_live_e2e;

#[path = "../../../broca-provider/tests/live_common/vault.rs"]
mod vault;
