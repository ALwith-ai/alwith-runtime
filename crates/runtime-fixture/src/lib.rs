//! Where the tests find the programs they start. Each is built once, by the cargo that runs the test, so a test
//! of one crate alone finds them as surely as a test of the whole workspace.

use std::path::PathBuf;
use std::sync::OnceLock;

fn built(name: &str) -> PathBuf {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    escargot::CargoBuild::new()
        .manifest_path(manifest)
        .bin(name)
        .arg("--locked")
        .run()
        .unwrap_or_else(|error| panic!("build {name}: {error}"))
        .path()
        .to_path_buf()
}

/// The agent program. Its first argument names what it does; see `src/bin/fixture-agent.rs`.
pub fn agent() -> PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| built("fixture-agent")).clone()
}

/// The module program, to be copied into a module directory as its entry.
pub fn module() -> PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| built("fixture-module")).clone()
}
