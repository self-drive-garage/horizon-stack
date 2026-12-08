use sha2::{Digest, Sha256};
use std::{fs, path::Path};
fn hash_tree(root: &Path, path: &Path, hash: &mut Sha256) {
    let mut entries: Vec<_> = fs::read_dir(path)
        .expect("source tree")
        .map(|e| e.expect("source entry").path())
        .collect();
    entries.sort();
    for entry in entries {
        if entry.is_dir() {
            if !matches!(
                entry.file_name().and_then(|s| s.to_str()),
                Some("target" | "sessions" | "exports" | ".git")
            ) {
                hash_tree(root, &entry, hash);
            }
        } else if matches!(
            entry.extension().and_then(|s| s.to_str()),
            Some("rs" | "toml" | "lock")
        ) {
            println!("cargo:rerun-if-changed={}", entry.display());
            hash.update(
                entry
                    .strip_prefix(root)
                    .expect("source path")
                    .to_string_lossy()
                    .as_bytes(),
            );
            hash.update([0]);
            hash.update(fs::read(&entry).expect("source bytes"));
            hash.update([0]);
        }
    }
}
fn main() {
    let manifest = std::env::var("CARGO_MANIFEST_DIR").expect("manifest path");
    let root = Path::new(&manifest)
        .join("../..")
        .canonicalize()
        .expect("workspace root");
    let mut hash = Sha256::new();
    hash_tree(&root, &root, &mut hash);
    println!(
        "cargo:rustc-env=XIAOBOTS_SOURCE_REVISION=sha256:{:x}",
        hash.finalize()
    );
}
