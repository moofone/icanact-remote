//! Phase 3B hard-cut guard: transport failures never become membership or
//! ownership truth inside `icanact-remote`.

use std::fs::{self, read_to_string};
use std::path::{Path, PathBuf};

// Intentionally includes nested test modules/files under each stem: the
// original flat-file guard scanned whole `.rs` files including their inline
// `#[cfg(test)]` modules, so keeping all `*.rs` preserves that invariant
// across directory splits.
fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("module directory must be readable") {
        let path = entry.expect("directory entry must be readable").path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn collect_module_rs_files(root: &Path, stem: &str) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let rs_file = root.join(format!("{stem}.rs"));
    if rs_file.is_file() {
        files.push(rs_file);
    }
    let mod_dir = root.join(stem);
    if mod_dir.is_dir() {
        collect_rs_files(&mod_dir, &mut files);
    }
    files.sort();
    assert!(
        !files.is_empty(),
        "expected at least one .rs file for module stem {stem}",
    );
    files
}

#[test]
fn peer_health_consensus_surface_is_deleted() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let stems = [
        "src/config",
        "src/connection_pool/pool_connect",
        "src/handle",
        "src/lib",
        "src/protocol",
        "src/registry",
    ];
    let forbidden = [
        "PeerHealthMode",
        "LegacyConsensus",
        "peer_health_consensus_enabled",
        "query_peer_health_consensus",
        "check_peer_consensus",
        "peer_health_reports",
        "pending_peer_failures",
        "PeerHealthStatus",
        "PendingFailure",
    ];

    let mut found = Vec::new();
    for stem in stems {
        for path in collect_module_rs_files(root, stem) {
            let source = read_to_string(&path).expect("tracked source must be readable");
            let rel = path.strip_prefix(root).unwrap_or(&path).display();
            for token in forbidden {
                if source.contains(token) {
                    found.push(format!("{rel}: {token}"));
                }
            }
        }
    }

    assert!(
        found.is_empty(),
        "transport-only hard cut still exposes peer-health consensus:\n{}",
        found.join("\n"),
    );
}
