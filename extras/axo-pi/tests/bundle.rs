//! The committed helper bundle was built from the committed helper sources: every
//! `<sha256>  <path>` line of `helper/dist/pi-helper.inputs` still matches its file.

use std::path::Path;

use sha2::{Digest, Sha256};

const STALE: &str = "helper bundle is stale: run \"bun run build.ts\" in extras/axo-pi/helper";

#[test]
fn bundle_inputs_match_the_sources() {
    let helper = Path::new(env!("CARGO_MANIFEST_DIR")).join("helper");
    let inputs = std::fs::read_to_string(helper.join("dist/pi-helper.inputs")).expect(STALE);
    let mut listed = Vec::new();
    for line in inputs.lines() {
        let (hash, path) = line.split_once("  ").expect(STALE);
        let bytes =
            std::fs::read(helper.join(path)).unwrap_or_else(|e| panic!("{STALE}\n({path}: {e})"));
        let actual: String = Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert!(actual == hash, "{STALE}\n({path} changed)");
        listed.push(path.to_owned());
    }
    // A new source file must be listed too.
    let mut sources: Vec<String> = std::fs::read_dir(&helper)
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| {
            matches!(
                name.as_str(),
                "flake.nix" | "flake.lock" | "model-catalog.json"
            ) || (name.ends_with(".ts") && !name.ends_with(".test.ts") && name != "build.ts")
        })
        .collect();
    sources.sort();
    listed.sort();
    assert!(
        listed == sources,
        "{STALE}\n(listed {listed:?}, found {sources:?})"
    );
}
