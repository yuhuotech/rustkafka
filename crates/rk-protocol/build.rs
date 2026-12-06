use std::env;
use std::fs;
use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let specs_dir = manifest_dir.join("../../specs/kafka-3.9");
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let out_file = out_dir.join("generated.rs");

    println!("cargo:rerun-if-changed={}", specs_dir.display());
    if let Ok(entries) = fs::read_dir(&specs_dir) {
        let mut paths: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("json"))
            .collect();
        paths.sort();
        for path in paths {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }

    let count = rk_protocol_gen::generate_from_specs_dir(&specs_dir, &out_file)
        .expect("failed to generate Kafka protocol bindings from specs/kafka-3.9");
    assert!(
        count >= 200,
        "expected full Kafka 3.9-4.4 specs (>= 200), got {count}"
    );
}
