use sha2::{Digest, Sha256};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

fn collect(path: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            collect(&path, files);
        } else if path.extension().is_some_and(|x| x == "rs") {
            files.push(path);
        }
    }
}

fn main() {
    let root = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap())
        .parent()
        .unwrap()
        .to_path_buf();
    let mut files = vec![root.join("Cargo.toml"), root.join("Cargo.lock")];
    for package in ["spark-lib", "spark-ooc", "build-lod"] {
        files.push(root.join(package).join("Cargo.toml"));
        collect(&root.join(package).join("src"), &mut files);
    }
    files.push(root.join("spark-ooc/build.rs"));
    files.sort();
    let mut hash = Sha256::new();
    for file in files {
        println!("cargo:rerun-if-changed={}", file.display());
        hash.update(
            file.strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/"),
        );
        hash.update([0]);
        hash.update(fs::read(&file).unwrap());
    }
    hash.update(env::var("TARGET").unwrap());
    hash.update(env::var("PROFILE").unwrap());
    let mut configuration: Vec<_> = env::vars()
        .filter(|(key, _)| {
            key.starts_with("CARGO_FEATURE_")
                || key.starts_with("CARGO_CFG_")
                || key == "CARGO_ENCODED_RUSTFLAGS"
        })
        .collect();
    configuration.sort();
    for (key, value) in configuration {
        hash.update(key);
        hash.update([0]);
        hash.update(value);
        hash.update([0]);
    }
    let compiler = std::process::Command::new(env::var("RUSTC").unwrap())
        .arg("-vV")
        .output()
        .expect("query rustc identity");
    assert!(compiler.status.success());
    hash.update(compiler.stdout);
    println!("cargo:rustc-env=SPARK_OOC_BUILD_ID={:x}", hash.finalize());
}
