use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "spark-ooc-integration-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn ply(&self, count: usize, sh: usize, coincident: bool) -> PathBuf {
        let path = self.0.join("input.ply");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(
            file,
            "ply\nformat binary_little_endian 1.0\nelement vertex {count}"
        )
        .unwrap();
        let mut names: Vec<String> = ["x", "y", "z", "f_dc_0", "f_dc_1", "f_dc_2"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let rest = [0, 9, 24, 45][sh];
        names.extend((0..rest).map(|i| format!("f_rest_{i}")));
        names.extend(
            [
                "opacity", "scale_0", "scale_1", "scale_2", "rot_0", "rot_1", "rot_2", "rot_3",
            ]
            .iter()
            .map(|s| s.to_string()),
        );
        for name in &names {
            writeln!(file, "property float {name}").unwrap();
        }
        writeln!(file, "end_header").unwrap();
        for i in 0..count {
            let t = i as f32;
            let xyz = if coincident {
                [0.0; 3]
            } else {
                [(t * 3.1).sin(), (t * 1.7).cos(), t * 0.02]
            };
            let mut values = xyz.to_vec();
            values.extend([0.2, 0.4, 0.6]);
            values.extend((0..rest).map(|j| (j as f32 + t) * 0.0001));
            values.extend([0.8, -3.0, -2.5, -2.0, 1.0, 0.0, 0.0, 0.0]);
            for value in values {
                file.write_all(&value.to_le_bytes()).unwrap();
            }
        }
        path
    }
    fn convert(
        &self,
        input: &Path,
        name: &str,
        workers: usize,
        cap: usize,
        extra: &[&str],
    ) -> Output {
        Command::new(env!("CARGO_BIN_EXE_build-lod"))
            .arg("--coords=rdf")
            .arg("--out-of-core")
            .arg(input)
            .arg(format!(
                "--output={}",
                self.0.join(format!("{name}.rad")).display()
            ))
            .arg(format!("--job-dir={}", self.0.join(name).display()))
            .arg(format!("--workers={workers}"))
            .arg("--memory-gib=16")
            .arg(format!("--bucket-splats={cap}"))
            .args(extra)
            .output()
            .unwrap()
    }
    fn operation(&self, name: &str, operation: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_build-lod"))
            .arg(operation)
            .arg(format!("--job-dir={}", self.0.join(name).display()))
            .output()
            .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        assert_eq!(self.0.parent(), Some(std::env::temp_dir().as_path()));
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn success(output: Output) {
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn worker_counts_resume_and_cleanup_preserve_output() {
    let fixture = Fixture::new();
    let input = fixture.ply(50000, 1, false);
    success(fixture.convert(&input, "one", 1, 17000, &[]));
    success(fixture.convert(&input, "two", 2, 17000, &[]));
    assert_eq!(
        fs::read(fixture.0.join("one.rad")).unwrap(),
        fs::read(fixture.0.join("two.rad")).unwrap()
    );
    let index = fs::read(fixture.0.join("one.radindex")).unwrap();
    assert_eq!(index, fs::read(fixture.0.join("two.radindex")).unwrap());
    let manifest_path = fixture.0.join("one/manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    assert_eq!(manifest["validation"]["leaves"], 50000);
    assert!(manifest["chunks"].as_array().unwrap().len() > 1);
    let layouts = manifest["layouts"].as_object().unwrap();
    assert!(layouts.len() >= 2);
    assert!(
        layouts
            .values()
            .any(|v| v["phase"].as_u64().unwrap_or(0) != 0 && v["body_count"].as_u64().unwrap_or(0) > 0),
        "expected phase-aligned bucket body layout in multi-bucket run"
    );
    let expected = fs::read(fixture.0.join("one.rad")).unwrap();
    let temporary = PathBuf::from(manifest["temporary_output"].as_str().unwrap());
    let mut trailing = expected.clone();
    trailing.extend_from_slice(b"uncommitted trailing bytes");
    fs::write(&temporary, trailing).unwrap();
    fs::remove_file(fixture.0.join("one.rad")).unwrap();
    fs::remove_file(fixture.0.join("one.radindex")).unwrap();
    manifest["complete"] = false.into();
    manifest["validation"] = serde_json::Value::Null;
    manifest["index_validation"] = serde_json::Value::Null;
    // Keep the first durable chunk. Resume must verify and reuse it, discard
    // the uncommitted tail, and regenerate the remaining short final chunk.
    manifest["chunks"].as_array_mut().unwrap().truncate(1);
    fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    success(fixture.operation("one", "--resume"));
    assert_eq!(expected, fs::read(fixture.0.join("one.rad")).unwrap());
    assert_eq!(index, fs::read(fixture.0.join("one.radindex")).unwrap());
    fs::write(fixture.0.join("one/unrelated.txt"), "preserve me").unwrap();
    success(fixture.operation("one", "--cleanup"));
    assert!(fixture.0.join("one/receipt.json").is_file());
    assert!(fixture.0.join("one/ingest.json").is_file());
    assert!(fixture.0.join("one/unrelated.txt").is_file());
    assert!(!fixture.0.join("one/canonical.records").exists());
    assert!(input.is_file());
    success(fixture.operation("one", "--resume"));
}

#[test]
fn coincident_single_and_clamped_inputs() {
    for (count, degree, coincident, extra) in [
        (1, 0, false, vec![]),
        (90, 1, true, vec![]),
        (80, 3, false, vec!["--max-sh=1"]),
    ] {
        let fixture = Fixture::new();
        let input = fixture.ply(count, degree, coincident);
        success(fixture.convert(&input, "job", 2, 32, &extra));
        assert_eq!(
            spark_ooc::validate::file(&fixture.0.join("job.rad"))
                .unwrap()
                .leaves,
            count as u64
        );
    }
}

#[test]
fn invalid_options_and_empty_input_do_not_create_work() {
    for (count, degree, extra) in [
        (10, 3, vec![]),
        (0, 0, vec![]),
        (10, 0, vec!["--quality"]),
        (10, 0, vec!["--max-sh=2"]),
    ] {
        let fixture = Fixture::new();
        let input = fixture.ply(count, degree, false);
        assert!(!fixture
            .convert(&input, "job", 1, 100, &extra)
            .status
            .success());
        assert!(!fixture.0.join("job").exists());
        assert!(!fixture.0.join("job.rad").exists());
    }
}

#[test]
fn invalid_retained_attributes_and_fully_filtered_input_fail() {
    for (field, value, expected) in [
        (0, f32::NAN, "non-finite"),
        (6, f32::NEG_INFINITY, "no retained splats"),
    ] {
        let fixture = Fixture::new();
        let input = fixture.ply(1, 0, false);
        let mut bytes = fs::read(&input).unwrap();
        let header_end = bytes
            .windows(11)
            .position(|v| v == b"end_header\n")
            .unwrap()
            + 11;
        bytes[header_end + field * 4..header_end + field * 4 + 4]
            .copy_from_slice(&value.to_le_bytes());
        fs::write(&input, bytes).unwrap();
        let result = fixture.convert(&input, "job", 1, 100, &[]);
        assert!(!result.status.success());
        assert!(
            String::from_utf8_lossy(&result.stderr).contains(expected),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(input.exists());
        assert!(!fixture.0.join("job.rad").exists());
    }
}

#[test]
fn corrupted_checkpoint_stops_resume_and_incomplete_cleanup() {
    let fixture = Fixture::new();
    let input = fixture.ply(20, 0, false);
    success(fixture.convert(&input, "job", 1, 100, &[]));
    let path = fixture.0.join("job/manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    manifest["complete"] = false.into();
    fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    fs::write(fixture.0.join("job/canonical.records"), [0; 48]).unwrap();
    assert!(!fixture.operation("job", "--resume").status.success());
    assert!(!fixture.operation("job", "--cleanup").status.success());
    assert!(fixture.0.join("job.rad").exists());
}

#[cfg(feature = "ooc-test-hooks")]
#[test]
fn injected_failures_preserve_restart_boundaries() {
    for point in [
        "spool-disk-full",
        "record-commit",
        "ingest-receipt",
        "worker-0",
        "worker-receipt",
        "output-before-manifest",
        "index-partial",
        "index-receipt",
        "publish-rad",
        "publish-index",
        "publish-manifest",
    ] {
        let fixture = Fixture::new();
        let input = fixture.ply(35, 1, false);
        let output = Command::new(env!("CARGO_BIN_EXE_build-lod"))
            .arg("--coords=rdf")
            .arg("--out-of-core")
            .arg(input)
            .arg(format!("--output={}", fixture.0.join("job.rad").display()))
            .arg(format!("--job-dir={}", fixture.0.join("job").display()))
            .arg("--workers=1")
            .env("SPARK_OOC_FAULT", point)
            .output()
            .unwrap();
        assert!(!output.status.success(), "fault {point} did not fire");
        if matches!(point, "index-receipt" | "publish-rad") {
            // Recovery must refuse a changed temporary and keep the previous
            // publication boundary intact. Restore the verified bytes to resume.
            assert_eq!(output.status.code(), Some(86));
            let tmp = fixture.0.join("job.radindex.spark-ooc.partial");
            let original = fs::read(&tmp).unwrap();
            fs::write(&tmp, b"not the verified index").unwrap();
            assert!(!fixture.operation("job", "--resume").status.success());
            assert_eq!(fixture.0.join("job.rad").is_file(), point == "publish-rad");
            assert!(!fixture.0.join("job.radindex").exists());
            fs::write(tmp, original).unwrap();
        }
        success(fixture.operation("job", "--resume"));
        assert_eq!(
            spark_ooc::validate::file(&fixture.0.join("job.rad"))
                .unwrap()
                .leaves,
            35
        );
        assert!(fixture.0.join("job/receipt.json").is_file());
        assert!(!fixture.0.join("job.rad.spark-ooc.partial").exists());
        assert!(fixture.0.join("job.radindex").is_file());
        assert!(!fixture.0.join("job.radindex.spark-ooc.partial").exists());
    }
}

#[cfg(feature = "ooc-test-hooks")]
#[test]
fn committed_ingest_receipt_cannot_adopt_a_changed_source() {
    let fixture = Fixture::new();
    let input = fixture.ply(35, 1, false);
    let result = Command::new(env!("CARGO_BIN_EXE_build-lod"))
        .arg("--coords=rdf")
        .arg("--out-of-core")
        .arg(&input)
        .arg(format!("--output={}", fixture.0.join("job.rad").display()))
        .arg(format!("--job-dir={}", fixture.0.join("job").display()))
        .env("SPARK_OOC_FAULT", "ingest-receipt")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(fixture.0.join("job/ingest.json").is_file());
    let original = fs::read(&input).unwrap();
    let mut changed = original.clone();
    let last = changed.len() - 1;
    changed[last] ^= 1;
    fs::write(&input, changed).unwrap();
    let rejected = fixture.operation("job", "--resume");
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("source identity changed"));
    fs::write(&input, original).unwrap();
    success(fixture.operation("job", "--resume"));
}

#[cfg(all(windows, feature = "ooc-test-hooks"))]
#[test]
fn job_object_rejects_commit_before_worker_load() {
    let fixture = Fixture::new();
    let input = fixture.ply(20, 0, false);
    let output = Command::new(env!("CARGO_BIN_EXE_build-lod"))
        .arg("--coords=rdf")
        .arg("--out-of-core")
        .arg(input)
        .arg(format!("--output={}", fixture.0.join("job.rad").display()))
        .arg(format!("--job-dir={}", fixture.0.join("job").display()))
        .arg("--workers=1")
        .env("SPARK_OOC_FAULT", "worker-limit-0")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("still exceeds memory/fanout guard"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    success(fixture.operation("job", "--resume"));
}

#[cfg(feature = "ooc-test-hooks")]
#[test]
fn killed_coordinator_releases_worker_before_immediate_resume() {
    let fixture = Fixture::new();
    let input = fixture.ply(50, 0, false);
    let mut child = Command::new(env!("CARGO_BIN_EXE_build-lod"))
        .arg("--coords=rdf")
        .arg("--out-of-core")
        .arg(input)
        .arg(format!("--output={}", fixture.0.join("job.rad").display()))
        .arg(format!("--job-dir={}", fixture.0.join("job").display()))
        .env("SPARK_OOC_FAULT", "worker-pause-0")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let start = std::time::Instant::now();
    while !fixture.0.join("job/workers/00000000.ready").exists() {
        if start.elapsed().as_secs() > 15 {
            let _ = child.kill();
            let _ = child.wait();
            panic!("worker did not acquire its lease");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    success(fixture.operation("job", "--resume"));
    assert_eq!(
        spark_ooc::validate::file(&fixture.0.join("job.rad"))
            .unwrap()
            .leaves,
        50
    );
}

#[cfg(all(windows, feature = "ooc-test-hooks"))]
#[test]
fn confirmed_limit_failure_subdivides_only_failed_bucket() {
    let fixture = Fixture::new();
    let input = fixture.ply(32769, 0, false);
    let output = Command::new(env!("CARGO_BIN_EXE_build-lod"))
        .arg("--coords=rdf")
        .arg("--out-of-core")
        .arg(input)
        .arg(format!("--output={}", fixture.0.join("job.rad").display()))
        .arg(format!("--job-dir={}", fixture.0.join("job").display()))
        .arg("--workers=2")
        .env("SPARK_OOC_FAULT", "worker-limit-0")
        .output()
        .unwrap();
    success(output);
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.0.join("job/manifest.json")).unwrap()).unwrap();
    assert!(manifest["buckets"].as_array().unwrap().len() >= 2);
    assert!(manifest["subtrees"].get("0").is_none());
    assert_eq!(manifest["validation"]["leaves"], 32769);
}

#[test]
fn chunk_journal_resume_adopts_valid_prefix_and_ignores_truncated_tail() {
    let fixture = Fixture::new();
    let input = fixture.ply(50000, 1, false);
    success(fixture.convert(&input, "job", 2, 17000, &[]));
    let expected = fs::read(fixture.0.join("job.rad")).unwrap();
    let manifest_path = fixture.0.join("job/manifest.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    let first_chunk = manifest["chunks"].as_array().unwrap()[0].clone();
    let temporary = PathBuf::from(manifest["temporary_output"].as_str().unwrap());
    let mut partial = expected.clone();
    partial.extend_from_slice(b"trailing uncommitted bytes");
    fs::write(&temporary, partial).unwrap();
    fs::remove_file(fixture.0.join("job.rad")).unwrap();
    fs::remove_file(fixture.0.join("job.radindex")).unwrap();

    // Simulate a crash mid-encode: manifest has 0 chunks, while chunks.jsonl
    // holds 1 synced chunk receipt followed by a truncated partial JSON line.
    let journal = format!("{}\n{{\"offset\":123,\"bytes\":", serde_json::to_string(&first_chunk).unwrap());
    fs::write(fixture.0.join("job/chunks.jsonl"), journal).unwrap();
    manifest["complete"] = false.into();
    manifest["validation"] = serde_json::Value::Null;
    manifest["index_validation"] = serde_json::Value::Null;
    manifest["chunks"] = serde_json::json!([]);
    fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();

    success(fixture.operation("job", "--resume"));
    assert_eq!(expected, fs::read(fixture.0.join("job.rad")).unwrap());
    assert!(!fixture.0.join("job/chunks.jsonl").exists());
}

#[cfg(feature = "ooc-test-hooks")]
#[test]
fn layout_worker_interruption_resumes_cleanly_to_identical_output() {
    let fixture = Fixture::new();
    let input = fixture.ply(50000, 0, false);
    success(fixture.convert(&input, "clean", 2, 17000, &[]));
    let expected = fs::read(fixture.0.join("clean.rad")).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_build-lod"))
        .arg("--coords=rdf")
        .arg("--out-of-core")
        .arg(&input)
        .arg(format!("--output={}", fixture.0.join("interrupted.rad").display()))
        .arg(format!("--job-dir={}", fixture.0.join("interrupted").display()))
        .arg("--workers=2")
        .arg("--memory-gib=16")
        .arg("--bucket-splats=17000")
        .env("SPARK_OOC_FAULT", "layout-1")
        .output()
        .unwrap();
    assert!(!output.status.success(), "layout-1 fault did not fire");
    success(fixture.operation("interrupted", "--resume"));
    assert_eq!(expected, fs::read(fixture.0.join("interrupted.rad")).unwrap());
}

#[test]
fn accepts_ply_float32_property_type_alias() {
    let fixture = Fixture::new();
    let input = fixture.ply(32, 0, false);
    let mut bytes = fs::read(&input).unwrap();
    let header_end = bytes
        .windows(11)
        .position(|v| v == b"end_header\n")
        .unwrap()
        + 11;
    let header = std::str::from_utf8(&bytes[..header_end])
        .unwrap()
        .replace("property float ", "property float32 ");
    let mut patched = header.into_bytes();
    patched.extend_from_slice(&bytes[header_end..]);
    bytes = patched;
    fs::write(&input, bytes).unwrap();
    success(fixture.convert(&input, "alias", 1, 100, &[]));
    assert_eq!(
        spark_ooc::validate::file(&fixture.0.join("alias.rad"))
            .unwrap()
            .leaves,
        32
    );
}

#[test]
fn publication_conflicts_aliases_and_corrupted_completed_pair() {
    let fixture = Fixture::new();
    let input = fixture.ply(35, 1, false);
    let rad = fixture.0.join("job.rad");
    let index = rad.with_extension("radindex");
    let job = fixture.0.join("job");
    let missing_coords = Command::new(env!("CARGO_BIN_EXE_build-lod"))
        .arg("--out-of-core")
        .arg(&input)
        .arg("--output")
        .arg(&rad)
        .arg("--job-dir")
        .arg(&job)
        .output()
        .unwrap();
    assert!(!missing_coords.status.success() && !job.exists());
    assert!(String::from_utf8_lossy(&missing_coords.stderr).contains("--coords"));
    fs::write(&index, b"other user's file").unwrap();
    assert!(!fixture.convert(&input, "job", 1, 100, &[]).status.success());
    assert!(!job.exists() && !rad.exists());
    assert_eq!(fs::read(&index).unwrap(), b"other user's file");
    fs::remove_file(&index).unwrap();
    success(fixture.convert(&input, "job", 1, 100, &[]));
    let receipt: serde_json::Value =
        serde_json::from_slice(&fs::read(job.join("receipt.json")).unwrap()).unwrap();
    assert_eq!(receipt["source_coordinates"], "rdf");
    assert_eq!(receipt["index_validation"]["source_coordinates"], "rdf");
    let expected = fs::read(&index).unwrap();
    assert_eq!(expected[8], 7);
    assert_eq!(expected[13], 1);
    let original_rad = fs::read(&rad).unwrap();
    let run = |dest: &Path, extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_build-lod"))
            .arg("index")
            .arg("--rad")
            .arg(&rad)
            .arg("--coords=rdf")
            .arg("--out")
            .arg(dest)
            .args(extra)
            .output()
            .unwrap()
    };
    let alias = fixture.0.join("alias.radindex");
    fs::hard_link(&rad, &alias).unwrap();
    for dest in [&rad, &alias] {
        let result = run(dest, &["--force"]);
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("aliases"));
        assert_eq!(fs::read(dest).unwrap(), original_rad);
    }
    assert!(!run(&index, &[]).status.success());
    let canonical = job.join("canonical.records");
    assert!(canonical.exists());
    for absent in [true, false] {
        if absent {
            fs::remove_file(&index).unwrap();
        } else {
            let mut bad = expected.clone();
            bad[90] ^= 1;
            fs::write(&index, bad).unwrap();
        }
        for op in ["--resume", "--cleanup"] {
            assert!(!fixture.operation("job", op).status.success());
            assert!(canonical.exists());
        }
        success(run(&index, &["--force"]));
        assert_eq!(fs::read(&index).unwrap(), expected);
    }
    assert!(!Command::new(env!("CARGO_BIN_EXE_build-lod"))
        .args(["--resume", "--coords=rub", "--job-dir"])
        .arg(&job)
        .output()
        .unwrap()
        .status
        .success());
    success(fixture.operation("job", "--resume"));
    let alt = fixture.0.join("nohash.radindex");
    success(run(&alt, &["--skip-full-sha256"]));
    let data = fs::read(alt).unwrap();
    assert_eq!(data[8], 5);
    assert_eq!(data[96..128], [0u8; 32]);
    success(fixture.operation("job", "--cleanup"));
    assert_eq!(fs::read(&index).unwrap(), expected);
    assert_eq!(fs::read(&rad).unwrap(), original_rad);
}
