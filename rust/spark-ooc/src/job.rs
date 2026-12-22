use crate::{
    assembly::{
        Assembly, ChunkGetter, TopPlan, MAX_PORTALS_PER_BUCKET, TOP_PORTAL_TARGET,
    },
    input::{self, SourceInfo},
    partition::{self, Bucket},
    rad_index::{self, Coordinates, IndexValidation},
    rad_stream::{ChunkReceipt, RadStreamWriter, CHUNK_SIZE},
    records::{Record, IO_BUFFER},
    resources::{self, Guard, Measurement},
    storage::{self, Artifact},
    subtree::{self, BucketLayout, Subtree},
    validate::{self, Validation},
};
use anyhow::{bail, ensure, Context, Result};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use spark_lib::{
    bhatt_lod_checked::BuildError, rad::RadChunkBuffers, rad_profile::ResolvedRadProfile,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    time::{Duration, Instant},
};

const BUILD: &str = env!("SPARK_OOC_BUILD_ID");
const SCHEMA: u32 = 3;
const MIN_SPLIT: u64 = 32768;
const CHUNK_CHECKPOINT_INTERVAL: usize = 64;
const MAX_ENCODE_WINDOW: usize = 32;

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    producer: String,
    source: SourceInfo,
    output: PathBuf,
    temporary_output: PathBuf,
    source_coordinates: Coordinates,
    index_output: PathBuf,
    temporary_index_output: PathBuf,
    bucket_splats: u64,
    canonical: Option<Artifact>,
    buckets: Vec<Bucket>,
    next_bucket: u64,
    artifacts: Vec<Artifact>,
    portal_caps: BTreeMap<u64, usize>,
    subtrees: BTreeMap<u64, Subtree>,
    layouts: BTreeMap<u64, BucketLayout>,
    scratch: BTreeSet<String>,
    profile: Option<ResolvedRadProfile>,
    chunks: Vec<ChunkReceipt>,
    validation: Option<Validation>,
    index_validation: Option<IndexValidation>,
    complete: bool,
    cleaned: bool,
    timings_seconds: BTreeMap<String, f64>,
    worker_memory: BTreeMap<u64, Measurement>,
    coordinator_memory: Option<Measurement>,
    actual_concurrency: usize,
    scratch_high_water_bytes: u64,
}
#[derive(Clone, Serialize, Deserialize)]
enum WorkerTask {
    Build { bucket: Bucket, max_roots: usize },
    Layout { subtree: Subtree, phase: usize },
}
#[derive(Clone, Serialize, Deserialize)]
struct Request {
    producer: String,
    sh: usize,
    lease: String,
    receipt: String,
    task: WorkerTask,
}
#[derive(Serialize, Deserialize)]
struct WorkerReceipt {
    producer: String,
    subtree: Option<Subtree>,
    layout: Option<BucketLayout>,
    error: Option<String>,
    subdivide: bool,
    seconds: f64,
    memory: Measurement,
}
#[derive(Serialize, Deserialize)]
struct IngestReceipt {
    producer: String,
    source: SourceInfo,
    artifact: Artifact,
}

struct Job {
    root: PathBuf,
    manifest: Manifest,
    _lock: File,
}
impl Job {
    fn measure_scratch(&mut self) -> Result<()> {
        let mut bytes = 0_u64;
        for relative in &self.manifest.scratch {
            let path = storage::owned(&self.root, relative)?;
            if path.is_file() {
                bytes = bytes
                    .checked_add(path.metadata()?.len())
                    .context("scratch size overflow")?;
            }
        }
        if self.manifest.temporary_output.is_file() {
            storage::reject_links(&self.manifest.temporary_output)?;
            bytes = bytes
                .checked_add(self.manifest.temporary_output.metadata()?.len())
                .context("scratch size overflow")?;
        }
        self.manifest.scratch_high_water_bytes = self.manifest.scratch_high_water_bytes.max(bytes);
        Ok(())
    }
    fn save(&mut self) -> Result<()> {
        storage::atomic_json(&self.root.join("manifest.json"), &self.manifest)
    }
    fn own_record(&mut self, relative: &str) {
        self.manifest.scratch.insert(relative.into());
        self.manifest.scratch.insert(
            Path::new(relative)
                .with_extension("partial")
                .to_string_lossy()
                .replace('\\', "/"),
        );
    }
    fn own_json(&mut self, relative: &str) {
        if !relative.ends_with("receipt.json") && relative != "ingest.json" {
            self.manifest.scratch.insert(relative.into());
        }
        self.manifest.scratch.insert(format!("{relative}.new"));
    }
    fn discard_uncommitted(&self, relative: &str) -> Result<()> {
        ensure!(
            self.manifest.scratch.contains(relative),
            "unowned scratch path"
        );
        let path = storage::owned(&self.root, relative)?;
        if path.exists() {
            fs::remove_file(path)?;
        }
        Ok(())
    }
    fn split(&mut self, index: usize, target: u64) -> Result<()> {
        let bucket = self.manifest.buckets[index].clone();
        let relative = format!("partitions/part-{:08}.records", bucket.id);
        self.own_record(&relative);
        self.save()?;
        // A split is committed by its manifest update. A data-only file left by
        // an interrupted split is not a completed bucket and can be replaced.
        self.discard_uncommitted(&relative)?;
        let started = Instant::now();
        let (artifact, children) = partition::split(
            &self.root,
            &bucket,
            self.manifest.source.output_sh,
            target,
            &mut self.manifest.next_bucket,
        )?;
        self.manifest.artifacts.push(artifact);
        self.manifest.buckets.splice(index..index + 1, children);
        *self
            .manifest
            .timings_seconds
            .entry("partition".into())
            .or_default() += started.elapsed().as_secs_f64();
        self.measure_scratch()?;
        self.save()
    }
}

fn lock(root: &Path) -> Result<File> {
    storage::reject_links(root)?;
    let path = root.join("job.lock");
    storage::reject_links(&path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    file.try_lock_exclusive()
        .context("job is already locked by another converter")?;
    Ok(file)
}
pub(crate) fn absolute_new(path: &Path) -> Result<PathBuf> {
    ensure!(path.file_name().is_some(), "path needs a filename");
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    storage::reject_links(&path)?;
    let parent = path
        .parent()
        .context("missing path parent")?
        .canonicalize()
        .context("path parent must already exist")?;
    Ok(parent.join(path.file_name().unwrap()))
}
fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    storage::reject_links(path)?;
    ensure!(
        path.metadata()?.len() <= 128 * 1024 * 1024,
        "checkpoint metadata exceeds 128 MiB guard"
    );
    Ok(serde_json::from_reader(BufReader::new(File::open(path)?))?)
}

/// Return None for legacy invocations; their parser and behavior are unchanged.
pub fn dispatch(args: Vec<OsString>) -> Option<Result<()>> {
    if args.first().is_some_and(|v| v == "index") {
        return Some(crate::rad_index::standalone(&args[1..]));
    }
    let recognized = [
        "--out-of-core",
        "--resume",
        "--cleanup",
        "--ooc-worker",
        "--validate-rad",
    ];
    if !args.iter().any(|v| recognized.iter().any(|&key| v == key)) {
        return None;
    }
    Some(run(args))
}
fn run(args: Vec<OsString>) -> Result<()> {
    if args.first().is_some_and(|v| v == "--ooc-worker") {
        ensure!(args.len() == 4, "invalid worker arguments");
        return worker(
            Path::new(&args[1]),
            Path::new(&args[2]),
            args[3]
                .to_str()
                .context("invalid coordinator PID")?
                .parse()?,
        );
    }
    if args.first().is_some_and(|v| v == "--validate-rad") {
        ensure!(args.len() == 2, "usage: --validate-rad <file.rad>");
        println!(
            "{}",
            serde_json::to_string_pretty(&validate::file(Path::new(&args[1]))?)?
        );
        return Ok(());
    }
    let mut input = None;
    let mut output = None;
    let mut directory = None;
    let mut coords = None;
    let mut resume = false;
    let mut cleanup = false;
    let mut max_sh = None;
    let mut memory_gib = 64;
    let mut workers = 8;
    let mut bucket_splats = 2_000_000;
    let mut algorithm_option = false;
    let mut seen = BTreeSet::new();
    let mut i = 0;
    while i < args.len() {
        let text = args[i].to_str().context("option must be valid Unicode")?;
        let (key, inline) = text
            .split_once('=')
            .map_or((text, None), |(k, v)| (k, Some(v)));
        ensure!(seen.insert(key.to_string()), "duplicate option {key}");
        if key == "--resume" {
            ensure!(inline.is_none(), "invalid resume option");
            resume = true;
            i += 1;
            continue;
        }
        if key == "--cleanup" {
            ensure!(inline.is_none(), "invalid cleanup option");
            cleanup = true;
            i += 1;
            continue;
        }
        ensure!(
            [
                "--out-of-core",
                "--output",
                "--coords",
                "--job-dir",
                "--memory-gib",
                "--workers",
                "--bucket-splats",
                "--max-sh"
            ]
            .contains(&key),
            "option {key} is incompatible with out-of-core conversion"
        );
        let value = if let Some(value) = inline {
            OsString::from(value)
        } else {
            i += 1;
            args.get(i).context("missing option value")?.clone()
        };
        match key {
            "--out-of-core" => input = Some(PathBuf::from(value)),
            "--output" => output = Some(PathBuf::from(value)),
            "--coords" => {
                coords = Some(
                    value
                        .to_str()
                        .context("invalid coordinates")?
                        .parse::<Coordinates>()?,
                )
            }
            "--job-dir" => directory = Some(PathBuf::from(value)),
            "--memory-gib" => {
                memory_gib = value.to_str().context("invalid memory budget")?.parse()?
            }
            "--workers" => workers = value.to_str().context("invalid worker count")?.parse()?,
            "--bucket-splats" => {
                bucket_splats = value.to_str().context("invalid bucket cap")?.parse()?;
                algorithm_option = true;
            }
            "--max-sh" => {
                max_sh = Some(value.to_str().context("invalid SH degree")?.parse()?);
                algorithm_option = true;
            }
            _ => unreachable!(),
        }
        i += 1;
    }
    ensure!(
        !(resume && cleanup),
        "resume and cleanup are mutually exclusive"
    );
    let concurrency = resources::concurrency(memory_gib, workers)?;
    ensure!(
        bucket_splats > 0 && bucket_splats <= 2_000_000,
        "bucket cap must be 1..2,000,000 for the 4 GiB worker guard"
    );
    let directory = directory.context("--job-dir is required")?;
    let mut job = if resume || cleanup {
        ensure!(
            input.is_none() && output.is_none() && !algorithm_option,
            "resume/cleanup uses immutable source, output, SH and bucket options from the job"
        );
        storage::reject_links(&directory)?;
        let root = directory.canonicalize()?;
        ensure!(
            root.join("manifest.json").is_file(),
            "not an out-of-core job directory"
        );
        let guard = lock(&root)?;
        let manifest: Manifest = read_json(&root.join("manifest.json"))
            .context("expected a v3 job with paired RAD and index outputs; use the original converter for older jobs")?;
        ensure!(
            coords.is_none_or(|c| c == manifest.source_coordinates),
            "source coordinates changed on resume"
        );
        ensure!(
            manifest.version == SCHEMA,
            "unsupported job manifest version"
        );
        ensure!(
            cleanup || manifest.producer == BUILD,
            "resume requires the exact producer build used to create this job"
        );
        Job {
            root,
            manifest,
            _lock: guard,
        }
    } else {
        let source_coordinates = coords.context("new out-of-core jobs require --coords")?;
        let source = input::probe(
            &input.context("--out-of-core requires an input PLY")?,
            max_sh,
        )?;
        let output = absolute_new(&output.context("--output is required")?)?;
        ensure!(!output.exists(), "refusing to overwrite existing output");
        let index_output = output.with_extension("radindex");
        ensure!(
            output
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("rad")),
            "expected a .rad output"
        );
        let temporary_output = partial_path(&output);
        let temporary_index_output = partial_path(&index_output);
        for path in [&index_output, &temporary_index_output] {
            storage::reject_links(path)?;
            ensure!(
                !path.try_exists()?,
                "refusing to overwrite existing index or temporary: {}",
                path.display()
            );
        }
        ensure!(
            !temporary_output.exists(),
            "adjacent output temporary already exists"
        );
        let root = absolute_new(&directory)?;
        if root.exists() {
            ensure!(
                fs::read_dir(&root)?.next().is_none(),
                "job directory must be empty"
            );
        } else {
            fs::create_dir(&root)?;
        }
        let guard = lock(&root)?;
        Job {
            root,
            _lock: guard,
            manifest: Manifest {
                version: SCHEMA,
                producer: BUILD.into(),
                source,
                output,
                temporary_output,
                source_coordinates,
                index_output,
                temporary_index_output,
                bucket_splats,
                canonical: None,
                buckets: Vec::new(),
                next_bucket: 1,
                artifacts: Vec::new(),
                portal_caps: BTreeMap::new(),
                subtrees: BTreeMap::new(),
                layouts: BTreeMap::new(),
                scratch: BTreeSet::new(),
                profile: None,
                chunks: Vec::new(),
                validation: None,
                index_validation: None,
                complete: false,
                cleaned: false,
                timings_seconds: BTreeMap::new(),
                worker_memory: BTreeMap::new(),
                coordinator_memory: None,
                actual_concurrency: 0,
                scratch_high_water_bytes: 0,
            },
        }
    };
    let m = &job.manifest;
    ensure!(
        m.index_output == m.output.with_extension("radindex")
            && m.output
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("rad"))
            && m.temporary_index_output == partial_path(&m.index_output)
            && m.validation.is_some() == m.index_validation.is_some(),
        "inconsistent RAD and index paths or receipts"
    );
    for p in [
        &m.output,
        &m.index_output,
        &m.temporary_output,
        &m.temporary_index_output,
    ] {
        storage::reject_links(p)?;
        ensure!(p != Path::new(&m.source.path), "output aliases source");
    }
    ensure!(
        job.manifest.output.is_absolute()
            && job.manifest.temporary_output == partial_path(&job.manifest.output),
        "invalid job output paths"
    );
    if cleanup {
        return clean(&mut job);
    }
    if job.manifest.complete {
        verify_final(&job)?;
        storage::atomic_json(&job.root.join("receipt.json"), &job.manifest)?;
        remove_verified_temporaries(&job.manifest)?;
        println!("Job is complete: {}", job.manifest.output.display());
        return Ok(());
    }
    ensure!(!job.manifest.cleaned, "cannot resume a cleaned job");
    ensure!(
        job.manifest.validation.is_some()
            || (!job.manifest.output.try_exists()? && !job.manifest.index_output.try_exists()?),
        "requested output appeared before publication"
    );
    let guard = Guard::coordinator(memory_gib)?;
    job.save()?;
    let started = Instant::now();
    convert(&mut job, concurrency, &guard)?;
    *job.manifest
        .timings_seconds
        .entry("coordinator_session".into())
        .or_default() += started.elapsed().as_secs_f64();
    job.manifest.coordinator_memory = Some(resources::self_measurement()?);
    job.measure_scratch()?;
    job.save()?;
    storage::atomic_json(&job.root.join("receipt.json"), &job.manifest)?;
    drop(guard);
    println!(
        "Completed {}. Checkpoints retained in {}",
        job.manifest.output.display(),
        job.root.display()
    );
    Ok(())
}

fn convert(job: &mut Job, concurrency: usize, guard: &Guard) -> Result<()> {
    let sh = job.manifest.source.output_sh;
    if job.manifest.canonical.is_none() {
        job.own_record("canonical.records");
        job.own_json("ingest.json");
        job.save()?;
        let receipt_path = job.root.join("ingest.json");
        let receipt: IngestReceipt = if receipt_path.exists() {
            let receipt: IngestReceipt = read_json(&receipt_path)?;
            ensure!(
                storage::sha256_file(Path::new(&job.manifest.source.path))?
                    == receipt.source.sha256,
                "source identity changed after committed ingestion"
            );
            receipt
        } else {
            job.discard_uncommitted("canonical.records")?;
            eprintln!(
                "Ingesting {} source splats",
                job.manifest.source.input_count
            );
            let started = Instant::now();
            let artifact = input::ingest(&job.root, &mut job.manifest.source)?;
            job.manifest
                .timings_seconds
                .insert("ingest".into(), started.elapsed().as_secs_f64());
            let receipt = IngestReceipt {
                producer: BUILD.into(),
                source: job.manifest.source.clone(),
                artifact,
            };
            storage::atomic_json(&receipt_path, &receipt)?;
            receipt
        };
        ensure!(
            receipt.producer == BUILD
                && receipt.source.path == job.manifest.source.path
                && receipt.source.output_sh == sh,
            "ingest receipt identity mismatch"
        );
        storage::verify(&job.root, &receipt.artifact, sh)?;
        job.manifest.source = receipt.source;
        job.manifest.buckets = vec![Bucket::from_artifact(0, &receipt.artifact)];
        job.manifest.canonical = Some(receipt.artifact.clone());
        job.manifest.artifacts.push(receipt.artifact);
        job.measure_scratch()?;
        crate::faults::checkpoint("ingest-receipt");
        job.save()?;
    } else {
        // Only needed on resume. Reading the input hash establishes immutable
        // identity; no source values are silently substituted from a changed file.
        ensure!(
            storage::sha256_file(Path::new(&job.manifest.source.path))?
                == job.manifest.source.sha256,
            "source identity changed since ingestion"
        );
        for artifact in &job.manifest.artifacts {
            storage::verify(&job.root, artifact, sh)?;
        }
    }
    while let Some(index) = job
        .manifest
        .buckets
        .iter()
        .position(|b| b.count > job.manifest.bucket_splats)
    {
        eprintln!(
            "Partitioning bucket {} ({} splats)",
            job.manifest.buckets[index].id, job.manifest.buckets[index].count
        );
        job.split(index, job.manifest.bucket_splats)?;
    }
    build_buckets(job, concurrency, guard)?;

    let started = Instant::now();
    let plan = {
        let sources: Vec<(&Artifact, u64, u64)> = job
            .manifest
            .buckets
            .iter()
            .map(|b| {
                if let Some(layout) = job.manifest.layouts.get(&b.id) {
                    (&layout.artifact, layout.portal_count, layout.body_count)
                } else {
                    let subtree = &job.manifest.subtrees[&b.id];
                    (&subtree.artifact, subtree.portal_count, subtree.body_count)
                }
            })
            .collect();
        TopPlan::build(&job.root, &sources, sh)?
    };
    job.manifest
        .timings_seconds
        .insert("assemble_top".into(), started.elapsed().as_secs_f64());

    layout_buckets(job, &plan, concurrency, guard)?;

    let layouts: Vec<_> = job
        .manifest
        .buckets
        .iter()
        .map(|b| job.manifest.layouts[&b.id].clone())
        .collect();
    let started = Instant::now();
    let assembly = Assembly::finalize(plan, &job.root, &layouts)?;
    job.manifest
        .timings_seconds
        .insert("assemble_finalize".into(), started.elapsed().as_secs_f64());

    if job.manifest.profile.is_none() {
        eprintln!("Resolving global profile over {} nodes", assembly.count);
        let started = Instant::now();
        job.manifest.profile = Some(assembly.profile(&job.root, &layouts)?);
        job.manifest
            .timings_seconds
            .insert("profile".into(), started.elapsed().as_secs_f64());
        job.save()?;
    }
    if job.manifest.validation.is_none() {
        let started = Instant::now();
        encode(job, &assembly, &layouts, concurrency)?;
        job.manifest
            .timings_seconds
            .insert("encode".into(), started.elapsed().as_secs_f64());
        eprintln!("Validating complete temporary RAD");
        let started = Instant::now();
        // The uncommitted partial has a dedicated job-owned name. Never
        // truncate an existing file in place (it could be a hard link).
        let tmp = &job.manifest.temporary_index_output;
        storage::reject_links(tmp)?;
        if tmp.try_exists()? {
            fs::remove_file(tmp)?;
        }
        let (validation, index) = validate::file_with_index(
            &job.manifest.temporary_output,
            tmp,
            job.manifest.source_coordinates,
            true,
        )?;
        ensure!(
            validation.count == assembly.count
                && validation.leaves == job.manifest.canonical.as_ref().unwrap().count,
            "final graph leaf coverage mismatch"
        );
        job.manifest.validation = Some(validation);
        job.manifest.index_validation = Some(index);
        job.manifest
            .timings_seconds
            .insert("validate".into(), started.elapsed().as_secs_f64());
        job.measure_scratch()?;
        job.save()?;
    }
    crate::faults::checkpoint("index-receipt");
    let m = &job.manifest;
    if m.output.try_exists()? {
        verify_rad(job)?;
    } else {
        ensure!(
            !m.index_output.try_exists()?,
            "index appeared before RAD publication"
        );
        verify_index(m, &m.temporary_index_output)?;
        let receipt = m.validation.as_ref().unwrap();
        ensure!(
            storage::sha256_file(&job.manifest.temporary_output)? == receipt.sha256,
            "validated temporary output changed"
        );
        storage::reject_links(&job.manifest.output)?;
        // Durable no-overwrite publication. The temporary is adjacent, hence
        // on the same filesystem; a committed validation receipt precedes it.
        storage::commit_new(&job.manifest.temporary_output, &job.manifest.output)
            .context("cannot publish output without overwriting")?;
    }
    crate::faults::checkpoint("publish-rad");
    if !m.index_output.try_exists()? {
        verify_index(m, &m.temporary_index_output)?;
        storage::commit_new(&m.temporary_index_output, &m.index_output)
            .context("cannot publish index without overwriting")?;
    }
    verify_index(m, &m.index_output)?;
    crate::faults::checkpoint("publish-index");
    job.manifest.complete = true;
    job.save()?;
    crate::faults::checkpoint("publish-manifest");
    storage::atomic_json(&job.root.join("receipt.json"), &job.manifest)?;
    remove_verified_temporaries(&job.manifest)?;
    Ok(())
}

struct Running {
    child: Child,
    _stdin: ChildStdin,
    guard: Guard,
    bucket: u64,
}
impl Drop for Running {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
fn build_request_name(id: u64) -> String {
    format!("workers/{id:08}.request.json")
}
fn build_receipt_name(id: u64) -> String {
    format!("workers/{id:08}.receipt.json")
}
fn layout_request_name(id: u64) -> String {
    format!("layouts/{id:08}.request.json")
}
fn layout_receipt_name(id: u64) -> String {
    format!("layouts/{id:08}.receipt.json")
}

fn acquire_lease(root: &Path, lease_name: &str, label: &str) -> Result<File> {
    let lease_path = storage::owned(root, lease_name)?;
    fs::create_dir_all(lease_path.parent().unwrap())?;
    let lease = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lease_path)?;
    // An old worker can briefly outlive a killed coordinator. Never discard
    // its files while it still owns the bucket lease.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if lease.try_lock_exclusive().is_ok() {
            return Ok(lease);
        }
        ensure!(
            Instant::now() < deadline,
            "previous worker for {label} is still shutting down"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn spawn_worker(
    root: &Path,
    request_path: &Path,
    log_path: &Path,
    bucket: u64,
    lease: File,
) -> Result<Running> {
    let stdout = File::create(log_path)?;
    let stderr = stdout.try_clone()?;
    let mut child = Command::new(std::env::current_exe()?)
        .arg("--ooc-worker")
        .arg(root)
        .arg(request_path)
        .arg(std::process::id().to_string())
        .stdin(Stdio::piped())
        .stdout(stdout)
        .stderr(stderr)
        .spawn()?;
    let guard = match Guard::worker(&child) {
        Ok(guard) => guard,
        Err(error) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        }
    };
    let mut stdin = child.stdin.take().context("worker start pipe missing")?;
    stdin.write_all(b"G")?;
    stdin.flush()?;
    drop(lease);
    Ok(Running {
        child,
        _stdin: stdin,
        guard,
        bucket,
    })
}

fn build_buckets(job: &mut Job, concurrency: usize, guard: &Guard) -> Result<()> {
    let default_cap = (TOP_PORTAL_TARGET / job.manifest.buckets.len().max(1))
        .clamp(1, MAX_PORTALS_PER_BUCKET);
    for bucket in &job.manifest.buckets {
        job.manifest
            .portal_caps
            .entry(bucket.id)
            .or_insert(default_cap);
    }
    let mut pending = VecDeque::new();
    for bucket in job.manifest.buckets.clone() {
        // If Stage 3 already committed a phase-aligned layout for this bucket,
        // its Stage 1 subtree file may already have been reclaimed; Stage 3
        // verifies the committed layout artifact.
        if job.manifest.layouts.contains_key(&bucket.id) {
            ensure!(
                job.manifest.subtrees.contains_key(&bucket.id),
                "missing subtree record for laid-out bucket"
            );
            continue;
        }
        let path = storage::owned(&job.root, &build_receipt_name(bucket.id))?;
        if path.exists() {
            let receipt: WorkerReceipt = read_json(&path)?;
            ensure!(receipt.producer == BUILD, "worker producer mismatch");
            if let Some(subtree) = receipt.subtree {
                ensure!(
                    subtree.bucket == bucket.id && subtree.input_sha256 == bucket.sha256,
                    "worker bucket identity mismatch"
                );
                storage::verify(&job.root, &subtree.artifact, job.manifest.source.output_sh)?;
                job.manifest.subtrees.insert(bucket.id, subtree);
                continue;
            }
        }
        ensure!(
            !job.manifest.subtrees.contains_key(&bucket.id),
            "missing completed subtree receipt"
        );
        pending.push_back(bucket.id);
    }
    if pending.is_empty() {
        return Ok(());
    }
    let remaining_records = job
        .manifest
        .buckets
        .iter()
        .filter(|b| !job.manifest.subtrees.contains_key(&b.id))
        .try_fold(0_u64, |n, b| {
            n.checked_add(b.count)
                .context("remaining bucket count overflow")
        })?;
    storage::require_space(
        &job.root,
        remaining_records
            .checked_mul(2 * Record::size(job.manifest.source.output_sh) as u64)
            .context("remaining hierarchy scratch estimate overflow")?,
    )?;
    let mut running = Vec::<Running>::new();
    let mut limited_pids = BTreeSet::new();
    let started = Instant::now();
    while !pending.is_empty() || !running.is_empty() {
        while running.len() < concurrency && !pending.is_empty() {
            let id = pending.pop_front().unwrap();
            let bucket = job
                .manifest
                .buckets
                .iter()
                .find(|b| b.id == id)
                .unwrap()
                .clone();
            let max_roots = job.manifest.portal_caps[&id];
            let request = build_request_name(id);
            let receipt = build_receipt_name(id);
            let lease_name = format!("workers/{id:08}.lease");
            job.manifest.scratch.insert(lease_name.clone());
            job.own_json(&request);
            job.own_json(&receipt);
            job.own_record(&format!("subtrees/bucket-{id:08}.records"));
            let log = format!("workers/{id:08}.log");
            job.manifest.scratch.insert(log.clone());
            job.save()?;
            let lease = acquire_lease(&job.root, &lease_name, &format!("bucket {id}"))?;
            let finished_receipt = storage::owned(&job.root, &receipt)?;
            if finished_receipt.exists() {
                let previous: WorkerReceipt = read_json(&finished_receipt)?;
                if let Some(subtree) = previous.subtree {
                    ensure!(
                        previous.producer == BUILD && subtree.input_sha256 == bucket.sha256,
                        "late worker identity mismatch"
                    );
                    storage::verify(&job.root, &subtree.artifact, job.manifest.source.output_sh)?;
                    job.manifest.subtrees.insert(id, subtree);
                    job.save()?;
                    continue;
                }
            }
            job.discard_uncommitted(&format!("subtrees/bucket-{id:08}.records"))?;
            let old_receipt = storage::owned(&job.root, &receipt)?;
            if old_receipt.exists() {
                let previous: WorkerReceipt = read_json(&old_receipt)?;
                ensure!(
                    previous.subtree.is_none(),
                    "cannot discard completed worker receipt"
                );
                fs::remove_file(old_receipt)?;
            }
            let request_path = storage::owned(&job.root, &request)?;
            storage::atomic_json(
                &request_path,
                &Request {
                    producer: BUILD.into(),
                    sh: job.manifest.source.output_sh,
                    lease: lease_name,
                    receipt,
                    task: WorkerTask::Build { bucket, max_roots },
                },
            )?;
            let log_path = storage::owned(&job.root, &log)?;
            let spawned = spawn_worker(&job.root, &request_path, &log_path, id, lease)?;
            running.push(spawned);
            job.manifest.actual_concurrency = job.manifest.actual_concurrency.max(running.len());
            eprintln!("Started bucket {id}; active workers {}", running.len());
        }
        limited_pids.extend(guard.limit_pids());
        let mut finished = None;
        for (i, active) in running.iter_mut().enumerate() {
            if let Some(status) = active.child.try_wait()? {
                finished = Some((i, status));
                break;
            }
        }
        let Some((index, status)) = finished else {
            std::thread::sleep(Duration::from_millis(100));
            continue;
        };
        let active = running.swap_remove(index);
        let path = storage::owned(&job.root, &build_receipt_name(active.bucket))?;
        let receipt: Option<WorkerReceipt> = if path.exists() {
            Some(read_json(&path)?)
        } else {
            None
        };
        limited_pids.extend(guard.limit_pids());
        limited_pids.extend(active.guard.limit_pids());
        let limit_hit = limited_pids.remove(&active.child.id());
        #[cfg(windows)]
        job.manifest
            .worker_memory
            .insert(active.bucket, active.guard.measurement()?);
        if status.success() {
            let receipt = receipt.context("successful worker omitted receipt")?;
            ensure!(receipt.producer == BUILD, "worker identity mismatch");
            let subtree = receipt
                .subtree
                .context("successful worker omitted subtree")?;
            storage::verify(&job.root, &subtree.artifact, job.manifest.source.output_sh)?;
            #[cfg(target_os = "linux")]
            job.manifest
                .worker_memory
                .insert(active.bucket, receipt.memory);
            job.manifest
                .timings_seconds
                .insert(format!("bucket-{}", active.bucket), receipt.seconds);
            job.manifest.subtrees.insert(active.bucket, subtree);
            job.save()?;
        } else if limit_hit
            || receipt
                .as_ref()
                .is_some_and(|v| v.producer == BUILD && v.subdivide)
        {
            let index = job
                .manifest
                .buckets
                .iter()
                .position(|b| b.id == active.bucket)
                .unwrap();
            let count = job.manifest.buckets[index].count;
            ensure!(
                count > MIN_SPLIT,
                "bucket {} still exceeds memory/fanout guard at {} splats; checkpoints retained",
                active.bucket,
                count
            );
            let target = (count / 2).max(MIN_SPLIT);
            let parent_cap = job
                .manifest
                .portal_caps
                .get(&active.bucket)
                .copied()
                .unwrap_or(1);
            let previous: BTreeSet<_> = job.manifest.buckets.iter().map(|b| b.id).collect();
            job.split(index, target)?;
            let new_ids: Vec<u64> = job
                .manifest
                .buckets
                .iter()
                .filter(|b| !previous.contains(&b.id))
                .map(|b| b.id)
                .collect();
            let child_cap = (parent_cap / new_ids.len().max(1)).max(1);
            for &child_id in &new_ids {
                job.manifest.portal_caps.insert(child_id, child_cap);
            }
            pending.extend(new_ids);
        } else {
            bail!(
                "bucket {} failed ({status}): {}; checkpoints retained, no unclassified retry",
                active.bucket,
                receipt
                    .and_then(|v| v.error)
                    .unwrap_or_else(|| "see worker log".into())
            );
        }
    }
    job.manifest
        .timings_seconds
        .insert("hierarchy_wall".into(), started.elapsed().as_secs_f64());
    job.measure_scratch()?;
    job.save()
}

fn reclaim_subtree_file(job: &Job, subtree: &Subtree, layout: &BucketLayout) -> Result<()> {
    if layout.artifact.path != subtree.artifact.path {
        let old = storage::owned(&job.root, &subtree.artifact.path)?;
        if old.exists() {
            fs::remove_file(old)?;
        }
    }
    Ok(())
}

fn layout_buckets(
    job: &mut Job,
    plan: &TopPlan,
    concurrency: usize,
    guard: &Guard,
) -> Result<()> {
    let sh = job.manifest.source.output_sh;
    let mut pending = VecDeque::new();
    let mut max_pending_bytes = 0_u64;
    let mut changed = false;

    for (b, bucket) in job.manifest.buckets.clone().into_iter().enumerate() {
        let subtree = job.manifest.subtrees[&bucket.id].clone();
        let phase = if subtree.body_count == 0 {
            0
        } else {
            (plan.body_bases[b] % CHUNK_SIZE) as usize
        };
        if let Some(existing) = job.manifest.layouts.get(&bucket.id).cloned() {
            ensure!(
                existing.bucket == bucket.id
                    && existing.phase == phase
                    && existing.source_sha256 == subtree.artifact.sha256
                    && existing.portal_count == subtree.portal_count
                    && existing.body_count == subtree.body_count,
                "committed layout identity mismatch for bucket {}",
                bucket.id
            );
            storage::verify(&job.root, &existing.artifact, sh)?;
            reclaim_subtree_file(job, &subtree, &existing)?;
            continue;
        }
        if subtree.body_count == 0 || phase == 0 {
            storage::verify(&job.root, &subtree.artifact, sh)?;
            let layout = BucketLayout {
                bucket: bucket.id,
                source_sha256: subtree.artifact.sha256.clone(),
                phase: 0,
                artifact: subtree.artifact.clone(),
                portal_count: subtree.portal_count,
                body_count: subtree.body_count,
            };
            job.manifest.layouts.insert(bucket.id, layout);
            changed = true;
            continue;
        }
        let receipt_path = storage::owned(&job.root, &layout_receipt_name(bucket.id))?;
        if receipt_path.exists() {
            let receipt: WorkerReceipt = read_json(&receipt_path)?;
            ensure!(receipt.producer == BUILD, "layout worker producer mismatch");
            if let Some(layout) = receipt.layout {
                if layout.bucket == bucket.id
                    && layout.phase == phase
                    && layout.source_sha256 == subtree.artifact.sha256
                {
                    storage::verify(&job.root, &layout.artifact, sh)?;
                    job.manifest.layouts.insert(bucket.id, layout.clone());
                    job.save()?;
                    reclaim_subtree_file(job, &subtree, &layout)?;
                    changed = false;
                    continue;
                }
            }
        }
        max_pending_bytes = max_pending_bytes.max(subtree.artifact.bytes);
        pending.push_back((bucket.id, phase));
    }
    if changed {
        job.save()?;
    }
    if pending.is_empty() {
        return Ok(());
    }
    // Completed layout files immediately reclaim their superseded Stage 1
    // subtree file, so concurrent extra disk space is bounded by `concurrency`.
    let needed = max_pending_bytes
        .checked_mul(pending.len().min(concurrency) as u64)
        .context("layout space estimate overflow")?;
    storage::require_space(&job.root, needed)?;

    let mut running = Vec::<Running>::new();
    let started = Instant::now();
    while !pending.is_empty() || !running.is_empty() {
        while running.len() < concurrency && !pending.is_empty() {
            let (id, phase) = pending.pop_front().unwrap();
            let subtree = job.manifest.subtrees[&id].clone();
            let request = layout_request_name(id);
            let receipt = layout_receipt_name(id);
            let lease_name = format!("layouts/{id:08}.lease");
            let record_name = format!("layouts/bucket-{id:08}.records");
            let log = format!("layouts/{id:08}.log");
            job.manifest.scratch.insert(lease_name.clone());
            job.own_json(&request);
            job.own_json(&receipt);
            job.own_record(&record_name);
            job.manifest.scratch.insert(log.clone());
            job.save()?;
            let lease = acquire_lease(&job.root, &lease_name, &format!("layout bucket {id}"))?;
            let finished_receipt = storage::owned(&job.root, &receipt)?;
            if finished_receipt.exists() {
                let previous: WorkerReceipt = read_json(&finished_receipt)?;
                if let Some(layout) = previous.layout {
                    ensure!(
                        previous.producer == BUILD
                            && layout.phase == phase
                            && layout.source_sha256 == subtree.artifact.sha256,
                        "late layout worker identity mismatch"
                    );
                    storage::verify(&job.root, &layout.artifact, sh)?;
                    job.manifest.layouts.insert(id, layout.clone());
                    job.save()?;
                    reclaim_subtree_file(job, &subtree, &layout)?;
                    continue;
                }
            }
            job.discard_uncommitted(&record_name)?;
            let old_receipt = storage::owned(&job.root, &receipt)?;
            if old_receipt.exists() {
                let previous: WorkerReceipt = read_json(&old_receipt)?;
                ensure!(
                    previous.layout.is_none(),
                    "cannot discard completed layout receipt"
                );
                fs::remove_file(old_receipt)?;
            }
            let request_path = storage::owned(&job.root, &request)?;
            storage::atomic_json(
                &request_path,
                &Request {
                    producer: BUILD.into(),
                    sh,
                    lease: lease_name,
                    receipt,
                    task: WorkerTask::Layout { subtree, phase },
                },
            )?;
            let log_path = storage::owned(&job.root, &log)?;
            let spawned = spawn_worker(&job.root, &request_path, &log_path, id, lease)?;
            running.push(spawned);
            job.manifest.actual_concurrency = job.manifest.actual_concurrency.max(running.len());
        }
        let _ = guard.limit_pids();
        let mut finished = None;
        for (i, active) in running.iter_mut().enumerate() {
            if let Some(status) = active.child.try_wait()? {
                finished = Some((i, status));
                break;
            }
        }
        let Some((index, status)) = finished else {
            std::thread::sleep(Duration::from_millis(50));
            continue;
        };
        let active = running.swap_remove(index);
        let path = storage::owned(&job.root, &layout_receipt_name(active.bucket))?;
        let receipt: Option<WorkerReceipt> = if path.exists() {
            Some(read_json(&path)?)
        } else {
            None
        };
        if status.success() {
            let receipt = receipt.context("successful layout worker omitted receipt")?;
            ensure!(receipt.producer == BUILD, "layout worker identity mismatch");
            let layout = receipt
                .layout
                .context("successful layout worker omitted layout")?;
            storage::verify(&job.root, &layout.artifact, sh)?;
            let subtree = job.manifest.subtrees[&active.bucket].clone();
            job.manifest.layouts.insert(active.bucket, layout.clone());
            job.save()?;
            reclaim_subtree_file(job, &subtree, &layout)?;
        } else {
            bail!(
                "layout for bucket {} failed ({status}): {}; checkpoints retained",
                active.bucket,
                receipt
                    .and_then(|v| v.error)
                    .unwrap_or_else(|| "see layout worker log".into())
            );
        }
    }
    job.manifest
        .timings_seconds
        .insert("layout_wall".into(), started.elapsed().as_secs_f64());
    job.measure_scratch()?;
    job.save()
}

fn worker(root: &Path, request: &Path, parent: u32) -> Result<()> {
    resources::parent_death_guard(parent)?;
    let mut gate = [0];
    std::io::stdin().read_exact(&mut gate)?;
    ensure!(gate == *b"G", "invalid worker start gate");
    resources::worker_limit()?;
    // The coordinator owns the write end. An interrupted coordinator cannot
    // leave an unguarded orphan operating on a newly resumed job.
    std::thread::spawn(|| {
        let mut byte = [0];
        let _ = std::io::stdin().read(&mut byte);
        std::process::exit(125);
    });
    let request: Request = read_json(request)?;
    ensure!(
        request.producer == BUILD,
        "worker producer differs from coordinator"
    );
    let lease = OpenOptions::new()
        .read(true)
        .write(true)
        .open(storage::owned(root, &request.lease)?)?;
    lease.lock_exclusive()?;
    resources::parent_death_guard(parent)?;

    let started = Instant::now();
    let (subtree_out, layout_out, subdivide, error, success) = match request.task {
        WorkerTask::Build { bucket, max_roots } => {
            #[cfg(feature = "test-hooks")]
            if std::env::var("SPARK_OOC_FAULT")
                .is_ok_and(|v| v == format!("worker-pause-{}", bucket.id))
            {
                fs::write(
                    storage::owned(root, &format!("workers/{:08}.ready", bucket.id))?,
                    b"lease held",
                )?;
                std::thread::sleep(Duration::from_secs(30));
            }
            crate::faults::checkpoint(&format!("worker-{}", bucket.id));
            #[cfg(all(windows, feature = "test-hooks"))]
            if std::env::var("SPARK_OOC_FAULT")
                .is_ok_and(|v| v == format!("worker-limit-{}", bucket.id))
            {
                use windows_sys::Win32::System::Memory::{
                    VirtualAlloc, MEM_COMMIT, MEM_RESERVE, PAGE_READWRITE,
                };
                let allocation = unsafe {
                    VirtualAlloc(
                        std::ptr::null(),
                        (resources::PROCESS_LIMIT + 65536) as usize,
                        MEM_COMMIT | MEM_RESERVE,
                        PAGE_READWRITE,
                    )
                };
                ensure!(
                    allocation.is_null(),
                    "resource guard allowed an oversized allocation"
                );
                std::process::exit(87);
            }
            let result = subtree::build(root, &bucket, request.sh, max_roots);
            let subdivide = result
                .as_ref()
                .err()
                .and_then(|v| v.downcast_ref::<BuildError>())
                .is_some_and(|v| matches!(v, BuildError::ChildCount { .. }));
            let error = result.as_ref().err().map(|v| format!("{v:#}"));
            let success = result.is_ok();
            (result.ok(), None, subdivide, error, success)
        }
        WorkerTask::Layout { subtree, phase } => {
            crate::faults::checkpoint(&format!("layout-{}", subtree.bucket));
            let result = subtree::layout_phase(root, &subtree, request.sh, phase);
            let error = result.as_ref().err().map(|v| format!("{v:#}"));
            let success = result.is_ok();
            (None, result.ok(), false, error, success)
        }
    };

    let receipt = WorkerReceipt {
        producer: BUILD.into(),
        subtree: subtree_out,
        layout: layout_out,
        error,
        subdivide,
        seconds: started.elapsed().as_secs_f64(),
        memory: resources::self_measurement()?,
    };
    storage::atomic_json(&storage::owned(root, &request.receipt)?, &receipt)?;
    crate::faults::checkpoint("worker-receipt");
    ensure!(success, "{}", receipt.error.unwrap_or_default());
    Ok(())
}

fn read_chunk_journal(path: &Path) -> Result<Vec<ChunkReceipt>> {
    storage::reject_links(path)?;
    let mut receipts = Vec::new();
    let reader = BufReader::with_capacity(IO_BUFFER, File::open(path)?);
    for line in reader.lines() {
        let Ok(line) = line else {
            break;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<ChunkReceipt>(trimmed) {
            Ok(receipt) => receipts.push(receipt),
            // A crash mid-append can leave an incomplete trailing JSON line.
            // Stop here; RadStreamWriter::resume verifies all prior receipts
            // and truncates any uncommitted tail bytes.
            Err(_) => break,
        }
    }
    Ok(receipts)
}

fn write_chunk_journal(path: &Path, chunks: &[ChunkReceipt]) -> Result<BufWriter<File>> {
    storage::reject_links(path)?;
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    let mut writer = BufWriter::with_capacity(IO_BUFFER, file);
    for chunk in chunks {
        serde_json::to_writer(&mut writer, chunk)?;
        writer.write_all(b"\n")?;
    }
    writer.flush()?;
    writer.get_ref().sync_data()?;
    Ok(writer)
}

fn encode(
    job: &mut Job,
    assembly: &Assembly,
    layouts: &[BucketLayout],
    concurrency: usize,
) -> Result<()> {
    let profile = job.manifest.profile.clone().unwrap();
    let comment = "spark-sc out-of-core v1".to_string();
    storage::reject_links(&job.manifest.temporary_output)?;
    job.manifest.scratch.insert("chunks.jsonl".into());
    let journal_path = storage::owned(&job.root, "chunks.jsonl")?;
    if journal_path.exists() {
        let journal = read_chunk_journal(&journal_path)?;
        if journal.len() > job.manifest.chunks.len() {
            ensure!(
                journal
                    .iter()
                    .zip(&job.manifest.chunks)
                    .all(|(a, b)| a.offset == b.offset
                        && a.bytes == b.bytes
                        && a.sha256 == b.sha256),
                "chunk journal disagrees with manifest prefix"
            );
            job.manifest.chunks = journal;
        }
    }
    storage::require_space(
        job.manifest.output.parent().unwrap(),
        assembly
            .count
            .saturating_sub((job.manifest.chunks.len() as u64).saturating_mul(CHUNK_SIZE))
            .checked_mul(64)
            .and_then(|bytes| bytes.checked_add(16 * 1024 * 1024))
            .context("output size overflow")?,
    )?;
    if job.manifest.chunks.is_empty() && job.manifest.temporary_output.exists() {
        fs::remove_file(&job.manifest.temporary_output)?;
    }
    let mut writer = if job.manifest.temporary_output.exists() {
        RadStreamWriter::resume(
            &job.manifest.temporary_output,
            assembly.count,
            profile.clone(),
            comment,
            job.manifest.chunks.clone(),
        )?
    } else {
        ensure!(
            job.manifest.chunks.is_empty(),
            "committed output file is missing"
        );
        RadStreamWriter::create(
            &job.manifest.temporary_output,
            assembly.count,
            profile.clone(),
            comment,
        )?
    };
    let mut journal = write_chunk_journal(&journal_path, &job.manifest.chunks)?;
    let sh = job.manifest.source.output_sh;
    let start = (job.manifest.chunks.len() as u64 * CHUNK_SIZE).min(assembly.count);
    let mut unsynced = 0_usize;
    if start < assembly.count {
        let root = job.root.clone();
        // A fixed submission window bounds both work and out-of-order results.
        // A slow first chunk cannot permit submission beyond this window.
        let window = concurrency.clamp(1, MAX_ENCODE_WINDOW);
        let mut pending = Vec::with_capacity(window);
        assembly.visit(&root, layouts, start, |base, records| {
            pending.push((base, records));
            if pending.len() == window {
                unsynced += encode_window(
                    job,
                    &mut writer,
                    &mut journal,
                    &profile,
                    sh,
                    std::mem::take(&mut pending),
                )?;
                if unsynced >= CHUNK_CHECKPOINT_INTERVAL {
                    sync_chunk_checkpoint(&mut writer, &mut journal)?;
                    unsynced = 0;
                }
            }
            Ok(())
        })?;
        if !pending.is_empty() {
            unsynced += encode_window(job, &mut writer, &mut journal, &profile, sh, pending)?;
        }
    }
    if unsynced > 0 {
        sync_chunk_checkpoint(&mut writer, &mut journal)?;
    }
    drop(journal);
    writer.finish()?;
    job.measure_scratch()?;
    job.save()?;
    if journal_path.exists() {
        fs::remove_file(&journal_path)?;
    }
    Ok(())
}

fn sync_chunk_checkpoint(
    writer: &mut RadStreamWriter,
    journal: &mut BufWriter<File>,
) -> Result<()> {
    writer.sync()?;
    journal.flush()?;
    journal.get_ref().sync_data()?;
    Ok(())
}

fn encode_window(
    job: &mut Job,
    writer: &mut RadStreamWriter,
    journal: &mut BufWriter<File>,
    profile: &ResolvedRadProfile,
    sh: usize,
    work: Vec<(u64, Vec<Record>)>,
) -> Result<usize> {
    let results = ordered_window(work, |(base, records)| {
        let count = records.len();
        profile
            .encoder(ChunkGetter::new(records, sh))
            .encode_chunk_at(0, count, base, &mut RadChunkBuffers::default())
    })?;
    let count = results.len();
    for result in results {
        let receipt = writer.append(&result)?;
        serde_json::to_writer(&mut *journal, &receipt)?;
        journal.write_all(b"\n")?;
        job.manifest.chunks.push(receipt);
    }
    crate::faults::checkpoint("output-before-manifest");
    Ok(count)
}
fn ordered_window<T: Send, R: Send>(
    work: Vec<T>,
    encode: impl Fn(T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    ensure!(
        work.len() <= MAX_ENCODE_WINDOW,
        "encoding submission window exceeded"
    );
    std::thread::scope(|scope| {
        let encode = &encode;
        let handles: Vec<_> = work
            .into_iter()
            .map(|item| scope.spawn(move || encode(item)))
            .collect();
        handles
            .into_iter()
            .map(|v| {
                v.join()
                    .map_err(|_| anyhow::anyhow!("encoder thread panicked"))?
            })
            .collect()
    })
}
fn partial_path(path: &Path) -> PathBuf {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".spark-ooc.partial");
    PathBuf::from(tmp)
}
fn verify_index(m: &Manifest, path: &Path) -> Result<()> {
    let receipt = m
        .index_validation
        .as_ref()
        .context("missing index receipt")?;
    ensure!(
        receipt.source_coordinates == m.source_coordinates,
        "index coordinates differ from job"
    );
    rad_index::verify(
        path,
        m.validation.as_ref().context("missing RAD receipt")?,
        receipt,
        true,
    )
}
fn remove_verified_temporaries(m: &Manifest) -> Result<()> {
    let rad = m.temporary_output.try_exists()?;
    let index = m.temporary_index_output.try_exists()?;
    if rad {
        storage::reject_links(&m.temporary_output)?;
        ensure!(
            storage::sha256_file(&m.temporary_output)?
                == m.validation
                    .as_ref()
                    .context("missing final receipt")?
                    .sha256,
            "unexpected temporary output after publication"
        );
    }
    if index {
        verify_index(m, &m.temporary_index_output)?;
    }
    if rad {
        fs::remove_file(&m.temporary_output)?;
    }
    if index {
        fs::remove_file(&m.temporary_index_output)?;
    }
    Ok(())
}
fn verify_final(job: &Job) -> Result<()> {
    verify_index(&job.manifest, &job.manifest.index_output)?;
    verify_rad(job)
}
fn verify_rad(job: &Job) -> Result<()> {
    storage::reject_links(&job.manifest.output)?;
    let expected = job
        .manifest
        .validation
        .as_ref()
        .context("missing final validation receipt")?;
    let actual = validate::file(&job.manifest.output)?;
    ensure!(
        actual.sha256 == expected.sha256
            && actual.count == expected.count
            && actual.bytes == expected.bytes
            && actual.leaves == expected.leaves
            && actual.rad_header_bytes == expected.rad_header_bytes
            && actual.rad_header_sha256 == expected.rad_header_sha256,
        "final output differs from receipt"
    );
    Ok(())
}
fn clean(job: &mut Job) -> Result<()> {
    ensure!(job.manifest.complete, "cleanup requires a completed job");
    verify_final(job)?;
    // A crash can leave a complete manifest just before receipt.json is written.
    if !job.root.join("receipt.json").try_exists()? {
        storage::atomic_json(&job.root.join("receipt.json"), &job.manifest)?;
    }
    // Resolve every path before the first removal; never traverse links or
    // recurse into directories. Unknown files, source, final output and receipts stay.
    let paths: Vec<_> = job
        .manifest
        .scratch
        .iter()
        .map(|v| storage::owned(&job.root, v))
        .collect::<Result<_>>()?;
    for path in &paths {
        ensure!(
            path != &job.manifest.output
                && path != &job.manifest.index_output
                && path != Path::new(&job.manifest.source.path),
            "scratch aliases preserved input/output"
        );
    }
    remove_verified_temporaries(&job.manifest)?;
    for path in paths {
        if path.exists() {
            ensure!(path.is_file(), "unexpected scratch directory");
            fs::remove_file(path)?;
        }
    }
    job.manifest.cleaned = true;
    job.save()?;
    println!("Removed manifest-owned scratch. Final output, manifest and receipt retained.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn slow_first_chunk_cannot_expand_reorder_window() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let completed = AtomicUsize::new(0);
        let result = ordered_window((0..MAX_ENCODE_WINDOW).collect(), |index| {
            if index == 0 {
                std::thread::sleep(Duration::from_millis(100));
                assert!(completed.load(Ordering::SeqCst) <= MAX_ENCODE_WINDOW - 1);
            }
            completed.fetch_add(1, Ordering::SeqCst);
            Ok(index)
        })
        .unwrap();
        assert_eq!(result, (0..MAX_ENCODE_WINDOW).collect::<Vec<_>>());
        assert!(ordered_window((0..MAX_ENCODE_WINDOW + 1).collect(), Ok).is_err());
    }
    #[test]
    fn concurrency_accounts_for_coordinator_and_worker_limits() {
        assert!(resources::concurrency(7, 8).is_err());
        assert!(resources::concurrency(64, 0).is_err());
        assert_eq!(resources::concurrency(8, 99).unwrap(), 1);
        assert!(resources::concurrency(16, 99).unwrap() <= 3);
    }
}
