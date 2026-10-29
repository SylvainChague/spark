use crate::{
    assembly::{Assembly, ChunkGetter},
    input::{self, SourceInfo},
    partition::{self, Bucket},
    rad_stream::{ChunkReceipt, RadStreamWriter, CHUNK_SIZE},
    records::Record,
    resources::{self, Guard, Measurement},
    storage::{self, Artifact},
    subtree::{self, Subtree},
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
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    time::{Duration, Instant},
};

const BUILD: &str = env!("SPARK_OOC_BUILD_ID");
const SCHEMA: u32 = 1;
const MIN_SPLIT: u64 = 32768;

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    producer: String,
    source: SourceInfo,
    output: PathBuf,
    temporary_output: PathBuf,
    bucket_splats: u64,
    canonical: Option<Artifact>,
    buckets: Vec<Bucket>,
    next_bucket: u64,
    artifacts: Vec<Artifact>,
    subtrees: BTreeMap<u64, Subtree>,
    scratch: BTreeSet<String>,
    profile: Option<ResolvedRadProfile>,
    chunks: Vec<ChunkReceipt>,
    validation: Option<Validation>,
    complete: bool,
    cleaned: bool,
    timings_seconds: BTreeMap<String, f64>,
    worker_memory: BTreeMap<u64, Measurement>,
    coordinator_memory: Option<Measurement>,
    actual_concurrency: usize,
    scratch_high_water_bytes: u64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Request {
    producer: String,
    sh: usize,
    bucket: Bucket,
}
#[derive(Serialize, Deserialize)]
struct WorkerReceipt {
    producer: String,
    subtree: Option<Subtree>,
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
    fn save(&mut self) -> Result<()> {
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
fn absolute_new(path: &Path) -> Result<PathBuf> {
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
    Ok(serde_json::from_reader(std::io::BufReader::new(
        File::open(path)?,
    ))?)
}

/// Return None for legacy invocations; their parser and behavior are unchanged.
pub fn dispatch(args: Vec<OsString>) -> Option<Result<()>> {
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
        let manifest: Manifest = read_json(&root.join("manifest.json"))?;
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
        let source = input::probe(
            &input.context("--out-of-core requires an input PLY")?,
            max_sh,
        )?;
        let output = absolute_new(&output.context("--output is required")?)?;
        ensure!(!output.exists(), "refusing to overwrite existing output");
        let mut temporary = output.as_os_str().to_os_string();
        temporary.push(".spark-ooc.partial");
        let temporary_output = PathBuf::from(temporary);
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
                bucket_splats,
                canonical: None,
                buckets: Vec::new(),
                next_bucket: 1,
                artifacts: Vec::new(),
                subtrees: BTreeMap::new(),
                scratch: BTreeSet::new(),
                profile: None,
                chunks: Vec::new(),
                validation: None,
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
    if cleanup {
        return clean(&mut job);
    }
    let mut expected_temporary = job.manifest.output.as_os_str().to_os_string();
    expected_temporary.push(".spark-ooc.partial");
    ensure!(
        job.manifest.output.is_absolute()
            && job.manifest.temporary_output == PathBuf::from(expected_temporary),
        "invalid job output paths"
    );
    ensure!(
        job.manifest.output != Path::new(&job.manifest.source.path),
        "output aliases source"
    );
    if job.manifest.complete {
        verify_final(&job)?;
        storage::atomic_json(&job.root.join("receipt.json"), &job.manifest)?;
        if job.manifest.temporary_output.exists() {
            storage::reject_links(&job.manifest.temporary_output)?;
            ensure!(
                storage::sha256_file(&job.manifest.temporary_output)?
                    == job.manifest.validation.as_ref().unwrap().sha256,
                "unexpected temporary output after publication"
            );
            fs::remove_file(&job.manifest.temporary_output)?;
        }
        println!("Job is complete: {}", job.manifest.output.display());
        return Ok(());
    }
    ensure!(!job.manifest.cleaned, "cannot resume a cleaned job");
    ensure!(
        job.manifest.validation.is_some() || !job.manifest.output.exists(),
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
    let subtrees: Vec<_> = job
        .manifest
        .buckets
        .iter()
        .map(|b| job.manifest.subtrees[&b.id].clone())
        .collect();
    let started = Instant::now();
    let assembly = Assembly::new(&subtrees, sh)?;
    job.manifest
        .timings_seconds
        .insert("assemble".into(), started.elapsed().as_secs_f64());
    if job.manifest.profile.is_none() {
        eprintln!("Resolving global profile over {} nodes", assembly.count);
        let started = Instant::now();
        job.manifest.profile = Some(assembly.profile(&job.root, &subtrees)?);
        job.manifest
            .timings_seconds
            .insert("profile".into(), started.elapsed().as_secs_f64());
        job.save()?;
    }
    if job.manifest.validation.is_none() {
        let started = Instant::now();
        encode(job, &assembly, &subtrees, concurrency)?;
        job.manifest
            .timings_seconds
            .insert("encode".into(), started.elapsed().as_secs_f64());
        eprintln!("Validating complete temporary RAD");
        let started = Instant::now();
        let validation = validate::file(&job.manifest.temporary_output)?;
        ensure!(
            validation.count == assembly.count
                && validation.leaves == job.manifest.canonical.as_ref().unwrap().count,
            "final graph leaf coverage mismatch"
        );
        job.manifest.validation = Some(validation);
        job.manifest
            .timings_seconds
            .insert("validate".into(), started.elapsed().as_secs_f64());
        job.save()?;
    }
    if job.manifest.output.exists() {
        verify_final(job)?;
    } else {
        let receipt = job.manifest.validation.as_ref().unwrap();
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
    job.manifest.complete = true;
    job.save()?;
    crate::faults::checkpoint("publish-manifest");
    storage::atomic_json(&job.root.join("receipt.json"), &job.manifest)?;
    // Both names refer to the verified file; remove only this job's temporary name.
    if job.manifest.temporary_output.exists() {
        storage::reject_links(&job.manifest.temporary_output)?;
        fs::remove_file(&job.manifest.temporary_output)?;
    }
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
fn request_name(id: u64) -> String {
    format!("workers/{id:08}.request.json")
}
fn receipt_name(id: u64) -> String {
    format!("workers/{id:08}.receipt.json")
}
fn build_buckets(job: &mut Job, concurrency: usize, guard: &Guard) -> Result<()> {
    let mut pending = VecDeque::new();
    for bucket in job.manifest.buckets.clone() {
        let path = storage::owned(&job.root, &receipt_name(bucket.id))?;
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
            let request = request_name(id);
            let receipt = receipt_name(id);
            let lease_name = format!("workers/{id:08}.lease");
            job.manifest.scratch.insert(lease_name.clone());
            job.own_json(&request);
            job.own_json(&receipt);
            job.own_record(&format!("subtrees/bucket-{id:08}.records"));
            let log = format!("workers/{id:08}.log");
            job.manifest.scratch.insert(log.clone());
            job.save()?;
            fs::create_dir_all(job.root.join("workers"))?;
            let lease = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(storage::owned(&job.root, &lease_name)?)?;
            // An old worker can briefly outlive a killed coordinator. Never
            // discard its files while it still owns the bucket lease.
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if lease.try_lock_exclusive().is_ok() {
                    break;
                }
                ensure!(
                    Instant::now() < deadline,
                    "previous worker for bucket {id} is still shutting down"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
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
                    bucket,
                },
            )?;
            let stdout = File::create(storage::owned(&job.root, &log)?)?;
            let stderr = stdout.try_clone()?;
            let mut child = Command::new(std::env::current_exe()?)
                .arg("--ooc-worker")
                .arg(&job.root)
                .arg(&request_path)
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
            running.push(Running {
                child,
                _stdin: stdin,
                guard,
                bucket: id,
            });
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
        let path = storage::owned(&job.root, &receipt_name(active.bucket))?;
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
            let previous: BTreeSet<_> = job.manifest.buckets.iter().map(|b| b.id).collect();
            job.split(index, target)?;
            pending.extend(
                job.manifest
                    .buckets
                    .iter()
                    .filter(|b| !previous.contains(&b.id))
                    .map(|b| b.id),
            );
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
        .open(storage::owned(
            root,
            &format!("workers/{:08}.lease", request.bucket.id),
        )?)?;
    lease.lock_exclusive()?;
    resources::parent_death_guard(parent)?;
    #[cfg(feature = "test-hooks")]
    if std::env::var("SPARK_OOC_FAULT")
        .is_ok_and(|v| v == format!("worker-pause-{}", request.bucket.id))
    {
        fs::write(
            storage::owned(root, &format!("workers/{:08}.ready", request.bucket.id))?,
            b"lease held",
        )?;
        std::thread::sleep(Duration::from_secs(30));
    }
    crate::faults::checkpoint(&format!("worker-{}", request.bucket.id));
    #[cfg(all(windows, feature = "test-hooks"))]
    if std::env::var("SPARK_OOC_FAULT")
        .is_ok_and(|v| v == format!("worker-limit-{}", request.bucket.id))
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
    let started = Instant::now();
    let result = subtree::build(root, &request.bucket, request.sh);
    let subdivide = result
        .as_ref()
        .err()
        .and_then(|v| v.downcast_ref::<BuildError>())
        .is_some_and(|v| matches!(v, BuildError::ChildCount { .. }));
    let error = result.as_ref().err().map(|v| format!("{v:#}"));
    let success = result.is_ok();
    let receipt = WorkerReceipt {
        producer: BUILD.into(),
        subtree: result.ok(),
        error,
        subdivide,
        seconds: started.elapsed().as_secs_f64(),
        memory: resources::self_measurement()?,
    };
    storage::atomic_json(
        &storage::owned(root, &receipt_name(request.bucket.id))?,
        &receipt,
    )?;
    crate::faults::checkpoint("worker-receipt");
    ensure!(success, "{}", receipt.error.unwrap_or_default());
    Ok(())
}

fn encode(
    job: &mut Job,
    assembly: &Assembly,
    subtrees: &[Subtree],
    concurrency: usize,
) -> Result<()> {
    let profile = job.manifest.profile.clone().unwrap();
    let comment = "spark-sc out-of-core v1".to_string();
    storage::reject_links(&job.manifest.temporary_output)?;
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
    let sh = job.manifest.source.output_sh;
    let start = (job.manifest.chunks.len() as u64 * CHUNK_SIZE).min(assembly.count);
    if start < assembly.count {
        let root = job.root.clone();
        // A fixed submission window bounds both work and out-of-order results.
        // A slow first chunk cannot permit submission beyond this window.
        let window = concurrency.clamp(1, 8);
        let mut pending = Vec::with_capacity(window);
        assembly.visit(&root, subtrees, start, |base, records| {
            pending.push((base, records));
            if pending.len() == window {
                encode_window(job, &mut writer, &profile, sh, std::mem::take(&mut pending))?;
            }
            Ok(())
        })?;
        if !pending.is_empty() {
            encode_window(job, &mut writer, &profile, sh, pending)?;
        }
    }
    writer.finish()
}
fn encode_window(
    job: &mut Job,
    writer: &mut RadStreamWriter,
    profile: &ResolvedRadProfile,
    sh: usize,
    work: Vec<(u64, Vec<Record>)>,
) -> Result<()> {
    let results = ordered_window(work, |(base, records)| {
        let count = records.len();
        profile
            .encoder(ChunkGetter::new(records, sh))
            .encode_chunk_at(0, count, base, &mut RadChunkBuffers::default())
    })?;
    for result in results {
        job.manifest.chunks.push(writer.append(&result)?);
    }
    crate::faults::checkpoint("output-before-manifest");
    job.save()
}
fn ordered_window<T: Send, R: Send>(
    work: Vec<T>,
    encode: impl Fn(T) -> Result<R> + Sync,
) -> Result<Vec<R>> {
    ensure!(work.len() <= 8, "encoding submission window exceeded");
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
fn verify_final(job: &Job) -> Result<()> {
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
            && actual.leaves == expected.leaves,
        "final output differs from receipt"
    );
    Ok(())
}
fn clean(job: &mut Job) -> Result<()> {
    ensure!(job.manifest.complete, "cleanup requires a completed job");
    verify_final(job)?;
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
            path != &job.manifest.output && path != Path::new(&job.manifest.source.path),
            "scratch aliases preserved input/output"
        );
    }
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
        let result = ordered_window((0..8).collect(), |index| {
            if index == 0 {
                std::thread::sleep(Duration::from_millis(100));
                assert!(completed.load(Ordering::SeqCst) <= 7);
            }
            completed.fetch_add(1, Ordering::SeqCst);
            Ok(index)
        })
        .unwrap();
        assert_eq!(result, (0..8).collect::<Vec<_>>());
        assert!(ordered_window((0..9).collect(), Ok).is_err());
    }
    #[test]
    fn concurrency_accounts_for_coordinator_and_worker_limits() {
        assert!(resources::concurrency(7, 8).is_err());
        assert!(resources::concurrency(64, 0).is_err());
        assert_eq!(resources::concurrency(8, 99).unwrap(), 1);
        assert!(resources::concurrency(16, 99).unwrap() <= 3);
    }
}
