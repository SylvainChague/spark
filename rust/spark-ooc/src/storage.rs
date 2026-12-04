use crate::records::{Bounds, Record, IO_BUFFER};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Read, Write},
    path::{Component, Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Artifact {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
    pub count: u64,
    pub bounds: Bounds,
}

pub fn reject_links(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        if let Ok(meta) = fs::symlink_metadata(ancestor) {
            ensure!(
                !meta.file_type().is_symlink(),
                "links are not allowed in job paths: {}",
                ancestor.display()
            );
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                ensure!(
                    meta.file_attributes() & 0x400 == 0,
                    "reparse points are not allowed in job paths: {}",
                    ancestor.display()
                );
            }
        }
    }
    Ok(())
}

pub fn owned(root: &Path, relative: &str) -> Result<PathBuf> {
    let path = Path::new(relative);
    ensure!(
        !relative.is_empty() && path.components().all(|c| matches!(c, Component::Normal(_))),
        "invalid job-owned path {relative}"
    );
    let path = root.join(path);
    reject_links(&path)?;
    ensure!(path.starts_with(root), "job path escapes root");
    Ok(path)
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut buffer = vec![0; IO_BUFFER];
    let mut hash = Sha256::new();
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

pub fn verify(root: &Path, artifact: &Artifact, sh: usize) -> Result<()> {
    let path = owned(root, &artifact.path)?;
    ensure!(
        artifact.bytes
            == artifact
                .count
                .checked_mul(Record::size(sh) as u64)
                .context("record size overflow")?,
        "inconsistent artifact size"
    );
    ensure!(
        fs::metadata(&path)?.len() == artifact.bytes,
        "artifact length mismatch: {}",
        path.display()
    );
    ensure!(
        sha256_file(&path)? == artifact.sha256,
        "artifact checksum mismatch: {}",
        path.display()
    );
    Ok(())
}

pub fn require_space(directory: &Path, bytes: u64) -> Result<()> {
    let available = fs2::available_space(directory)?;
    ensure!(
        available >= bytes.saturating_add(256 * 1024 * 1024),
        "insufficient scratch space in {}: need {} bytes plus 256 MiB reserve, available {}",
        directory.display(),
        bytes,
        available
    );
    Ok(())
}

pub fn atomic_replace(from: &Path, to: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use std::time::Duration;
        use windows_sys::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };
        let from: Vec<u16> = from.as_os_str().encode_wide().chain(Some(0)).collect();
        let to: Vec<u16> = to.as_os_str().encode_wide().chain(Some(0)).collect();
        // Windows readers, antivirus or indexers can briefly hold the destination
        // open without FILE_SHARE_DELETE. Retry transient sharing/access errors
        // for up to 5 seconds; permanent failures still stop the job.
        for attempt in 0..=50 {
            if unsafe {
                MoveFileExW(
                    from.as_ptr(),
                    to.as_ptr(),
                    MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
                )
            } != 0
            {
                return Ok(());
            }
            let error = std::io::Error::last_os_error();
            let retryable = matches!(error.raw_os_error(), Some(5 | 32));
            if !retryable || attempt == 50 {
                anyhow::bail!("atomic rename failed: {error}");
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        unreachable!()
    }
    #[cfg(not(windows))]
    {
        fs::rename(from, to)?;
        File::open(to.parent().context("missing parent")?)?.sync_all()?;
        Ok(())
    }
}

pub fn atomic_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    reject_links(path)?;
    let temporary = path.with_extension("json.new");
    reject_links(&temporary)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)?;
    write_buffered_json(&mut file, value)?;
    file.sync_all()?;
    drop(file);
    atomic_replace(&temporary, path)
}

fn write_buffered_json<T: Serialize>(output: &mut impl Write, value: &T) -> Result<()> {
    // serde_json emits individual punctuation, indentation and value fragments.
    // Sending each fragment to File produces hundreds of millions of syscalls
    // on large jobs. Keep the buffer bounded and surface its flush error before
    // the caller syncs the file and commits the checkpoint.
    let mut buffered = BufWriter::with_capacity(IO_BUFFER, output);
    serde_json::to_writer_pretty(&mut buffered, value)?;
    buffered.write_all(b"\n")?;
    buffered.flush()?;
    Ok(())
}

pub fn commit_new(from: &Path, to: &Path) -> Result<()> {
    reject_links(from)?;
    reject_links(to)?;
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{MoveFileExW, MOVEFILE_WRITE_THROUGH};
        let source: Vec<u16> = from.as_os_str().encode_wide().chain(Some(0)).collect();
        let destination: Vec<u16> = to.as_os_str().encode_wide().chain(Some(0)).collect();
        ensure!(
            unsafe {
                MoveFileExW(
                    source.as_ptr(),
                    destination.as_ptr(),
                    MOVEFILE_WRITE_THROUGH,
                )
            } != 0,
            "cannot commit new checkpoint without overwrite: {}",
            std::io::Error::last_os_error()
        );
    }
    #[cfg(unix)]
    {
        fs::hard_link(from, to)?;
        File::open(to.parent().context("missing checkpoint parent")?)?.sync_all()?;
        fs::remove_file(from)?;
        File::open(to.parent().unwrap())?.sync_all()?;
    }
    Ok(())
}

struct HashWriter {
    file: File,
    hash: Sha256,
    bytes: u64,
}
impl Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(bytes)?;
        self.hash.update(&bytes[..n]);
        self.bytes += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

pub struct RecordWriter {
    writer: BufWriter<HashWriter>,
    root: PathBuf,
    relative: String,
    temporary: PathBuf,
    sh: usize,
    count: u64,
    bounds: Bounds,
}
impl RecordWriter {
    pub fn create(root: &Path, relative: &str, sh: usize) -> Result<Self> {
        ensure!(sh <= 1, "unsupported SH degree");
        let path = owned(root, relative)?;
        fs::create_dir_all(path.parent().unwrap())?;
        ensure!(
            !path.exists(),
            "checkpoint already exists: {}",
            path.display()
        );
        let temporary = path.with_extension("partial");
        reject_links(&temporary)?;
        // This name is exclusively owned by the locked job and was never committed.
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)?;
        Ok(Self {
            writer: BufWriter::with_capacity(
                IO_BUFFER,
                HashWriter {
                    file,
                    hash: Sha256::new(),
                    bytes: 0,
                },
            ),
            root: root.to_path_buf(),
            relative: relative.into(),
            temporary,
            sh,
            count: 0,
            bounds: Bounds::empty(),
        })
    }
    pub fn push(&mut self, record: &Record) -> Result<()> {
        crate::faults::io_failure("spool-disk-full")?;
        let mut bytes = [0; 66];
        record.encode(self.sh, &mut bytes);
        self.writer.write_all(&bytes[..Record::size(self.sh)])?;
        self.count += 1;
        self.bounds.add(record.splat.center);
        Ok(())
    }
    pub fn finish(mut self) -> Result<Artifact> {
        self.writer.flush()?;
        let writer = self.writer.into_inner().map_err(|e| e.into_error())?;
        writer.file.sync_all()?;
        drop(writer.file);
        let artifact = Artifact {
            path: self.relative,
            bytes: writer.bytes,
            sha256: format!("{:x}", writer.hash.finalize()),
            count: self.count,
            bounds: self.bounds,
        };
        let destination = owned(&self.root, &artifact.path)?;
        ensure!(
            !destination.exists(),
            "checkpoint destination appeared during write"
        );
        commit_new(&self.temporary, &destination)?;
        crate::faults::checkpoint("record-commit");
        Ok(artifact)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct CountingWriter {
        bytes: Vec<u8>,
        writes: usize,
    }
    impl Write for CountingWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.writes += 1;
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn checkpoint_json_is_byte_identical_without_fragment_writes() -> Result<()> {
        let chunks: Vec<_> = (0..20_000_u64)
            .map(|i| serde_json::json!({"offset": i * 2_000_000, "bytes": 2_000_000, "sha256": "a".repeat(64)}))
            .collect();
        let value = serde_json::json!({"complete": false, "chunks": chunks});
        let mut expected = serde_json::to_vec_pretty(&value)?;
        expected.push(b'\n');
        let mut output = CountingWriter::default();
        write_buffered_json(&mut output, &value)?;
        assert_eq!(output.bytes, expected);
        // A multi-megabyte realistic chunk table must use bulk writes, not one
        // syscall for each tiny JSON fragment. Leave room for buffer changes.
        assert!(output.writes < 100, "{} fragmented writes", output.writes);
        Ok(())
    }

    #[test]
    fn checkpoint_buffer_flush_failure_is_reported() {
        struct FullDisk;
        impl Write for FullDisk {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "storage full",
                ))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let error =
            write_buffered_json(&mut FullDisk, &serde_json::json!({"count": 1})).unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::Other
        );
    }

    #[cfg(windows)]
    #[test]
    fn atomic_replace_retries_transient_windows_sharing_conflict() -> Result<()> {
        use std::os::windows::fs::OpenOptionsExt;
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "spark-ooc-replace-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir)?;
        let target = dir.join("manifest.json");
        let temp = dir.join("manifest.json.new");
        fs::write(&target, b"old")?;
        fs::write(&temp, b"new")?;
        // Hold target open without FILE_SHARE_DELETE, then release after 250 ms.
        let held = OpenOptions::new().read(true).share_mode(1).open(&target)?;
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(250));
            drop(held);
        });
        atomic_replace(&temp, &target)?;
        releaser.join().unwrap();
        assert_eq!(fs::read(&target)?, b"new");
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }
}
