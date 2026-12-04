use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use spark_lib::{decoder::SetSplatEncoding, rad::RAD_MAGIC, rad_profile::ResolvedRadProfile};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

pub const CHUNK_SIZE: u64 = 65536;
pub const MAX_NODES: u64 = i32::MAX as u64;
const MAX_METADATA: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChunkReceipt {
    pub offset: u64,
    pub bytes: u64,
    pub sha256: String,
}

/// A seekable embedded RAD writer. Compressed data is never retained globally.
pub struct RadStreamWriter {
    file: File,
    count: u64,
    profile: ResolvedRadProfile,
    comment: String,
    reserved: usize,
    chunks: Vec<ChunkReceipt>,
}

impl RadStreamWriter {
    fn reservation(count: u64, profile: &ResolvedRadProfile, comment: &str) -> Result<usize> {
        ensure!(
            count > 0 && count <= MAX_NODES,
            "RAD total node count exceeds Unity range"
        );
        let ranges: Vec<_> = (0..count.div_ceil(CHUNK_SIZE))
            .map(|_| json!({"offset": u64::MAX, "bytes": u64::MAX}))
            .collect();
        let bytes = serde_json::to_vec(&metadata(count, profile, comment, u64::MAX, ranges))?;
        let reserved = (bytes.len() + 7) & !7;
        ensure!(
            reserved <= MAX_METADATA,
            "RAD metadata exceeds Unity's 16 MiB limit"
        );
        Ok(reserved)
    }

    pub fn create(
        path: &Path,
        count: u64,
        profile: ResolvedRadProfile,
        comment: String,
    ) -> Result<Self> {
        let reserved = Self::reservation(count, &profile, &comment)?;
        let mut file = OpenOptions::new()
            .write(true)
            .read(true)
            .create_new(true)
            .open(path)?;
        file.write_all(&RAD_MAGIC.to_le_bytes())?;
        file.write_all(&(reserved as u32).to_le_bytes())?;
        file.write_all(&vec![b' '; reserved])?;
        file.sync_all()?;
        Ok(Self {
            file,
            count,
            profile,
            comment,
            reserved,
            chunks: Vec::new(),
        })
    }

    pub fn resume(
        path: &Path,
        count: u64,
        profile: ResolvedRadProfile,
        comment: String,
        chunks: Vec<ChunkReceipt>,
    ) -> Result<Self> {
        let reserved = Self::reservation(count, &profile, &comment)?;
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        let mut header = [0; 8];
        file.read_exact(&mut header)?;
        ensure!(
            u32::from_le_bytes(header[..4].try_into()?) == RAD_MAGIC
                && u32::from_le_bytes(header[4..].try_into()?) as usize == reserved,
            "partial RAD header differs from job"
        );
        ensure!(
            chunks.len() as u64 <= count.div_ceil(CHUNK_SIZE),
            "too many committed chunks"
        );
        let mut offset = 0;
        file.seek(SeekFrom::Start(8 + reserved as u64))?;
        let mut buffer = vec![0; 1024 * 1024];
        for chunk in &chunks {
            ensure!(
                chunk.offset == offset && chunk.bytes > 0 && chunk.bytes % 8 == 0,
                "invalid committed chunk range"
            );
            use sha2::{Digest, Sha256};
            let mut hash = Sha256::new();
            let mut remaining = chunk.bytes;
            while remaining > 0 {
                let n = remaining.min(buffer.len() as u64) as usize;
                file.read_exact(&mut buffer[..n])
                    .context("truncated committed RAD chunk")?;
                hash.update(&buffer[..n]);
                remaining -= n as u64;
            }
            ensure!(
                format!("{:x}", hash.finalize()) == chunk.sha256,
                "committed RAD chunk checksum mismatch"
            );
            offset = offset
                .checked_add(chunk.bytes)
                .context("chunk offset overflow")?;
        }
        let end = 8 + reserved as u64 + offset;
        file.set_len(end)?;
        file.seek(SeekFrom::Start(end))?;
        Ok(Self {
            file,
            count,
            profile,
            comment,
            reserved,
            chunks,
        })
    }

    pub fn append(&mut self, bytes: &[u8]) -> Result<ChunkReceipt> {
        ensure!(
            (self.chunks.len() as u64) < self.count.div_ceil(CHUNK_SIZE),
            "too many RAD chunks"
        );
        ensure!(
            !bytes.is_empty() && bytes.len() % 8 == 0,
            "unaligned RAD chunk"
        );
        use sha2::{Digest, Sha256};
        let offset = self.chunks.last().map_or(0, |v| v.offset + v.bytes);
        let chunk = ChunkReceipt {
            offset,
            bytes: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        };
        self.file.write_all(bytes)?;
        self.chunks.push(chunk.clone());
        Ok(chunk)
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        ensure!(
            self.chunks.len() as u64 == self.count.div_ceil(CHUNK_SIZE),
            "incomplete RAD output"
        );
        let bytes = self.chunks.last().map_or(0, |v| v.offset + v.bytes);
        let ranges = self
            .chunks
            .iter()
            .map(|v| json!({"offset": v.offset, "bytes": v.bytes}))
            .collect();
        let mut header = serde_json::to_vec(&metadata(
            self.count,
            &self.profile,
            &self.comment,
            bytes,
            ranges,
        ))?;
        ensure!(
            header.len() <= self.reserved,
            "RAD metadata reservation exhausted"
        );
        header.resize(self.reserved, b' ');
        self.file.seek(SeekFrom::Start(8))?;
        self.file.write_all(&header)?;
        self.file.sync_all()?;
        Ok(())
    }
}

fn metadata(
    count: u64,
    profile: &ResolvedRadProfile,
    comment: &str,
    bytes: u64,
    chunks: Vec<Value>,
) -> Value {
    let mut value = json!({"version": 1, "type": "gsplat", "count": count,
        "maxSh": profile.max_sh(), "lodTree": true, "chunkSize": CHUNK_SIZE,
        "allChunkBytes": bytes, "chunks": chunks, "comment": comment});
    if let Some(encoding) = profile.encoding() {
        let mut encoding = encoding.clone();
        encoding.lod_opacity = true;
        value["splatEncoding"] = serde_json::to_value(SetSplatEncoding::from(encoding)).unwrap();
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use glam::{Quat, Vec3A};
    use spark_lib::{
        decoder::ChunkReceiver,
        gsplat::{Gsplat, GsplatArray},
        rad::{RadChunkBuffers, RadDecoder},
        rad_profile::GsplatProfileAccumulator,
        tsplat::TsplatArray,
    };
    use std::sync::atomic::{AtomicU64, Ordering};

    fn path() -> std::path::PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "spark-ooc-writer-{}-{}.rad",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }
    fn nodes() -> GsplatArray {
        let mut a = GsplatArray::new_capacity(1, 0);
        a.push_splat(
            Gsplat::new(Vec3A::ZERO, 0.5, Vec3A::ONE, Vec3A::ONE, Quat::IDENTITY),
            None,
            None,
            None,
        );
        a.prepare_children();
        a
    }
    #[test]
    fn resume_checks_committed_data_and_discards_uncommitted_tail() -> Result<()> {
        let path = path();
        let mut stats = GsplatProfileAccumulator::new(0)?;
        stats.add(&nodes())?;
        let profile = stats.finish()?;
        let chunk =
            profile
                .encoder(nodes())
                .encode_chunk_at(0, 1, 0, &mut RadChunkBuffers::default())?;
        let mut writer = RadStreamWriter::create(&path, 1, profile.clone(), "test".into())?;
        let receipt = writer.append(&chunk)?;
        drop(writer);
        OpenOptions::new()
            .append(true)
            .open(&path)?
            .write_all(b"uncommitted data")?;
        RadStreamWriter::resume(
            &path,
            1,
            profile.clone(),
            "test".into(),
            vec![receipt.clone()],
        )?
        .finish()?;
        let bytes = std::fs::read(&path)?;
        let mut decoder = RadDecoder::new(GsplatArray::new());
        decoder.push(&bytes)?;
        decoder.finish()?;
        assert_eq!(decoder.into_splats().len(), 1);
        let mut corrupt = OpenOptions::new().write(true).open(&path)?;
        corrupt.seek(SeekFrom::End(-8))?;
        corrupt.write_all(&[0xff; 8])?;
        drop(corrupt);
        assert!(RadStreamWriter::resume(&path, 1, profile, "test".into(), vec![receipt]).is_err());
        std::fs::remove_file(&path)?;
        Ok(())
    }
    #[test]
    fn rejects_overwrite_empty_and_integer_overflow() -> Result<()> {
        let mut stats = GsplatProfileAccumulator::new(0)?;
        stats.add(&nodes())?;
        let profile = stats.finish()?;
        let path = path();
        assert!(RadStreamWriter::create(&path, 0, profile.clone(), String::new()).is_err());
        assert!(
            RadStreamWriter::create(&path, MAX_NODES + 1, profile.clone(), String::new()).is_err()
        );
        drop(RadStreamWriter::create(
            &path,
            1,
            profile.clone(),
            String::new(),
        )?);
        assert!(RadStreamWriter::create(&path, 1, profile, String::new()).is_err());
        std::fs::remove_file(path)?;
        Ok(())
    }
}
