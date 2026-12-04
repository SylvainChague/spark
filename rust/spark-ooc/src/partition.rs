use crate::{
    records::{Bounds, Record},
    storage::{self, Artifact},
};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    path::Path,
};

const CELLS: usize = 1 << 24;
const SCATTER_BATCH: usize = 65536;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Span {
    pub first: u64,
    pub count: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Bucket {
    pub id: u64,
    pub path: String,
    pub spans: Vec<Span>,
    pub count: u64,
    pub sha256: String,
    pub bounds: Bounds,
}

impl Bucket {
    pub fn from_artifact(id: u64, artifact: &Artifact) -> Self {
        Self {
            id,
            path: artifact.path.clone(),
            spans: vec![Span {
                first: 0,
                count: artifact.count,
            }],
            count: artifact.count,
            sha256: artifact.sha256.clone(),
            bounds: artifact.bounds.clone(),
        }
    }
}

pub struct BucketReader {
    file: BufReader<File>,
    spans: Vec<Span>,
    span: usize,
    left: u64,
    sh: usize,
    total: u64,
}
impl BucketReader {
    pub fn new(root: &Path, bucket: &Bucket, sh: usize) -> Result<Self> {
        let file = File::open(storage::owned(root, &bucket.path)?)?;
        let length = file.metadata()?.len();
        let size = Record::size(sh) as u64;
        ensure!(
            bucket
                .spans
                .iter()
                .try_fold(0_u64, |sum, span| sum.checked_add(span.count))
                == Some(bucket.count),
            "bucket span count mismatch"
        );
        let mut end = 0;
        for span in &bucket.spans {
            ensure!(
                span.count > 0 && span.first >= end,
                "overlapping or empty input spans"
            );
            end = span
                .first
                .checked_add(span.count)
                .ok_or_else(|| anyhow::anyhow!("span overflow"))?;
            ensure!(
                end.checked_mul(size).is_some_and(|v| v <= length),
                "truncated bucket input"
            );
        }
        Ok(Self {
            file: BufReader::with_capacity(64 * 1024, file),
            spans: bucket.spans.clone(),
            span: 0,
            left: 0,
            sh,
            total: 0,
        })
    }
    pub fn next(&mut self) -> Result<Option<Record>> {
        if self.left == 0 {
            if self.span == self.spans.len() {
                return Ok(None);
            }
            let next = &self.spans[self.span];
            self.file
                .seek(SeekFrom::Start(next.first * Record::size(self.sh) as u64))?;
            self.left = next.count;
            self.span += 1;
        }
        let mut bytes = [0; 66];
        let size = Record::size(self.sh);
        self.file.read_exact(&mut bytes[..size])?;
        self.left -= 1;
        self.total += 1;
        Ok(Some(Record::decode(self.sh, &bytes[..size])?))
    }
}

fn spread(mut x: u32) -> u32 {
    x = (x | x << 8) & 0x0000f00f;
    x = (x | x << 4) & 0x000c30c3;
    (x | x << 2) & 0x00249249
}
fn cell(record: &Record, bounds: &Bounds) -> usize {
    let mut q = [0_u32; 3];
    for (axis, v) in q.iter_mut().enumerate() {
        let extent = bounds.max[axis] as f64 - bounds.min[axis] as f64;
        *v = if extent > 0.0 {
            (((record.splat.center[axis] as f64 - bounds.min[axis] as f64) / extent * 256.0) as u32)
                .min(255)
        } else {
            0
        };
    }
    (spread(q[0]) | spread(q[1]) << 1 | spread(q[2]) << 2) as usize
}

/// Splits into adjacent Morton-cell groups. A single overfull cell is left for
/// the next spatial refinement; coincident positions split by stable record ID.
pub fn split(
    root: &Path,
    source: &Bucket,
    sh: usize,
    target: u64,
    next_id: &mut u64,
) -> Result<(Artifact, Vec<Bucket>)> {
    ensure!(
        target > 0 && source.count > target,
        "invalid partition request"
    );
    storage::require_space(root, source.count * Record::size(sh) as u64)?;
    let coincident = source.bounds.min == source.bounds.max;
    let mut histogram = if coincident {
        Vec::new()
    } else {
        vec![0_u64; CELLS]
    };
    if !coincident {
        let mut reader = BucketReader::new(root, source, sh)?;
        while let Some(record) = reader.next()? {
            histogram[cell(&record, &source.bounds)] += 1;
        }
    }
    let mut cell_bucket = if coincident {
        Vec::new()
    } else {
        vec![0_u32; CELLS]
    };
    let group_counts = if coincident {
        coincident_groups(source.count, target)?
    } else {
        let mut group = 0_u32;
        let mut count = 0;
        let mut groups = Vec::new();
        for (index, &n) in histogram.iter().enumerate() {
            if n == 0 {
                continue;
            }
            if count > 0 && count + n > target {
                groups.push(count);
                group += 1;
                count = 0;
            }
            cell_bucket[index] = group;
            count += n;
        }
        if count > 0 {
            groups.push(count);
        }
        groups
    };
    drop(histogram);
    let bucket_count = group_counts.len();
    ensure!(
        bucket_count > 0 && bucket_count <= 1_000_000,
        "partition metadata exceeds bounded coordinator capacity"
    );
    let relative = format!("partitions/part-{:08}.records", source.id);
    let destination = storage::owned(root, &relative)?;
    fs::create_dir_all(destination.parent().unwrap())?;
    ensure!(!destination.exists(), "partition checkpoint already exists");
    let temporary = destination.with_extension("partial");
    storage::reject_links(&temporary)?;
    let mut writer = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)?;
    let bytes = source
        .count
        .checked_mul(Record::size(sh) as u64)
        .ok_or_else(|| anyhow::anyhow!("partition size overflow"))?;
    writer.set_len(bytes)?;
    let mut group_starts = Vec::with_capacity(bucket_count);
    let mut first = 0_u64;
    for &count in &group_counts {
        group_starts.push(first);
        first += count;
    }
    ensure!(first == source.count, "partition histogram count mismatch");
    let first_id = *next_id;
    *next_id = next_id
        .checked_add(bucket_count as u64)
        .ok_or_else(|| anyhow::anyhow!("bucket ID overflow"))?;
    let mut buckets: Vec<_> = (0..bucket_count)
        .map(|i| Bucket {
            id: first_id + i as u64,
            path: relative.clone(),
            spans: vec![Span {
                first: group_starts[i],
                count: group_counts[i],
            }],
            count: 0,
            sha256: String::new(),
            bounds: Bounds::empty(),
        })
        .collect();
    let mut hashes: Vec<_> = (0..bucket_count).map(|_| Sha256::new()).collect();
    let mut reader = BucketReader::new(root, source, sh)?;
    let mut ordinal = 0_u64;
    // One shared serialization buffer and one destination handle. Histogram
    // prefix sums reserve a contiguous range for every bucket, so even randomly
    // ordered billion-record inputs cannot create per-batch span metadata.
    let mut output_buffer = Vec::with_capacity(SCATTER_BATCH * Record::size(sh));
    let mut records = Vec::with_capacity(SCATTER_BATCH);
    let mut keys = Vec::with_capacity(SCATTER_BATCH);
    let mut counts = vec![0_usize; bucket_count];
    let mut starts = Vec::with_capacity(bucket_count + 1);
    let mut cursor = vec![0_usize; bucket_count];
    let mut order = Vec::with_capacity(SCATTER_BATCH);
    loop {
        records.clear();
        keys.clear();
        counts.fill(0);
        while records.len() < SCATTER_BATCH {
            let Some(record) = reader.next()? else {
                break;
            };
            let key = if coincident {
                (ordinal / target) as usize
            } else {
                cell_bucket[cell(&record, &source.bounds)] as usize
            };
            ensure!(key < bucket_count, "invalid Morton group");
            counts[key] += 1;
            records.push(record);
            keys.push(key);
            ordinal += 1;
        }
        if records.is_empty() {
            break;
        }
        starts.clear();
        starts.push(0);
        for &count in &counts {
            starts.push(starts.last().unwrap() + count);
        }
        cursor.copy_from_slice(&starts[..bucket_count]);
        order.resize(records.len(), 0);
        for (i, &key) in keys.iter().enumerate() {
            order[cursor[key]] = i;
            cursor[key] += 1;
        }
        for key in 0..bucket_count {
            if counts[key] == 0 {
                continue;
            }
            let bucket = &mut buckets[key];
            let first = group_starts[key] + bucket.count;
            output_buffer.clear();
            for &index in &order[starts[key]..starts[key + 1]] {
                let record = &records[index];
                let mut bytes = [0; 66];
                record.encode(sh, &mut bytes);
                output_buffer.extend_from_slice(&bytes[..Record::size(sh)]);
                bucket.count += 1;
                bucket.bounds.add(record.splat.center);
            }
            ensure!(
                bucket.count <= group_counts[key],
                "partition scatter exceeds reserved range"
            );
            hashes[key].update(&output_buffer);
            writer.seek(SeekFrom::Start(first * Record::size(sh) as u64))?;
            writer.write_all(&output_buffer)?;
        }
    }
    ensure!(ordinal == source.count, "scatter lost records");
    ensure!(
        buckets
            .iter()
            .zip(&group_counts)
            .all(|(b, &count)| b.count == count),
        "incomplete partition range"
    );
    writer.sync_all()?;
    drop(writer);
    let sha256 = storage::sha256_file(&temporary)?;
    storage::commit_new(&temporary, &destination)?;
    let artifact = Artifact {
        path: relative,
        bytes,
        count: source.count,
        bounds: source.bounds.clone(),
        sha256,
    };
    for (bucket, hash) in buckets.iter_mut().zip(hashes) {
        bucket.sha256 = format!("{:x}", hash.finalize());
    }
    ensure!(buckets.iter().all(|v| v.count > 0), "empty Morton group");
    ensure!(
        buckets.len() > 1
            || buckets[0].bounds.min != source.bounds.min
            || buckets[0].bounds.max != source.bounds.max,
        "spatial subdivision made no progress"
    );
    Ok((artifact, buckets))
}

fn coincident_groups(count: u64, target: u64) -> Result<Vec<u64>> {
    ensure!(target > 0, "zero partition target");
    let groups = count.div_ceil(target);
    ensure!(
        groups <= 1_000_000,
        "partition metadata exceeds bounded coordinator capacity"
    );
    Ok((0..groups)
        .map(|i| (count - i * target).min(target))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn billion_coincident_records_have_bounded_partition_metadata() {
        assert!(coincident_groups(1_000_000_000, 1).is_err());
        assert_eq!(
            coincident_groups(1_000_000_000, 2_000_000).unwrap(),
            vec![2_000_000; 500]
        );
        assert_eq!(coincident_groups(10, 4).unwrap(), vec![4, 4, 2]);
    }
}
