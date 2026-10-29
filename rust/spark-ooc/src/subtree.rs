use crate::{
    partition::{Bucket, BucketReader},
    records::{Record, NO_SOURCE},
    storage::{require_space, Artifact, RecordWriter},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use spark_lib::{
    bhatt_lod_checked::compute_lod_tree_checked, gsplat::GsplatArray, tsplat::TsplatArray,
};
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Level {
    pub first: u64,
    pub count: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Subtree {
    pub bucket: u64,
    pub input_sha256: String,
    pub artifact: Artifact,
    pub levels: Vec<Level>,
    pub root: Vec<u8>,
}

/// Validate connectivity and exact input-leaf coverage, and return breadth-first
/// order. Only bucket-sized arrays are allocated here, in the guarded worker.
pub fn breadth_first(
    nodes: &GsplatArray,
    leaves: &[usize],
    input_count: usize,
) -> Result<(Vec<usize>, Vec<Level>)> {
    ensure!(
        !nodes.splats.is_empty() && leaves.len() == nodes.len(),
        "invalid subtree dimensions"
    );
    let mut seen = vec![false; nodes.len()];
    let mut inputs = vec![false; input_count];
    let mut order = vec![0];
    let mut levels = Vec::new();
    seen[0] = true;
    let mut first = 0;
    while first < order.len() {
        let end = order.len();
        levels.push(Level {
            first: first as u64,
            count: (end - first) as u64,
        });
        for i in first..end {
            let index = order[i];
            let children = nodes.get_children(index);
            if children.is_empty() {
                let source = leaves[index];
                ensure!(
                    source < input_count && !inputs[source],
                    "missing or duplicate retained leaf"
                );
                inputs[source] = true;
            } else {
                ensure!(
                    leaves[index] == usize::MAX && children.len() <= u16::MAX as usize,
                    "invalid interior node"
                );
                for child in children {
                    ensure!(
                        child < nodes.len() && !seen[child],
                        "cycle, duplicate parent, or invalid child"
                    );
                    seen[child] = true;
                    order.push(child);
                }
            }
        }
        first = end;
    }
    ensure!(
        order.len() == nodes.len() && inputs.iter().all(|v| *v),
        "incomplete hierarchy coverage"
    );
    Ok((order, levels))
}

pub fn build(root: &Path, bucket: &Bucket, sh: usize) -> Result<Subtree> {
    require_space(
        root,
        bucket
            .count
            .checked_mul(2 * Record::size(sh) as u64)
            .context("subtree size overflow")?,
    )?;
    let mut nodes = GsplatArray::new_capacity(usize::try_from(bucket.count)?, sh);
    let mut ids = Vec::with_capacity(nodes.splats.capacity());
    let mut reader = BucketReader::new(root, bucket, sh)?;
    let mut hash = Sha256::new();
    while let Some(record) = reader.next()? {
        record.validate(sh)?;
        ensure!(
            record.child_count == 0
                && record.source != NO_SOURCE
                && ids.last().is_none_or(|&id| id < record.source),
            "invalid bucket source ordering"
        );
        let mut bytes = [0; 66];
        record.encode(sh, &mut bytes);
        hash.update(&bytes[..Record::size(sh)]);
        ids.push(record.source);
        nodes.push_splat(record.splat, (sh == 1).then_some(record.sh1), None, None);
    }
    ensure!(
        ids.len() as u64 == bucket.count && format!("{:x}", hash.finalize()) == bucket.sha256,
        "bucket checksum mismatch"
    );
    let report = compute_lod_tree_checked(&mut nodes, 1.75, true, |_| {})?;
    let (order, levels) = breadth_first(&nodes, &report.leaf_input_indices, ids.len())?;
    let mut remap = vec![0; nodes.len()];
    for (new, &old) in order.iter().enumerate() {
        remap[old] = new;
    }
    let mut writer = RecordWriter::create(
        root,
        &format!("subtrees/bucket-{:08}.records", bucket.id),
        sh,
    )?;
    let mut root_bytes = Vec::new();
    for &old in &order {
        let input = report.leaf_input_indices[old];
        let source = if input == usize::MAX {
            NO_SOURCE
        } else {
            ids[input]
        };
        let mut record = Record::from_array(&nodes, old, source)?;
        let children = nodes.get_children(old);
        record.child_start = if children.is_empty() {
            0
        } else {
            u32::try_from(remap[children[0]])?
        };
        for (i, &child) in children.iter().enumerate() {
            ensure!(
                remap[child] == record.child_start as usize + i,
                "non-contiguous BFS children"
            );
        }
        if root_bytes.is_empty() {
            let mut bytes = [0; 66];
            record.encode(sh, &mut bytes);
            root_bytes = bytes[..Record::size(sh)].to_vec();
        }
        writer.push(&record)?;
    }
    Ok(Subtree {
        bucket: bucket.id,
        input_sha256: bucket.sha256.clone(),
        artifact: writer.finish()?,
        levels,
        root: root_bytes,
    })
}
