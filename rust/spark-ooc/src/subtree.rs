use crate::{
    partition::{Bucket, BucketReader},
    rad_stream::CHUNK_SIZE,
    records::{Record, RecordReader, NO_SOURCE},
    storage::{owned, require_space, Artifact, RecordWriter},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use spark_lib::{
    bhatt_lod_checked::compute_lod_tree_checked_max_roots,
    chunk_tree_checked::compute_chunk_tree_checked,
    gsplat::GsplatArray,
    tsplat::TsplatArray,
};
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Subtree {
    pub bucket: u64,
    pub input_sha256: String,
    pub artifact: Artifact,
    pub portal_count: u64,
    pub body_count: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BucketLayout {
    pub bucket: u64,
    pub source_sha256: String,
    pub phase: usize,
    pub artifact: Artifact,
    pub portal_count: u64,
    pub body_count: u64,
}

/// Validates that the pruned Bhatt forest covers every retained input leaf
/// exactly once with no cycles, duplicate parents, or orphaned nodes.
pub fn verify_forest(
    nodes: &GsplatArray,
    leaves: &[usize],
    roots: &[usize],
    input_count: usize,
) -> Result<()> {
    ensure!(
        !nodes.splats.is_empty() && leaves.len() == nodes.len() && !roots.is_empty(),
        "invalid subtree dimensions"
    );
    let mut seen = vec![false; nodes.len()];
    let mut inputs = vec![false; input_count];
    let mut stack = Vec::with_capacity(roots.len());
    for &root in roots {
        ensure!(root < nodes.len() && !seen[root], "invalid or duplicate forest root");
        seen[root] = true;
        stack.push(root);
    }
    let mut visited = 0_usize;
    while let Some(index) = stack.pop() {
        visited += 1;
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
                stack.push(child);
            }
        }
    }
    ensure!(
        visited == nodes.len() && inputs.iter().all(|v| *v),
        "incomplete hierarchy coverage"
    );
    Ok(())
}

/// Stage 1 worker: builds a stop-early Bhatt forest (`<= max_roots` portals)
/// and writes `[portals (0..portal_count), phase-0 chunk_tree body]` to
/// `subtrees/bucket-{id}.records`.
pub fn build(root: &Path, bucket: &Bucket, sh: usize, max_roots: usize) -> Result<Subtree> {
    ensure!(max_roots > 0, "max_roots must be nonzero");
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
    let report = compute_lod_tree_checked_max_roots(&mut nodes, 1.75, max_roots, true, |_| {})?;
    verify_forest(&nodes, &report.leaf_input_indices, &report.root_indices, ids.len())?;
    let layout = compute_chunk_tree_checked(&nodes, &report.root_indices, false, 0)?;

    let portal_count = report.root_indices.len();
    let body_count = layout.order.len();
    ensure!(
        portal_count + body_count == nodes.len(),
        "portal + body count mismatch"
    );

    let mut writer = RecordWriter::create(
        root,
        &format!("subtrees/bucket-{:08}.records", bucket.id),
        sh,
    )?;
    for &old in &report.root_indices {
        let input = report.leaf_input_indices[old];
        let source = if input == usize::MAX {
            NO_SOURCE
        } else {
            ids[input]
        };
        let mut record = Record::from_array(&nodes, old, source)?;
        let (cc, cs) = layout.child_ranges[old];
        record.child_count = cc;
        record.child_start = cs;
        writer.push(&record)?;
    }
    for &old in &layout.order {
        let input = report.leaf_input_indices[old];
        let source = if input == usize::MAX {
            NO_SOURCE
        } else {
            ids[input]
        };
        let mut record = Record::from_array(&nodes, old, source)?;
        let (cc, cs) = layout.child_ranges[old];
        record.child_count = cc;
        record.child_start = cs;
        writer.push(&record)?;
    }

    Ok(Subtree {
        bucket: bucket.id,
        input_sha256: bucket.sha256.clone(),
        artifact: writer.finish()?,
        portal_count: portal_count as u64,
        body_count: body_count as u64,
    })
}

/// Stage 3 worker: re-runs `chunk_tree_checked` on a bucket's body using its
/// exact global RAD chunk phase (`global_base % 65536`) so every 64K spatial
/// octant aligns to actual RAD page boundaries.
pub fn layout_phase(
    root: &Path,
    subtree: &Subtree,
    sh: usize,
    phase: usize,
) -> Result<BucketLayout> {
    let phase = phase % (CHUNK_SIZE as usize);
    let portal_count = usize::try_from(subtree.portal_count)?;
    let body_count = usize::try_from(subtree.body_count)?;
    let total = portal_count
        .checked_add(body_count)
        .context("subtree node count overflow")?;
    ensure!(
        total as u64 == subtree.artifact.count && portal_count > 0 && body_count > 0 && phase != 0,
        "invalid phase-layout request"
    );
    require_space(root, subtree.artifact.bytes)?;

    let source_path = owned(root, &subtree.artifact.path)?;
    let mut reader = RecordReader::open(&source_path, sh, 0, subtree.artifact.count)?;
    let mut nodes = GsplatArray::new_capacity(total, sh);
    let mut sources = Vec::with_capacity(total);
    let mut raw_children = Vec::with_capacity(total);
    let mut hash = Sha256::new();
    while let Some(record) = reader.next()? {
        record.validate(sh)?;
        let mut bytes = [0; 66];
        record.encode(sh, &mut bytes);
        hash.update(&bytes[..Record::size(sh)]);
        sources.push(record.source);
        raw_children.push((record.child_count, record.child_start));
        nodes.push_splat(record.splat, (sh == 1).then_some(record.sh1), None, None);
    }
    ensure!(
        nodes.len() == total && format!("{:x}", hash.finalize()) == subtree.artifact.sha256,
        "subtree checksum mismatch during phase layout"
    );
    nodes.prepare_children();
    for (i, &(cc, cs)) in raw_children.iter().enumerate() {
        if cc > 0 {
            let start = portal_count
                .checked_add(cs as usize)
                .context("local child overflow")?;
            let end = start
                .checked_add(cc as usize)
                .context("local child end overflow")?;
            ensure!(
                end <= total && (i < portal_count || start > i),
                "invalid subtree child range during phase layout"
            );
            nodes.children[i] = (start..end).collect();
        }
    }

    let roots: Vec<usize> = (0..portal_count).collect();
    let layout = compute_chunk_tree_checked(&nodes, &roots, false, phase)?;
    ensure!(
        layout.order.len() == body_count,
        "phase layout body count mismatch"
    );

    let mut writer = RecordWriter::create(
        root,
        &format!("layouts/bucket-{:08}.records", subtree.bucket),
        sh,
    )?;
    for i in 0..portal_count {
        let mut record = Record::from_array(&nodes, i, sources[i])?;
        let (cc, cs) = layout.child_ranges[i];
        ensure!(cc == raw_children[i].0, "portal child count changed");
        record.child_count = cc;
        record.child_start = cs;
        writer.push(&record)?;
    }
    for &old in &layout.order {
        let mut record = Record::from_array(&nodes, old, sources[old])?;
        let (cc, cs) = layout.child_ranges[old];
        record.child_count = cc;
        record.child_start = cs;
        writer.push(&record)?;
    }

    Ok(BucketLayout {
        bucket: subtree.bucket,
        source_sha256: subtree.artifact.sha256.clone(),
        phase,
        artifact: writer.finish()?,
        portal_count: subtree.portal_count,
        body_count: subtree.body_count,
    })
}
