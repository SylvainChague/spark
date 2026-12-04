use crate::{
    rad_stream::{CHUNK_SIZE, MAX_NODES},
    records::{array_from_records, Record, RecordReader, NO_SOURCE},
    storage::{owned, Artifact},
    subtree::BucketLayout,
};
use anyhow::{ensure, Context, Result};
use spark_lib::{
    bhatt_lod_checked::compute_lod_tree_checked,
    chunk_tree_checked::compute_chunk_tree_checked,
    decoder::SplatGetter,
    gsplat::GsplatArray,
    rad_profile::{GsplatProfileAccumulator, ResolvedRadProfile},
};
use std::path::Path;

pub const TOP_PORTAL_TARGET: usize = 1_500_000;
pub const MAX_PORTALS_PER_BUCKET: usize = 4_096;
pub const MAX_TOTAL_PORTALS: usize = 2_000_000;

struct Block {
    base: u64,
    count: u64,
    source: Source,
}
enum Source {
    Top,
    Bucket(usize),
}

/// Global top-tree build produced from all buckets' coarse portals before
/// per-bucket phase-aligned `chunk_tree` layout.
pub struct TopPlan {
    portals: Vec<Record>,
    portal_owners: Vec<(usize, usize)>,
    top_nodes: GsplatArray,
    top_leaf_inputs: Vec<usize>,
    top_order: Vec<usize>,
    top_child_ranges: Vec<(u16, u32)>,
    pub body_bases: Vec<u64>,
    pub count: u64,
    sh: usize,
}

impl TopPlan {
    /// Reads only `0..portal_count` from each bucket's artifact, builds the
    /// global cross-bucket Bhatt top tree + `chunk_tree_checked(phase=0)`, and
    /// computes exact `body_bases` (`phase = body_bases[b] % 65536`) for every bucket.
    pub fn build(root: &Path, sources: &[(&Artifact, u64, u64)], sh: usize) -> Result<Self> {
        ensure!(
            !sources.is_empty() && sources.len() <= 100_000,
            "top hierarchy exceeds bounded bucket capacity (100,000)"
        );
        let total_portals: u64 = sources
            .iter()
            .try_fold(0_u64, |acc, &(_, p, _)| acc.checked_add(p))
            .context("portal count overflow")?;
        ensure!(
            total_portals > 0 && total_portals <= MAX_TOTAL_PORTALS as u64,
            "global top tree portal count {} exceeds bounded limit ({})",
            total_portals,
            MAX_TOTAL_PORTALS
        );
        let total_portals = total_portals as usize;
        let mut portals = Vec::with_capacity(total_portals);
        let mut portal_owners = Vec::with_capacity(total_portals);
        for (bucket_idx, &(artifact, portal_count, body_count)) in sources.iter().enumerate() {
            ensure!(
                portal_count > 0 && portal_count + body_count == artifact.count,
                "inconsistent bucket portal/body counts"
            );
            let mut reader =
                RecordReader::open(&owned(root, &artifact.path)?, sh, 0, portal_count)?;
            for local_idx in 0..portal_count as usize {
                let record = reader.next()?.context("truncated bucket portals")?;
                record.validate(sh)?;
                portals.push(record);
                portal_owners.push((bucket_idx, local_idx));
            }
        }

        let mut top_nodes = array_from_records(&portals, sh, false);
        let report = compute_lod_tree_checked(&mut top_nodes, 1.75, true, |_| {})?;
        let top_layout = compute_chunk_tree_checked(&top_nodes, &report.root_indices, true, 0)?;

        let top_count = top_layout.order.len() as u64;
        let mut body_bases = Vec::with_capacity(sources.len());
        let mut count = top_count;
        for &(_, _, body_count) in sources {
            body_bases.push(count);
            count = count
                .checked_add(body_count)
                .context("node count overflow")?;
        }
        ensure!(
            count <= MAX_NODES,
            "{} final nodes exceed Unity's 2,147,483,647 limit",
            count
        );
        ensure!(
            count
                == top_count
                    + sources
                        .iter()
                        .map(|&(_, _, body_count)| body_count)
                        .sum::<u64>(),
            "assembly mapping is not a bijection"
        );

        Ok(Self {
            portals,
            portal_owners,
            top_nodes,
            top_leaf_inputs: report.leaf_input_indices,
            top_order: top_layout.order,
            top_child_ranges: top_layout.child_ranges,
            body_bases,
            count,
            sh,
        })
    }
}

pub struct Assembly {
    top: Vec<Record>,
    blocks: Vec<Block>,
    pub count: u64,
    sh: usize,
}

impl Assembly {
    /// Finalizes global node addresses by patching top-tree portal leaves with
    /// each bucket's phase-aligned body `local_child_start + body_bases[b]`.
    pub fn finalize(plan: TopPlan, root: &Path, layouts: &[BucketLayout]) -> Result<Self> {
        ensure!(
            layouts.len() == plan.body_bases.len(),
            "layout count differs from bucket plan"
        );
        let mut updated_portals: Vec<Vec<(u16, u32)>> = Vec::with_capacity(layouts.len());
        for (b, layout) in layouts.iter().enumerate() {
            let expected_phase = if layout.body_count == 0 {
                0
            } else {
                (plan.body_bases[b] % CHUNK_SIZE) as usize
            };
            ensure!(
                layout.phase == expected_phase,
                "bucket {} phase mismatch: expected {}, got {}",
                layout.bucket,
                expected_phase,
                layout.phase
            );
            let mut reader = RecordReader::open(
                &owned(root, &layout.artifact.path)?,
                plan.sh,
                0,
                layout.portal_count,
            )?;
            let mut ranges = Vec::with_capacity(layout.portal_count as usize);
            for _ in 0..layout.portal_count {
                let record = reader.next()?.context("truncated layout portals")?;
                ranges.push((record.child_count, record.child_start));
            }
            updated_portals.push(ranges);
        }

        let mut top = Vec::with_capacity(plan.top_order.len());
        for (new_pos, &old) in plan.top_order.iter().enumerate() {
            let portal_global = plan.top_leaf_inputs[old];
            let record = if portal_global == usize::MAX {
                let mut record = Record::from_array(&plan.top_nodes, old, NO_SOURCE)?;
                let (cc, cs) = plan.top_child_ranges[old];
                ensure!(
                    cc > 0 && cs as usize > new_pos && cs as usize + cc as usize <= plan.top_order.len(),
                    "invalid top interior child range"
                );
                record.child_count = cc;
                record.child_start = cs;
                record
            } else {
                let (bucket_idx, local_idx) = plan.portal_owners[portal_global];
                let mut record = plan.portals[portal_global].clone();
                let (cc, local_cs) = updated_portals[bucket_idx][local_idx];
                ensure!(
                    cc == record.child_count,
                    "portal child count mismatch after phase layout"
                );
                if cc > 0 {
                    ensure!(
                        local_cs as u64 + cc as u64 <= layouts[bucket_idx].body_count,
                        "portal child range exceeds bucket body"
                    );
                    record.child_start =
                        u32::try_from(plan.body_bases[bucket_idx] + local_cs as u64)?;
                } else {
                    record.child_start = 0;
                }
                record
            };
            top.push(record);
        }

        let mut blocks = Vec::with_capacity(layouts.len() + 1);
        blocks.push(Block {
            base: 0,
            count: top.len() as u64,
            source: Source::Top,
        });
        for (b, layout) in layouts.iter().enumerate() {
            if layout.body_count > 0 {
                blocks.push(Block {
                    base: plan.body_bases[b],
                    count: layout.body_count,
                    source: Source::Bucket(b),
                });
            }
        }

        Ok(Self {
            top,
            blocks,
            count: plan.count,
            sh: plan.sh,
        })
    }

    /// Streams the global top tree followed by one sequential pass per bucket
    /// body. At most one file and one chunk are resident; skipping completed
    /// chunks jumps directly to the resuming block offset.
    pub fn visit(
        &self,
        root: &Path,
        layouts: &[BucketLayout],
        start: u64,
        mut batch: impl FnMut(u64, Vec<Record>) -> Result<()>,
    ) -> Result<()> {
        ensure!(
            start <= self.count && start % CHUNK_SIZE == 0,
            "invalid stream resume boundary"
        );
        let mut records = Vec::with_capacity(CHUNK_SIZE as usize);
        let mut base = start;
        for block in &self.blocks {
            if block.base + block.count <= start {
                continue;
            }
            let skip = start.saturating_sub(block.base);
            let mut reader = match block.source {
                Source::Top => None,
                Source::Bucket(b) => Some(RecordReader::open(
                    &owned(root, &layouts[b].artifact.path)?,
                    self.sh,
                    layouts[b].portal_count + skip,
                    block.count - skip,
                )?),
            };
            for index in skip..block.count {
                let mut record = match block.source {
                    Source::Top => self.top[index as usize].clone(),
                    Source::Bucket(_) => {
                        let mut record = reader.as_mut().unwrap().next()?.context("short layout")?;
                        if record.child_count > 0 {
                            ensure!(
                                record.child_start as u64 > index
                                    && record.child_start as u64 + record.child_count as u64
                                        <= block.count,
                                "child range outside bucket body"
                            );
                            record.child_start =
                                u32::try_from(block.base + record.child_start as u64)?;
                        }
                        record
                    }
                };
                if record.child_count > 0 {
                    ensure!(
                        record.child_start as u64 > block.base + index
                            && record.child_start as u64 + record.child_count as u64 <= self.count,
                        "invalid global child range"
                    );
                }
                record.compact_opacity();
                records.push(record);
                if records.len() == CHUNK_SIZE as usize {
                    batch(
                        base,
                        std::mem::replace(&mut records, Vec::with_capacity(CHUNK_SIZE as usize)),
                    )?;
                    base += CHUNK_SIZE;
                }
            }
        }
        if !records.is_empty() {
            batch(base, records)?;
        }
        Ok(())
    }

    pub fn profile(&self, root: &Path, layouts: &[BucketLayout]) -> Result<ResolvedRadProfile> {
        let mut profile = GsplatProfileAccumulator::new(self.sh)?;
        self.visit(root, layouts, 0, |_, records| {
            profile.add(&array_from_records(&records, self.sh, false))
        })?;
        profile.finish()
    }
}

/// Compact child ranges avoid expanding up to 65,535 child IDs per node merely
/// to encode a bounded chunk. Property conversion still uses Spark's getter.
pub struct ChunkGetter {
    nodes: GsplatArray,
    records: Vec<Record>,
}
impl ChunkGetter {
    pub fn new(records: Vec<Record>, sh: usize) -> Self {
        Self {
            nodes: array_from_records(&records, sh, false),
            records,
        }
    }
}
impl SplatGetter for ChunkGetter {
    fn num_splats(&self) -> usize {
        self.records.len()
    }
    fn max_sh_degree(&self) -> usize {
        self.nodes.max_sh_degree
    }
    fn has_lod_tree(&self) -> bool {
        true
    }
    fn get_center(&mut self, b: usize, n: usize, out: &mut [f32]) {
        self.nodes.get_center(b, n, out);
    }
    fn get_opacity(&mut self, b: usize, n: usize, out: &mut [f32]) {
        self.nodes.get_opacity(b, n, out);
    }
    fn get_rgb(&mut self, b: usize, n: usize, out: &mut [f32]) {
        self.nodes.get_rgb(b, n, out);
    }
    fn get_scale(&mut self, b: usize, n: usize, out: &mut [f32]) {
        self.nodes.get_scale(b, n, out);
    }
    fn get_quat(&mut self, b: usize, n: usize, out: &mut [f32]) {
        self.nodes.get_quat(b, n, out);
    }
    fn get_sh1(&mut self, b: usize, n: usize, out: &mut [f32]) {
        SplatGetter::get_sh1(&mut self.nodes, b, n, out);
    }
    fn get_child_count(&mut self, b: usize, n: usize, out: &mut [u16]) {
        for (value, record) in out.iter_mut().zip(&self.records[b..b + n]) {
            *value = record.child_count;
        }
    }
    fn get_child_start(&mut self, b: usize, n: usize, out: &mut [usize]) {
        for (value, record) in out.iter_mut().zip(&self.records[b..b + n]) {
            *value = record.child_start as usize;
        }
    }
}
