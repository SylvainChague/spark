use crate::{
    rad_stream::{CHUNK_SIZE, MAX_NODES},
    records::{array_from_records, Record, RecordReader, NO_SOURCE},
    storage::owned,
    subtree::{breadth_first, Subtree},
};
use anyhow::{ensure, Context, Result};
use spark_lib::{
    bhatt_lod_checked::compute_lod_tree_checked,
    decoder::SplatGetter,
    gsplat::GsplatArray,
    rad_profile::{GsplatProfileAccumulator, ResolvedRadProfile},
    tsplat::TsplatArray,
};
use std::path::Path;

struct Block {
    base: u64,
    count: u64,
    source: Source,
}
enum Source {
    Top(usize),
    Bucket(usize, usize),
}
pub struct Assembly {
    top: Vec<Record>,
    blocks: Vec<Block>,
    subtree_bases: Vec<Vec<u64>>,
    pub count: u64,
    sh: usize,
}

impl Assembly {
    pub fn new(subtrees: &[Subtree], sh: usize) -> Result<Self> {
        ensure!(
            !subtrees.is_empty() && subtrees.len() <= 100_000,
            "top hierarchy exceeds bounded bucket capacity (100,000)"
        );
        let roots: Vec<_> = subtrees
            .iter()
            .map(|s| Record::decode(sh, &s.root))
            .collect::<Result<_>>()?;
        let mut top_nodes = array_from_records(&roots, sh, false);
        let report = compute_lod_tree_checked(&mut top_nodes, 1.75, true, |_| {})?;
        let (order, levels) = breadth_first(&top_nodes, &report.leaf_input_indices, roots.len())?;
        let mut top_remap = vec![0; order.len()];
        for (new, &old) in order.iter().enumerate() {
            top_remap[old] = new;
        }
        let mut root_depth = vec![0; roots.len()];
        let mut root_top = vec![0; roots.len()];
        for (depth, level) in levels.iter().enumerate() {
            for &old in &order[level.first as usize..(level.first + level.count) as usize] {
                let bucket = report.leaf_input_indices[old];
                if bucket != usize::MAX {
                    root_depth[bucket] = depth;
                    root_top[bucket] = top_remap[old];
                }
            }
        }
        let depth = subtrees
            .iter()
            .enumerate()
            .map(|(b, s)| root_depth[b] + s.levels.len())
            .max()
            .unwrap();
        let mut blocks = Vec::new();
        let mut count = 0_u64;
        let mut top_global = vec![0; order.len()];
        let mut subtree_bases: Vec<Vec<u64>> =
            subtrees.iter().map(|s| vec![0; s.levels.len()]).collect();
        // Each source level appears exactly once. Top nodes replace bucket roots.
        for depth in 0..depth {
            if let Some(level) = levels.get(depth) {
                blocks.push(Block {
                    base: count,
                    count: level.count,
                    source: Source::Top(level.first as usize),
                });
                for i in 0..level.count as usize {
                    top_global[level.first as usize + i] = count + i as u64;
                }
                count = count
                    .checked_add(level.count)
                    .context("node count overflow")?;
            }
            for (b, subtree) in subtrees.iter().enumerate() {
                if depth <= root_depth[b] {
                    continue;
                }
                let local = depth - root_depth[b];
                if let Some(level) = subtree.levels.get(local) {
                    subtree_bases[b][local] = count;
                    blocks.push(Block {
                        base: count,
                        count: level.count,
                        source: Source::Bucket(b, local),
                    });
                    count = count
                        .checked_add(level.count)
                        .context("node count overflow")?;
                }
            }
        }
        ensure!(
            count <= MAX_NODES,
            "{} final nodes exceed Unity's 2,147,483,647 limit",
            count
        );
        ensure!(
            count
                == order.len() as u64 + subtrees.iter().map(|s| s.artifact.count - 1).sum::<u64>(),
            "assembly mapping is not a bijection"
        );
        let mut top = Vec::with_capacity(order.len());
        for (new, &old) in order.iter().enumerate() {
            let bucket = report.leaf_input_indices[old];
            let record = if bucket == usize::MAX {
                let mut record = Record::from_array(&top_nodes, old, NO_SOURCE)?;
                let children = top_nodes.get_children(old);
                record.child_start = u32::try_from(top_global[top_remap[children[0]]])?;
                for (i, &child) in children.iter().enumerate() {
                    ensure!(
                        top_global[top_remap[child]] == record.child_start as u64 + i as u64,
                        "non-contiguous top children"
                    );
                }
                record
            } else {
                subtree_bases[bucket][0] = top_global[new];
                let mut record = roots[bucket].clone();
                if record.child_count > 0 {
                    record.child_start = u32::try_from(subtree_bases[bucket][1])?;
                }
                record
            };
            top.push(record);
        }
        Ok(Self {
            top,
            blocks,
            subtree_bases,
            count,
            sh,
        })
    }

    /// At most one file and one chunk are resident; skipping completed chunks
    /// uses block addresses rather than rescanning their records.
    pub fn visit(
        &self,
        root: &Path,
        subtrees: &[Subtree],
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
                Source::Top(_) => None,
                Source::Bucket(b, level) => Some(RecordReader::open(
                    &owned(root, &subtrees[b].artifact.path)?,
                    self.sh,
                    subtrees[b].levels[level].first + skip,
                    block.count - skip,
                )?),
            };
            for index in skip..block.count {
                let mut record = match block.source {
                    Source::Top(first) => self.top[first + index as usize].clone(),
                    Source::Bucket(b, level) => {
                        let mut record =
                            reader.as_mut().unwrap().next()?.context("short subtree")?;
                        if record.child_count > 0 {
                            let next = subtrees[b]
                                .levels
                                .get(level + 1)
                                .context("children after last level")?;
                            ensure!(
                                record.child_start as u64 >= next.first
                                    && record.child_start as u64 + record.child_count as u64
                                        <= next.first + next.count,
                                "child range outside next local level"
                            );
                            record.child_start = u32::try_from(
                                self.subtree_bases[b][level + 1] + record.child_start as u64
                                    - next.first,
                            )?;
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

    pub fn profile(&self, root: &Path, subtrees: &[Subtree]) -> Result<ResolvedRadProfile> {
        let mut profile = GsplatProfileAccumulator::new(self.sh)?;
        self.visit(root, subtrees, 0, |_, records| {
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
