//! Checked native builder with the same merge order and pruning policy as Bhatt.
//! The original generic builder remains the regression reference.

use crate::{
    gsplat::GsplatArray,
    symmat3::SymMat3,
    tsplat::{Tsplat, TsplatArray},
};
use ahash::AHashMap;
use glam::{I64Vec3, Vec3A};
use ordered_float::OrderedFloat;
use smallvec::{smallvec, SmallVec};
use std::collections::BinaryHeap;

#[derive(Debug)]
pub enum BuildError {
    ChildCount { node: usize, count: usize },
    Numeric(String),
}
impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChildCount { node, count } => write!(
                f,
                "node {node} has {count} pruned children; subdivision required"
            ),
            Self::Numeric(message) => write!(f, "invalid hierarchy arithmetic: {message}"),
        }
    }
}
impl std::error::Error for BuildError {}
type Result<T> = std::result::Result<T, BuildError>;

/// Original input index for leaves; usize::MAX for generated interior nodes.
pub struct BuildReport {
    pub leaf_input_indices: Vec<usize>,
    pub root_indices: Vec<usize>,
}

struct CachedNode {
    covariance: SymMat3,
    determinant: f32,
    rgb: Vec3A,
    feature: f32,
    weight: f32,
}
impl CachedNode {
    fn new(nodes: &GsplatArray, index: usize) -> Result<Self> {
        let node = nodes.get(index);
        let covariance = SymMat3::new_scale_quaternion(node.scales(), node.quaternion());
        let feature = node.feature_size();
        let weight = node.area() * node.opacity();
        if !node.center().is_finite()
            || !node.scales().is_finite()
            || !node.quaternion().is_finite()
            || !node.rgb().is_finite()
            || !node.opacity().is_finite()
            || !feature.is_finite()
            || !weight.is_finite()
        {
            return Err(BuildError::Numeric(format!("non-finite node {index}")));
        }
        Ok(Self {
            covariance,
            determinant: covariance.determinant(),
            rgb: node.rgb(),
            feature,
            weight,
        })
    }
}

fn cached_similarity(nodes: &GsplatArray, cache: &[CachedNode], a: usize, b: usize) -> f32 {
    let aa = &cache[a];
    let bb = &cache[b];
    let sigma = SymMat3::new_average(&aa.covariance, &bb.covariance);
    let spatial = if let Some(inv) = sigma.inverse() {
        let delta = nodes.get(b).center() - nodes.get(a).center();
        let quad = inv.xx() * delta.x * delta.x
            + inv.yy() * delta.y * delta.y
            + inv.zz() * delta.z * delta.z
            + 2.0 * inv.xy() * delta.x * delta.y
            + 2.0 * inv.xz() * delta.x * delta.z
            + 2.0 * inv.yz() * delta.y * delta.z;
        let term1 = 0.125 * quad;
        let term2 = 0.5 * (sigma.determinant() / (aa.determinant * bb.determinant).sqrt()).ln();
        (-(term1 + term2)).exp()
    } else {
        1.0
    };
    let metric = spatial * (-(aa.rgb - bb.rgb).length_squared()).exp();
    if metric.is_nan() {
        0.0
    } else {
        metric
    }
}

fn grid(nodes: &GsplatArray, index: usize, step: f32) -> Result<I64Vec3> {
    let g = nodes.get(index).grid(step);
    if g.cmple(I64Vec3::splat(i64::MIN + 1)).any() || g.cmpge(I64Vec3::splat(i64::MAX - 1)).any() {
        return Err(BuildError::Numeric(format!(
            "spatial grid overflow at node {index}"
        )));
    }
    Ok(g)
}

pub fn compute_lod_tree_checked(
    nodes: &mut GsplatArray,
    lod_base: f32,
    use_cache: bool,
    logger: impl Fn(&str),
) -> Result<BuildReport> {
    compute_lod_tree_checked_max_roots(nodes, lod_base, 1, use_cache, logger)
}

/// Builds a checked Bhatt LoD forest, stopping merges once at most `max_roots`
/// active roots remain. With `max_roots == 1`, output is identical to the
/// single-root builder.
pub fn compute_lod_tree_checked_max_roots(
    nodes: &mut GsplatArray,
    lod_base: f32,
    max_roots: usize,
    use_cache: bool,
    logger: impl Fn(&str),
) -> Result<BuildReport> {
    if !lod_base.is_finite() || lod_base <= 1.0 {
        return Err(BuildError::Numeric("invalid LoD base".into()));
    }
    if max_roots == 0 {
        return Err(BuildError::Numeric("invalid max_roots".into()));
    }
    let initial = nodes.len();
    if initial == 0 {
        return Ok(BuildReport {
            leaf_input_indices: Vec::new(),
            root_indices: Vec::new(),
        });
    }
    let mut cache: Vec<_> = (0..initial)
        .map(|i| CachedNode::new(nodes, i))
        .collect::<Result<_>>()?;
    let mut source: Vec<_> = (0..initial).collect();
    source.sort_by_key(|&i| OrderedFloat(cache[i].feature));
    nodes.permute(&source);
    cache = source
        .iter()
        .map(|&i| {
            let c = &cache[i];
            CachedNode {
                covariance: c.covariance,
                determinant: c.determinant,
                rgb: c.rgb,
                feature: c.feature,
                weight: c.weight,
            }
        })
        .collect();
    nodes.prepare_children();
    let capacity = initial
        .checked_mul(2)
        .and_then(|v| v.checked_sub(1))
        .ok_or_else(|| BuildError::Numeric("node-count overflow".into()))?;
    let mut live = Vec::with_capacity(capacity);
    live.resize(initial, true);
    let mut live_roots = initial;
    let mut level = cache[0].feature.max(0.000001).log(2.0).ceil() as i32;
    let mut frontier = 0;
    let mut active = BinaryHeap::new();
    let mut cells = AHashMap::<I64Vec3, SmallVec<[usize; 8]>>::new();
    while live_roots > max_roots {
        let step = 2.0_f32.powf(level as f32);
        if !step.is_finite() || step <= 0.0 {
            return Err(BuildError::Numeric("merge scale exhausted".into()));
        }
        let begin = frontier;
        while frontier < initial && cache[frontier].feature <= step {
            frontier += 1;
        }
        // Keep BinaryHeap::extend's original bulk-insertion behavior: its
        // internal iteration order affects equal-score neighbor tie breaks.
        if frontier > begin {
            let added: Vec<_> = (begin..frontier)
                .map(|i| (OrderedFloat(-cache[i].feature), i))
                .collect();
            active.extend(added);
        }
        logger(&format!(
            "level={level} frontier={frontier}/{initial} active={} nodes={}",
            active.len(),
            nodes.len()
        ));
        cells.clear();
        for &(_, index) in active.iter() {
            cells
                .entry(grid(nodes, index, step)?)
                .or_default()
                .push(index);
        }
        let mut next = Vec::new();
        while let Some((OrderedFloat(negative_size), index)) = active.pop() {
            if !live[index] {
                continue;
            }
            let g = grid(nodes, index, step)?;
            let mut best = (usize::MAX, -f32::INFINITY, I64Vec3::splat(i64::MAX));
            for z in g.z - 1..=g.z + 1 {
                for y in g.y - 1..=g.y + 1 {
                    for x in g.x - 1..=g.x + 1 {
                        let cell = I64Vec3::new(x, y, z);
                        if let Some(neighbors) = cells.get(&cell) {
                            for &neighbor in neighbors {
                                if live[neighbor] && neighbor != index {
                                    let metric = if use_cache {
                                        cached_similarity(nodes, &cache, index, neighbor)
                                    } else {
                                        nodes.similarity(index, neighbor)
                                    };
                                    if metric > best.1 {
                                        best = (neighbor, metric, cell);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if best.0 == usize::MAX {
                next.push((OrderedFloat(negative_size), index));
                continue;
            }
            let merged = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                nodes.new_merged(&[index, best.0], 0.0)
            }))
            .map_err(|_| {
                BuildError::Numeric(format!("merge failed at nodes {index}, {}", best.0))
            })?;
            cache.push(CachedNode::new(nodes, merged)?);
            source.push(usize::MAX);
            live[index] = false;
            cells.get_mut(&g).unwrap().retain(|v| *v != index);
            live[best.0] = false;
            cells.get_mut(&best.2).unwrap().retain(|v| *v != best.0);
            live.push(true);
            live_roots -= 1;
            if live_roots <= max_roots {
                break;
            }
            let size = cache[merged].feature;
            if size > step {
                next.push((OrderedFloat(-size), merged));
            } else {
                cells
                    .entry(grid(nodes, merged, step)?)
                    .or_default()
                    .push(merged);
                active.push((OrderedFloat(-size), merged));
            }
        }
        if live_roots <= max_roots {
            break;
        }
        level += 1;
        active.extend(next);
        if frontier == initial && active.len() <= 1 {
            break;
        }
    }
    let roots: Vec<usize> = live
        .iter()
        .enumerate()
        .filter_map(|(i, &alive)| alive.then_some(i))
        .collect();
    if roots.len() != live_roots || roots.is_empty() || roots.len() > max_roots {
        return Err(BuildError::Numeric("root count mismatch".into()));
    }
    let mut keep = vec![false; nodes.len()];
    keep[..initial].fill(true);
    for &root in &roots {
        keep[root] = true;
    }
    // Binary parents were appended after both children. Ascending IDs are a
    // postorder, avoiding recursion even for a highly unbalanced merge tree.
    let mut scores = vec![0.0_f32; nodes.len()];
    let mut returned: Vec<SmallVec<[usize; 1]>> = vec![SmallVec::new(); nodes.len()];
    for index in 0..nodes.len() {
        let children = nodes.get_children(index);
        if children.is_empty() {
            scores[index] = cache[index].weight;
            returned[index].push(index);
            continue;
        }
        let mut maximum = -f32::INFINITY;
        let mut flattened = SmallVec::<[usize; 1]>::new();
        for child in children {
            if child >= index {
                return Err(BuildError::Numeric("non-postorder merge tree".into()));
            }
            maximum = maximum.max(scores[child]);
            flattened.extend(std::mem::take(&mut returned[child]));
        }
        if flattened.len() > u16::MAX as usize {
            return Err(BuildError::ChildCount {
                node: index,
                count: flattened.len(),
            });
        }
        if cache[index].weight >= maximum * lod_base {
            keep[index] = true;
        }
        if keep[index] {
            nodes.set_children(index, &flattened);
            scores[index] = cache[index].weight;
            returned[index] = smallvec![index];
        } else {
            nodes.set_children(index, &[]);
            scores[index] = maximum;
            returned[index] = flattened;
        }
    }
    drop(returned);
    drop(scores);
    let output_count = keep.iter().filter(|&&v| v).count();
    let mut indices = Vec::with_capacity(nodes.len());
    let root_indices = if roots.len() == 1 {
        let root = roots[0];
        indices.push(root);
        let mut limit = cache[root].feature;
        let mut pending = vec![root];
        loop {
            let mut next = Vec::new();
            for index in pending.drain(..) {
                let mut stack = vec![index];
                while let Some(index) = stack.pop() {
                    if cache[index].feature < limit {
                        next.push(index);
                        continue;
                    }
                    let mut children = nodes.get_children(index);
                    if children.is_empty() {
                        continue;
                    }
                    let remapped: SmallVec<[usize; 8]> =
                        (indices.len()..indices.len() + children.len()).collect();
                    nodes.set_children(index, &remapped);
                    children.sort();
                    indices.extend(children.iter().copied());
                    stack.extend(children.iter().rev().copied());
                }
            }
            if next.is_empty() {
                break;
            }
            limit /= 4.0;
            pending = next;
        }
        vec![0]
    } else {
        let mut new_pos = vec![usize::MAX; nodes.len()];
        for &root in &roots {
            new_pos[root] = indices.len();
            indices.push(root);
        }
        for (i, &k) in keep.iter().enumerate() {
            if k && new_pos[i] == usize::MAX {
                new_pos[i] = indices.len();
                indices.push(i);
            }
        }
        for &old in &indices {
            let mut children = nodes.get_children(old);
            if !children.is_empty() {
                for child in &mut children {
                    let mapped = new_pos[*child];
                    if mapped == usize::MAX {
                        return Err(BuildError::Numeric("pruned child reference".into()));
                    }
                    *child = mapped;
                }
                nodes.set_children(old, &children);
            }
        }
        (0..roots.len()).collect()
    };
    if indices.len() != output_count {
        return Err(BuildError::Numeric("pruning coverage mismatch".into()));
    }
    let leaves = indices.iter().map(|&i| source[i]).collect();
    indices.extend(
        keep.iter()
            .enumerate()
            .filter(|(_, keep)| !**keep)
            .map(|(i, _)| i),
    );
    nodes.permute(&indices);
    nodes.truncate(output_count);
    Ok(BuildReport {
        leaf_input_indices: leaves,
        root_indices,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bhatt_lod,
        gsplat::{Gsplat, GsplatSH1},
    };
    use glam::Quat;
    fn fixture(count: usize) -> GsplatArray {
        let mut a = GsplatArray::new_capacity(count, 1);
        for i in 0..count {
            let x = i as f32;
            let center = Vec3A::new((x * 3.1).sin(), (x * 1.7).cos(), x * 0.02);
            a.push_splat(
                Gsplat::new(
                    center,
                    0.1 + (i % 9) as f32 * 0.1,
                    Vec3A::new(0.1, (x * 0.1).sin().abs(), 0.5),
                    Vec3A::new(
                        0.01 + (x * 0.3).sin().abs() * 0.03,
                        0.02 + (x * 0.7).cos().abs() * 0.09,
                        0.03 + (x * 1.1).sin().abs() * 0.2,
                    ),
                    Quat::from_euler(glam::EulerRot::XYZ, x * 0.17, x * 0.13, x * 0.31),
                ),
                Some(GsplatSH1::new([Vec3A::splat(x * 0.001); 3])),
                None,
                None,
            );
        }
        a
    }
    fn assert_same(a: &GsplatArray, b: &GsplatArray) {
        assert_eq!(a.len(), b.len());
        for i in 0..a.len() {
            assert_eq!(
                format!("{:?}", a.get(i)),
                format!("{:?}", b.get(i)),
                "node {i}"
            );
            assert_eq!(a.get_children(i), b.get_children(i), "children {i}");
            assert_eq!(a.get_sh1(i), b.get_sh1(i));
        }
    }
    #[test]
    fn cached_and_checked_builds_match_original() {
        for count in [0, 1, 2, 31, 256, 1024] {
            let mut reference = fixture(count);
            bhatt_lod::compute_lod_tree(&mut reference, 1.75, |_| {});
            for cached in [false, true] {
                let mut candidate = fixture(count);
                let report =
                    compute_lod_tree_checked(&mut candidate, 1.75, cached, |_| {}).unwrap();
                assert_same(&reference, &candidate);
                let mut ids: Vec<_> = report
                    .leaf_input_indices
                    .into_iter()
                    .filter(|&v| v != usize::MAX)
                    .collect();
                ids.sort();
                assert_eq!(ids, (0..count).collect::<Vec<_>>());
            }
        }
    }
    #[test]
    fn rejects_nonfinite_input_and_invalid_lod_base() {
        let mut a = fixture(2);
        a.splats[1].center.x = f32::NAN;
        assert!(compute_lod_tree_checked(&mut a, 1.75, true, |_| {}).is_err());
        assert!(compute_lod_tree_checked(&mut fixture(2), 1.0, true, |_| {}).is_err());
    }
}
