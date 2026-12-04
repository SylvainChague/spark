//! Checked, multi-root, phase-aligned `chunk_tree_size` layout for out-of-core
//! RAD construction. Keeps the original `chunk_tree::chunk_tree_size` spatial
//! octant + feature-size priority packing while adding strict progress,
//! coincident-point, and graph-coverage guarantees.

use anyhow::{ensure, Result};
use ordered_float::OrderedFloat;
use std::{
    array,
    collections::{BinaryHeap, VecDeque},
};

use crate::{
    chunk_tree::Aabb,
    gsplat::GsplatArray,
    tsplat::{Tsplat, TsplatArray},
};

const BATCH_SIZE: usize = 64 * 1024;
const MIN_BATCH_SIZE: usize = 8 * 1024;
const STD_DEVS: f32 = 1.5;

pub struct ChunkTreeLayout {
    /// Emitted node indices (into `nodes`) in final chunk-tree order.
    pub order: Vec<usize>,
    /// `(child_count, child_start)` in `order` space for every node in `nodes`.
    /// Leaf nodes have `(0, 0)`.
    pub child_ranges: Vec<(u16, u32)>,
}

/// Computes a spatially octant-packed, feature-size-prioritized layout matching
/// `chunk_tree_size`.
///
/// - When `include_roots` is `true`, `roots` are placed at the front of `order`
///   followed by all descendants (used for the global top tree).
/// - When `include_roots` is `false`, `roots` act as external portals whose
///   `child_ranges` point into `order`, while `order` contains strictly the
///   descendants (used for per-bucket bodies).
/// - `phase` is the global starting offset modulo `65536` (`global_base % 65536`)
///   so 64K spatial octant batches align to actual RAD chunk boundaries.
pub fn compute_chunk_tree_checked(
    nodes: &GsplatArray,
    roots: &[usize],
    include_roots: bool,
    phase: usize,
) -> Result<ChunkTreeLayout> {
    let total = nodes.len();
    ensure!(total > 0, "empty chunk_tree input");
    ensure!(!roots.is_empty(), "chunk_tree requires at least one root");
    let phase = phase % BATCH_SIZE;

    let mut is_root = vec![false; total];
    for &root in roots {
        ensure!(root < total && !is_root[root], "invalid or duplicate root");
        is_root[root] = true;
    }

    let expected = if include_roots {
        total
    } else {
        total - roots.len()
    };
    let mut order = Vec::with_capacity(expected);
    let mut emitted = vec![false; total];
    let mut child_ranges = vec![(0_u16, 0_u32); total];

    if include_roots {
        for &root in roots {
            emitted[root] = true;
            order.push(root);
        }
    }

    let initial: Vec<usize> = roots
        .iter()
        .copied()
        .filter(|&r| !nodes.get_children(r).is_empty())
        .collect();
    let mut batches = VecDeque::new();
    if !initial.is_empty() {
        batches.push_back(initial);
    }

    while let Some(batch) = batches.pop_front() {
        let mut priority = BinaryHeap::with_capacity(batch.len());
        for parent in batch {
            let feature = nodes.get(parent).feature_size();
            ensure!(feature.is_finite(), "non-finite feature_size at node {parent}");
            priority.push((OrderedFloat(feature), parent));
        }

        let start_index = order.len();
        let global_start = phase + start_index;
        let global_end = (global_start + MIN_BATCH_SIZE).div_ceil(BATCH_SIZE) * BATCH_SIZE;
        let end_index = global_end - phase;

        while let Some((OrderedFloat(size), parent)) = priority.pop() {
            let children = nodes.get_children(parent);
            if children.is_empty() {
                continue;
            }
            if order.len() + children.len() > end_index && order.len() > start_index {
                priority.push((OrderedFloat(size), parent));
                break;
            }
            let child_start = u32::try_from(order.len())?;
            let child_count = u16::try_from(children.len())?;
            child_ranges[parent] = (child_count, child_start);

            for child in children {
                ensure!(
                    child < total && !emitted[child] && (include_roots || !is_root[child]),
                    "cycle, duplicate parent, or invalid child in chunk_tree"
                );
                emitted[child] = true;
                order.push(child);
                if !nodes.get_children(child).is_empty() {
                    let feature = nodes.get(child).feature_size();
                    ensure!(feature.is_finite(), "non-finite feature_size at node {child}");
                    priority.push((OrderedFloat(feature), child));
                }
            }
        }

        if priority.is_empty() {
            continue;
        }

        let remaining: Vec<usize> = priority.into_iter().map(|(_, parent)| parent).collect();
        let mut aabb = Aabb::empty();
        for &parent in &remaining {
            aabb = aabb.extend(&Aabb::from_splat(&nodes.get(parent), STD_DEVS));
        }
        let extent = aabb.extent();
        let max_extent = extent.max_element();
        let min_extent = extent.min_element();

        let mut split_batches: Vec<Vec<usize>> =
            if max_extent > 0.0 && max_extent >= 3.0 * min_extent {
                let axis = aabb.longest_axis().0;
                let split = axis.get_vec3(aabb.center());
                let (a, b): (Vec<usize>, Vec<usize>) = remaining
                    .into_iter()
                    .partition(|&parent| axis.get_vec3(nodes.get(parent).center()) < split);
                let mut pair = [a, b];
                pair.sort_by_key(|v| -(v.len() as isize));
                pair.into_iter().filter(|v| !v.is_empty()).collect()
            } else if max_extent > 0.0 {
                let mut octants: [Vec<usize>; 8] = array::from_fn(|_| Vec::new());
                let split = aabb.center();
                for parent in remaining {
                    let center = nodes.get(parent).center();
                    let octant = usize::from(center.x >= split.x)
                        + (usize::from(center.y >= split.y) << 1)
                        + (usize::from(center.z >= split.z) << 2);
                    octants[octant].push(parent);
                }
                let mut octants: Vec<Option<Vec<usize>>> =
                    octants.into_iter().map(Some).collect();
                [0, 1, 3, 2, 6, 7, 5, 4]
                    .into_iter()
                    .filter_map(|i| {
                        let v = octants[i].take().unwrap();
                        (!v.is_empty()).then_some(v)
                    })
                    .collect()
            } else {
                vec![remaining]
            };

        // Ensure spatial splitting always makes progress even on coincident splats.
        if split_batches.len() == 1 && split_batches[0].len() > 1 {
            let mut only = split_batches.pop().unwrap();
            let mid = only.len() / 2;
            let second = only.split_off(mid);
            split_batches.push(only);
            split_batches.push(second);
        }
        for next in split_batches {
            batches.push_back(next);
        }
    }

    ensure!(
        order.len() == expected,
        "incomplete chunk_tree coverage: emitted {}, expected {}",
        order.len(),
        expected
    );

    let mut pos = vec![usize::MAX; total];
    for (p, &old) in order.iter().enumerate() {
        pos[old] = p;
    }
    for (p, &old) in order.iter().enumerate() {
        let (count, start) = child_ranges[old];
        if count > 0 {
            let start = start as usize;
            ensure!(
                start > p && start + count as usize <= order.len(),
                "invalid forward child range in chunk_tree"
            );
        }
    }
    if !include_roots {
        for &root in roots {
            let (count, start) = child_ranges[root];
            if count > 0 {
                ensure!(
                    start as usize + count as usize <= order.len(),
                    "invalid portal child range in chunk_tree"
                );
            }
        }
    }

    Ok(ChunkTreeLayout {
        order,
        child_ranges,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bhatt_lod_checked::{compute_lod_tree_checked, compute_lod_tree_checked_max_roots},
        gsplat::{Gsplat, GsplatSH1},
    };
    use glam::{Quat, Vec3A};

    fn fixture(count: usize, coincident: bool) -> GsplatArray {
        let mut a = GsplatArray::new_capacity(count, 1);
        for i in 0..count {
            let x = i as f32;
            let center = if coincident {
                Vec3A::ZERO
            } else {
                Vec3A::new((x * 3.1).sin() * 10.0, (x * 1.7).cos() * 10.0, x * 0.02)
            };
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

    #[test]
    fn single_and_multi_root_phase_aligned_layouts_are_valid_bijections() -> Result<()> {
        for coincident in [false, true] {
            let mut single = fixture(512, coincident);
            let report = compute_lod_tree_checked(&mut single, 1.75, true, |_| {})?;
            assert_eq!(report.root_indices, vec![0]);
            let layout = compute_chunk_tree_checked(&single, &report.root_indices, true, 0)?;
            assert_eq!(layout.order.len(), single.len());
            assert_eq!(layout.order[0], 0);

            for max_roots in [1, 8, 64, 1024] {
                let mut forest = fixture(512, coincident);
                let report =
                    compute_lod_tree_checked_max_roots(&mut forest, 1.75, max_roots, true, |_| {})?;
                assert!(report.root_indices.len() <= max_roots);
                assert!(!report.root_indices.is_empty());
                for phase in [0, 12345, 60000, 65535] {
                    let layout = compute_chunk_tree_checked(
                        &forest,
                        &report.root_indices,
                        false,
                        phase,
                    )?;
                    assert_eq!(layout.order.len(), forest.len() - report.root_indices.len());
                    let mut total_children = 0_usize;
                    for &r in &report.root_indices {
                        total_children += layout.child_ranges[r].0 as usize;
                    }
                    for &old in &layout.order {
                        total_children += layout.child_ranges[old].0 as usize;
                    }
                    assert_eq!(total_children, layout.order.len());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn handles_single_node_with_fanout_exceeding_min_batch_size() -> Result<()> {
        // Construct a root with 10,000 direct children (> MIN_BATCH_SIZE = 8192)
        // at a phase near a 64K boundary so `order.len() + children.len() > end_index`
        // immediately on the first pop; progress guard must prevent infinite loop.
        let mut a = fixture(10_001, true);
        a.prepare_children();
        let children: Vec<usize> = (1..10_001).collect();
        a.set_children(0, &children);
        let layout = compute_chunk_tree_checked(&a, &[0], false, 60_000)?;
        assert_eq!(layout.order.len(), 10_000);
        assert_eq!(layout.child_ranges[0], (10_000, 0));
        Ok(())
    }
}
