//! Bounded profile selection for Spark's half-float Gsplat representation.

use anyhow::{ensure, Result};
use half::f16;
use ordered_float::OrderedFloat;
use serde::{Deserialize, Serialize};

use crate::decoder::{SplatEncoding, SplatGetter};
use crate::gsplat::GsplatArray;
use crate::rad::{
    RadAlphaEncoding, RadCenterEncoding, RadEncoder, RadOrientationEncoding, RadRgbEncoding,
    RadScalesEncoding, RadShEncoding,
};
use crate::tsplat::Tsplat;

/// Immutable, serializable profile shared by every chunk of an asset.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResolvedRadProfile {
    max_sh: usize,
    alpha: RadAlphaEncoding,
    rgb: RadRgbEncoding,
    scales: RadScalesEncoding,
    encoding: Option<SplatEncoding>,
}

impl ResolvedRadProfile {
    pub fn max_sh(&self) -> usize {
        self.max_sh
    }
    pub fn encoding(&self) -> Option<&SplatEncoding> {
        self.encoding.as_ref()
    }

    pub fn encoder<T: SplatGetter>(&self, getter: T) -> RadEncoder<T> {
        let mut encoder = RadEncoder::new(getter)
            .with_max_sh(self.max_sh)
            .with_center_encoding(RadCenterEncoding::F32LeBytes)
            .with_alpha_encoding(self.alpha)
            .with_rgb_encoding(self.rgb)
            .with_scales_encoding(self.scales)
            .with_orientation_encoding(RadOrientationEncoding::Oct88R8)
            .with_sh_encoding(RadShEncoding::S8);
        encoder.encoding = self.encoding.clone();
        encoder
    }
}

struct HalfHistogram {
    bins: Vec<u64>,
    count: u64,
}

impl HalfHistogram {
    fn new() -> Self {
        Self {
            bins: vec![0; 65536],
            count: 0,
        }
    }
    fn add(&mut self, value: f16) {
        self.bins[value.to_bits() as usize] += 1;
        self.count += 1;
    }
    fn quantile(&self, fraction: f32, decode: impl Fn(f16) -> f32) -> f32 {
        // Deliberately preserve the producer's f32 rank calculation, even when
        // the histogram counts are larger than f32's exact integer range.
        let rank = ((self.count as f32 * fraction).round() as u64).min(self.count - 1);
        let mut values: Vec<_> = self
            .bins
            .iter()
            .enumerate()
            .filter(|(_, count)| **count != 0)
            .map(|(bits, count)| (decode(f16::from_bits(bits as u16)), *count))
            .collect();
        values.sort_by_key(|(value, _)| OrderedFloat(*value));
        let mut cumulative = 0;
        for (value, count) in values {
            cumulative += count;
            if cumulative > rank {
                return value;
            }
        }
        unreachable!("non-empty histogram contains its quantile")
    }
}

/// Statistics over final, retained nodes, after compact LoD opacity encoding.
/// Memory is at most five 512 KiB histograms, independent of the node count.
pub struct GsplatProfileAccumulator {
    max_sh: usize,
    count: u64,
    max_alpha: f32,
    rgb: HalfHistogram,
    scales: HalfHistogram,
    sh: Vec<HalfHistogram>,
}

impl GsplatProfileAccumulator {
    pub fn new(max_sh: usize) -> Result<Self> {
        ensure!(max_sh <= 3, "invalid SH degree");
        Ok(Self {
            max_sh,
            count: 0,
            max_alpha: f32::NEG_INFINITY,
            rgb: HalfHistogram::new(),
            scales: HalfHistogram::new(),
            sh: (0..max_sh).map(|_| HalfHistogram::new()).collect(),
        })
    }

    pub fn add(&mut self, nodes: &GsplatArray) -> Result<()> {
        ensure!(
            nodes.max_sh_degree >= self.max_sh,
            "missing SH coefficients"
        );
        for (i, splat) in nodes.splats.iter().enumerate() {
            ensure!(
                splat.center.is_finite()
                    && splat.opacity.is_finite()
                    && splat.rgb.iter().all(|v| v.is_finite())
                    && splat.quaternion.iter().all(|v| v.is_finite()),
                "non-finite retained node {i}"
            );
            let scales = (&*splat).scales().to_array();
            ensure!(
                scales.iter().all(|v| v.is_finite()),
                "non-finite retained scales {i}"
            );
            self.max_alpha = self.max_alpha.max(splat.opacity.to_f32());
            for value in splat.rgb {
                self.rgb.add(value);
            }
            let mut axes = [0, 1, 2];
            axes.sort_by_key(|&axis| OrderedFloat(scales[axis]));
            for axis in &axes[1..] {
                self.scales.add(splat.ln_scales[*axis]);
            }
            for band in 0..self.max_sh {
                let values: &[[f16; 3]] = match band {
                    0 => &nodes.sh1[i].0,
                    1 => &nodes.sh2[i].0,
                    _ => &nodes.sh3[i].0,
                };
                for &value in values.iter().flatten() {
                    ensure!(value.is_finite(), "non-finite retained SH at node {i}");
                    self.sh[band].add(value);
                }
            }
            self.count += 1;
        }
        Ok(())
    }

    pub fn finish(self) -> Result<ResolvedRadProfile> {
        ensure!(self.count > 0, "cannot resolve an empty RAD profile");
        let rgb_min = self.rgb.quantile(0.01, f16::to_f32).min(0.0);
        let rgb_max = self.rgb.quantile(0.99, f16::to_f32).max(1.0);
        let mut encoding = None;
        let rgb = if rgb_min < -1.0 || rgb_max > 2.0 {
            RadRgbEncoding::F16
        } else {
            let e = encoding.get_or_insert_with(SplatEncoding::default);
            e.rgb_min = rgb_min;
            e.rgb_max = rgb_max;
            RadRgbEncoding::R8Delta
        };
        let scale1 = self.scales.quantile(0.01, |v| v.to_f32().exp());
        let scale99 = self.scales.quantile(0.99, |v| v.to_f32().exp());
        let ln_min = scale1.max(1.0e-30).ln().min(-12.0);
        let ln_max = scale99.max(1.0e-30).ln().max(9.0);
        let scales = if ln_max - ln_min > 25.0 {
            RadScalesEncoding::LnF16
        } else {
            let e = encoding.get_or_insert_with(SplatEncoding::default);
            e.ln_scale_min = ln_min;
            e.ln_scale_max = ln_max;
            RadScalesEncoding::Ln0R8
        };
        for (band, hist) in self.sh.iter().enumerate() {
            let limit = hist
                .quantile(0.05, f16::to_f32)
                .abs()
                .max(hist.quantile(0.95, f16::to_f32).abs())
                .max(1.0);
            let e = encoding.get_or_insert_with(SplatEncoding::default);
            match band {
                0 => e.sh1_max = limit,
                1 => e.sh2_max = limit,
                _ => e.sh3_max = limit,
            }
        }
        Ok(ResolvedRadProfile {
            max_sh: self.max_sh,
            alpha: if self.max_alpha > 1.0 {
                RadAlphaEncoding::F16
            } else {
                RadAlphaEncoding::R8
            },
            rgb,
            scales,
            encoding,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gsplat::{Gsplat, GsplatSH1, GsplatSH2, GsplatSH3};
    use crate::rad::RadChunkBuffers;
    use crate::tsplat::TsplatArray;
    use glam::{Quat, Vec3A};

    fn fixture(sh: usize, wide: bool) -> GsplatArray {
        let mut a = GsplatArray::new_capacity(257, sh);
        for i in 0..257 {
            let x = i as f32 / 256.0;
            let rgb = if wide {
                Vec3A::new(x * 8.0 - 3.0, x, 7.0 - x)
            } else {
                Vec3A::new(x - 0.1, x, x + 0.1)
            };
            let scale = if wide {
                Vec3A::new(1e-15, 1e-12, 1e10)
            } else {
                Vec3A::new(0.0, 0.01 + x, 0.2)
            };
            let s = Gsplat::new(
                Vec3A::new(x, x * 2.0, -x),
                x * 2.0,
                rgb,
                scale,
                Quat::IDENTITY,
            );
            a.push_splat(
                s,
                (sh >= 1).then(|| GsplatSH1::new([Vec3A::splat(x * 5.0 - 2.0); 3])),
                (sh >= 2).then(|| GsplatSH2::new([Vec3A::splat(x * 4.0 - 1.0); 5])),
                (sh >= 3).then(|| GsplatSH3::new([Vec3A::splat(x * 7.0 - 3.0); 7])),
            );
        }
        a.prepare_children();
        a
    }

    #[test]
    fn bounded_profiles_and_chunk_payloads_match_legacy() -> Result<()> {
        for sh in 0..=3 {
            for wide in [false, true] {
                let mut stats = GsplatProfileAccumulator::new(sh)?;
                stats.add(&fixture(sh, wide))?;
                let profile = stats.finish()?;
                let mut original = RadEncoder::new(fixture(sh, wide));
                original.resolve_encoding();
                let mut candidate = profile.encoder(fixture(sh, wide));
                assert_eq!(original.alpha_encoding, candidate.alpha_encoding);
                assert_eq!(original.rgb_encoding, candidate.rgb_encoding);
                assert_eq!(original.scales_encoding, candidate.scales_encoding);
                assert_eq!(
                    serde_json::to_value(&original.encoding)?,
                    serde_json::to_value(&candidate.encoding)?
                );
                let mut scratch = RadChunkBuffers::default();
                assert_eq!(
                    original.encode_chunk_at(0, 257, 65536, &mut scratch)?,
                    candidate.encode_chunk_at(0, 257, 65536, &mut scratch)?
                );
            }
        }
        Ok(())
    }

    #[test]
    fn empty_profile_fails_and_large_ranks_preserve_f32_policy() {
        assert!(GsplatProfileAccumulator::new(0).unwrap().finish().is_err());
        let mut h = HalfHistogram::new();
        h.bins[f16::from_f32(-1.0).to_bits() as usize] = 50_000_000;
        h.bins[f16::from_f32(1.0).to_bits() as usize] = 950_000_000;
        h.count = 1_000_000_000;
        assert_eq!(h.quantile(0.05, f16::to_f32), 1.0);
    }
}
