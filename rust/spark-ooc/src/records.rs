use anyhow::{ensure, Result};
use glam::Vec3;
use half::f16;
use serde::{Deserialize, Serialize};
use spark_lib::{
    gsplat::{Gsplat, GsplatArray, GsplatSH1},
    tsplat::{Tsplat, TsplatArray},
};
use std::{
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    path::Path,
};

pub const NO_SOURCE: u64 = u64::MAX;
pub const IO_BUFFER: usize = 1024 * 1024;

#[derive(Clone, Debug)]
pub struct Record {
    pub splat: Gsplat,
    pub sh1: GsplatSH1,
    pub source: u64,
    pub child_count: u16,
    pub child_start: u32,
}

impl Record {
    pub fn size(sh: usize) -> usize {
        48 + 18 * sh
    }
    pub fn encode(&self, sh: usize, out: &mut [u8; 66]) {
        let mut offset = 0;
        macro_rules! put {
            ($bytes:expr) => {{
                let bytes = $bytes;
                out[offset..offset + bytes.len()].copy_from_slice(&bytes);
                offset += bytes.len();
            }};
        }
        put!(self.source.to_le_bytes());
        for value in self.splat.center.to_array() {
            put!(value.to_le_bytes());
        }
        put!(self.splat.opacity.to_bits().to_le_bytes());
        for value in self.splat.rgb {
            put!(value.to_bits().to_le_bytes());
        }
        for value in self.splat.ln_scales {
            put!(value.to_bits().to_le_bytes());
        }
        for value in self.splat.quaternion {
            put!(value.to_bits().to_le_bytes());
        }
        if sh == 1 {
            for value in self.sh1.0.iter().flatten() {
                put!(value.to_bits().to_le_bytes());
            }
        }
        put!(self.child_count.to_le_bytes());
        put!(self.child_start.to_le_bytes());
        debug_assert_eq!(offset, Self::size(sh));
    }
    pub fn decode(sh: usize, bytes: &[u8]) -> Result<Self> {
        ensure!(
            sh <= 1 && bytes.len() == Self::size(sh),
            "invalid canonical record size"
        );
        let mut offset = 0;
        macro_rules! take {
            ($kind:ty, $size:expr) => {{
                let value =
                    <$kind>::from_le_bytes(bytes[offset..offset + $size].try_into().unwrap());
                offset += $size;
                value
            }};
        }
        let source = take!(u64, 8);
        let center = Vec3::from_array(std::array::from_fn(|_| take!(f32, 4)));
        let opacity = f16::from_bits(take!(u16, 2));
        let rgb = std::array::from_fn(|_| f16::from_bits(take!(u16, 2)));
        let ln_scales = std::array::from_fn(|_| f16::from_bits(take!(u16, 2)));
        let quaternion = std::array::from_fn(|_| f16::from_bits(take!(u16, 2)));
        let sh1 = if sh == 1 {
            GsplatSH1(std::array::from_fn(|_| {
                std::array::from_fn(|_| f16::from_bits(take!(u16, 2)))
            }))
        } else {
            GsplatSH1::default()
        };
        let child_count = take!(u16, 2);
        let child_start = take!(u32, 4);
        debug_assert_eq!(offset, bytes.len());
        Ok(Self {
            splat: Gsplat {
                center,
                opacity,
                rgb,
                ln_scales,
                quaternion,
            },
            sh1,
            source,
            child_count,
            child_start,
        })
    }
    pub fn validate(&self, sh: usize) -> Result<()> {
        let s = &self.splat;
        ensure!(
            s.center.is_finite()
                && s.scales().is_finite()
                && s.quaternion().is_finite()
                && s.opacity.is_finite()
                && s.rgb.iter().all(|v| v.is_finite()),
            "non-finite splat {}",
            self.source
        );
        ensure!(
            sh == 0 || self.sh1.0.iter().flatten().all(|v| v.is_finite()),
            "non-finite SH at splat {}",
            self.source
        );
        Ok(())
    }
    pub fn keep(&self) -> bool {
        let s = &self.splat;
        s.opacity() > 0.0 && s.max_scale() > 0.0 && s.quaternion().length() > 0.0
    }
    pub fn compact_opacity(&mut self) {
        let s = &self.splat;
        if s.opacity() > 1.0 {
            self.splat.opacity =
                f16::from_f32((0.25 * (s.lod_opacity() - 1.0) + 1.0).clamp(1.0, 2.0));
        }
    }
    pub fn from_array(a: &GsplatArray, index: usize, source: u64) -> Result<Self> {
        let (count, start) = a.get_child_count_start(index);
        Ok(Self {
            splat: a.splats[index].clone(),
            sh1: if a.max_sh_degree == 1 {
                a.sh1[index].clone()
            } else {
                GsplatSH1::default()
            },
            source,
            child_count: u16::try_from(count)?,
            child_start: u32::try_from(start)?,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Bounds {
    pub min: [f32; 3],
    pub max: [f32; 3],
}
impl Bounds {
    pub fn empty() -> Self {
        Self {
            min: [f32::INFINITY; 3],
            max: [f32::NEG_INFINITY; 3],
        }
    }
    pub fn add(&mut self, center: Vec3) {
        for i in 0..3 {
            self.min[i] = self.min[i].min(center[i]);
            self.max[i] = self.max[i].max(center[i]);
        }
    }
}

pub struct RecordReader {
    reader: BufReader<File>,
    sh: usize,
    remaining: u64,
}
impl RecordReader {
    pub fn open(path: &Path, sh: usize, first: u64, count: u64) -> Result<Self> {
        ensure!(sh <= 1, "unsupported canonical SH degree");
        let size = Record::size(sh) as u64;
        let mut file = File::open(path)?;
        let bytes = file.metadata()?.len();
        ensure!(
            first
                .checked_add(count)
                .and_then(|v| v.checked_mul(size))
                .is_some_and(|v| v <= bytes),
            "truncated canonical file"
        );
        file.seek(SeekFrom::Start(first.checked_mul(size).unwrap()))?;
        Ok(Self {
            reader: BufReader::with_capacity(IO_BUFFER, file),
            sh,
            remaining: count,
        })
    }
    pub fn next(&mut self) -> Result<Option<Record>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut bytes = [0; 66];
        let size = Record::size(self.sh);
        self.reader.read_exact(&mut bytes[..size])?;
        self.remaining -= 1;
        Ok(Some(Record::decode(self.sh, &bytes[..size])?))
    }
}

pub fn array_from_records(records: &[Record], sh: usize, with_children: bool) -> GsplatArray {
    let mut a = GsplatArray::new_capacity(records.len(), sh);
    for record in records {
        a.push_splat(
            record.splat.clone(),
            (sh == 1).then(|| record.sh1.clone()),
            None,
            None,
        );
    }
    if with_children {
        a.prepare_children();
        for (i, record) in records.iter().enumerate() {
            a.children[i] = (record.child_start as usize
                ..record.child_start as usize + record.child_count as usize)
                .collect();
        }
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_records_preserve_every_stored_bit() -> Result<()> {
        // Include signed zero, subnormals and NaN payloads: serialization must
        // be bit preserving even though ingestion rejects non-finite records.
        for sh in [0, 1] {
            let mut bytes = [0_u8; 66];
            for (i, byte) in bytes.iter_mut().enumerate() {
                *byte = (i * 73 + 19) as u8;
            }
            bytes[..8].copy_from_slice(&(u32::MAX as u64 + 123).to_le_bytes());
            bytes[20..22].copy_from_slice(&0x8000_u16.to_le_bytes());
            bytes[22..24].copy_from_slice(&1_u16.to_le_bytes());
            bytes[24..26].copy_from_slice(&0x7e51_u16.to_le_bytes());
            let n = Record::size(sh);
            bytes[n - 6..n - 4].copy_from_slice(&1_u16.to_le_bytes());
            bytes[n - 4..n].copy_from_slice(&2_u32.to_le_bytes());
            let record = Record::decode(sh, &bytes[..n])?;
            let array = array_from_records(&[record.clone()], sh, true);
            let restored = Record::from_array(&array, 0, record.source)?;
            let mut encoded = [0; 66];
            restored.encode(sh, &mut encoded);
            assert_eq!(&bytes[..n], &encoded[..n]);
            assert!(restored.validate(sh).is_err());
        }
        Ok(())
    }
}
