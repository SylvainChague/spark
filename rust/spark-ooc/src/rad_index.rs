//! Unity RADX v1. Offsets are explicit: no Rust layout, host endian or enum
//! discriminants leak onto disk. Only one chunk's decoded geometry is retained.
use crate::{
    rad_stream::{CHUNK_SIZE, MAX_NODES},
    storage,
    validate::Validation,
};
use anyhow::{bail, ensure, Context, Result};
use half::f16;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::Path,
    str::FromStr,
};

const HEADER: usize = 208;
const STRIDE: usize = 64;
const MAX_INDEX_BYTES: usize = HEADER + STRIDE * MAX_NODES.div_ceil(CHUNK_SIZE) as usize + 32;
const BOUNDS: u32 = 1;
const SOURCE_HASH: u32 = 2;
const LEAVES: u32 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Coordinates {
    Ldb,
    Rdb,
    Lub,
    Rub,
    Ldf,
    Rdf,
    Luf,
    Ruf,
}
impl FromStr for Coordinates {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        use Coordinates::*;
        Ok(match s {
            "ldb" => Ldb,
            "rdb" => Rdb,
            "lub" => Lub,
            "rub" => Rub,
            "ldf" => Ldf,
            "rdf" => Rdf,
            "luf" => Luf,
            "ruf" => Ruf,
            _ => bail!("expected --coords ldb|rdb|lub|rub|ldf|rdf|luf|ruf"),
        })
    }
}
impl Coordinates {
    fn wire(self) -> u8 {
        use Coordinates::*;
        match self {
            Ldb => 1,
            Rdb => 2,
            Lub => 3,
            Rub => 4,
            Ldf => 5,
            Rdf => 6,
            Luf => 7,
            Ruf => 8,
        }
    }
    fn signs(self) -> [f32; 3] {
        // X right, Y up and Z forward are bits 0, 1 and 2 of (wire ID - 1).
        std::array::from_fn(|c| {
            if (self.wire() - 1) & (1 << c) == 0 {
                -1.0
            } else {
                1.0
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexValidation {
    pub index_bytes: u64,
    pub index_sha256: String,
    pub source_coordinates: Coordinates,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Profile {
    codecs: [u8; 3],
    ranges: [f32; 9],
}
impl Profile {
    fn parse(props: &[Value], sh: u8) -> Result<Self> {
        // The validator has already checked property names, order and count.
        let mut p = Self::default();
        for (i, prop) in props.iter().enumerate() {
            let name = prop["property"].as_str().context("missing property")?;
            let codec = prop["encoding"].as_str().context("missing codec")?;
            let value = |k: &str| -> Result<f32> {
                let v = prop[k]
                    .as_f64()
                    .with_context(|| format!("missing {name}.{k}"))? as f32;
                ensure!(v.is_finite(), "non-finite {name}.{k}");
                Ok(v)
            };
            match (name, codec) {
                ("center", "f32_lebytes")
                | ("alpha" | "rgb", "f16")
                | ("scales", "ln_f16")
                | ("orientation", "oct88r8")
                | ("child_count", "u16")
                | ("child_start", "u32") => (),
                ("alpha", "r8") | ("rgb", "r8_delta") | ("scales", "ln_0r8") => {
                    let j = i - 1;
                    p.codecs[j] = 1;
                    p.ranges[2 * j] = value("min")?;
                    p.ranges[2 * j + 1] = value("max")?;
                }
                ("sh1", "s8") => {
                    let max = value("max")?;
                    ensure!(
                        prop.get("min").is_none() || value("min")? == -max,
                        "asymmetric sh1 range"
                    );
                    p.ranges[6] = max;
                }
                _ => bail!("unsupported Unity encoding {name}/{codec}"),
            }
        }
        p.validate(sh)?;
        Ok(p)
    }
    fn validate(&self, sh: u8) -> Result<()> {
        ensure!(
            sh <= 1 && self.ranges.iter().all(|v| v.is_finite()),
            "invalid SH degree or range"
        );
        for (i, &codec) in self.codecs.iter().enumerate() {
            let (lo, hi) = (self.ranges[i * 2], self.ranges[i * 2 + 1]);
            ensure!(
                codec <= 1 && (codec == 0 || (lo <= hi && (hi - lo).is_finite())),
                "invalid RADX encoding or range"
            );
        }
        ensure!(sh == 0 || self.ranges[6] > 0.0, "invalid sh1 maximum");
        Ok(())
    }
}

fn midpoint(a: f32, b: f32) -> f32 {
    let sum = a + b;
    if sum.is_finite() {
        sum * 0.5
    } else {
        a * 0.5 + b * 0.5
    }
}

// PackFiniteCenterHalf: exact halfway cases round away from zero, including subnormals.
fn packed_center(x: f32) -> f32 {
    let bits = x.to_bits();
    let m = bits & 0x7fff_ffff;
    let code = if m >= 0x3880_0000 {
        (m - 0x3800_0000 + 0x1000) >> 13
    } else if m < 0x3300_0000 {
        0
    } else {
        let shift = 126 - (m >> 23);
        (((m & 0x7fffff) | 0x800000) + (1 << (shift - 1))) >> shift
    };
    f16::from_bits((((bits >> 16) & 0x8000) | code) as u16).to_f32()
}

fn half_at(data: &[u8], i: usize) -> f32 {
    f16::from_le_bytes([data[2 * i], data[2 * i + 1]]).to_f32()
}

// Mirror RadScalePacking, including its f32 constants and double-precision
// intermediate. Bounds use the scales after re-quantization into the GPU pool.
fn pack_scale(log: f64) -> usize {
    (((log + 12.0) * f64::from(254.0f32 / 21.0)) + 1.0)
        .round_ties_even()
        .clamp(1.0, 255.0) as usize
}
fn exp(x: f32) -> f32 {
    f64::from(x).exp() as f32
}
fn unpack_scale(i: usize) -> f32 {
    if i == 0 {
        0.0
    } else {
        exp(-12.0 + (i - 1) as f32 * (21.0 / 254.0))
    }
}
fn std_dev(a: f32) -> f32 {
    let density = |v: f32| if v <= 1.0 { v } else { 4.0 * v - 3.0 };
    let d = density(a).clamp(0.0, 5.0);
    let compact = if d <= 1.0 { 0.5 * d } else { (d + 3.0) / 8.0 };
    let quantized = (compact * 255.0).round_ties_even();
    let rendered = density(quantized / 255.0 * 2.0);
    (f64::from(2.0 * std::f32::consts::SQRT_2)
        + f64::from(0.7_f32) * f64::from((rendered - 1.0).max(0.0))) as f32
}

#[derive(Debug)]
struct Entry {
    offset: u64,
    bytes: u32,
    lengths: [u32; 10],
    origin: [f32; 3],
}

pub(crate) struct Builder {
    coordinates: Coordinates,
    profile: Option<Profile>,
    entries: Vec<Entry>,
    min: [f32; 3],
    max: [f32; 3],
}

impl Builder {
    pub(crate) fn new(coordinates: Coordinates) -> Self {
        Self {
            coordinates,
            profile: None,
            entries: Vec::new(),
            min: [f32::INFINITY; 3],
            max: [f32::NEG_INFINITY; 3],
        }
    }
    pub(crate) fn chunk(
        &mut self,
        props: &[Value],
        offset: u64,
        bytes: u32,
        n: usize,
        sh: u8,
        geometry: &[Vec<u8>; 3],
    ) -> Result<()> {
        let p = Profile::parse(props, sh)?;
        ensure!(
            self.profile.get_or_insert(p.clone()) == &p,
            "Unity encoding profile changed"
        );
        let mut lengths = [0; 10];
        for (i, v) in props.iter().enumerate() {
            let j = if i >= props.len() - 2 {
                10 + i - props.len()
            } else {
                i
            };
            lengths[j] = u32::try_from(v["bytes"].as_u64().context("invalid length")?)?;
        }
        let [centers, alpha, scales] = geometry;
        let signs = self.coordinates.signs();
        let center = |axis: usize, i: usize| {
            f32::from_le_bytes(std::array::from_fn(|b| centers[(3 * b + axis) * n + i]))
                * signs[axis]
        };
        let mut origin = [0.; 3];
        for (c, v) in origin.iter_mut().enumerate() {
            let mut lo = center(c, 0);
            let mut hi = lo;
            for i in 0..n {
                let x = center(c, i);
                ensure!(x.is_finite(), "invalid center at node {i}");
                if lo >= x {
                    lo = x;
                }
                if hi <= x {
                    hi = x;
                }
            }
            *v = midpoint(lo, hi);
        }
        let mut scale_table = [0.0; 256];
        let step = (p.ranges[5] - p.ranges[4]) / 254.0;
        for (i, v) in scale_table.iter_mut().enumerate().skip(1) {
            *v = if p.codecs[2] == 1 {
                let x = exp(p.ranges[4] + (i - 1) as f32 * step);
                if x < exp(-30.0) {
                    0.0
                } else if !x.is_finite() {
                    x
                } else {
                    unpack_scale(pack_scale(f64::from(x).ln()))
                }
            } else {
                unpack_scale(i)
            };
        }
        for i in 0..n {
            let a = if p.codecs[0] == 0 {
                half_at(alpha, i)
            } else {
                (f32::from(alpha[i]) / 255.) * (p.ranges[1] - p.ranges[0]) + p.ranges[0]
            };
            ensure!(a.is_finite(), "invalid alpha at node {i}");
            let mut largest = 0.0f32;
            for c in 0..3 {
                let j = c * n + i;
                let code = if p.codecs[2] == 1 {
                    scales[j] as usize
                } else {
                    let log = half_at(scales, j);
                    ensure!(log.is_finite(), "invalid log scale at node {i}");
                    if log < -30.0 {
                        0
                    } else {
                        pack_scale(log.into())
                    }
                };
                ensure!(scale_table[code].is_finite(), "invalid scale at node {i}");
                largest = largest.max(scale_table[code]);
            }
            let radius = std_dev(a) * largest;
            for c in 0..3 {
                let delta = center(c, i) - origin[c];
                ensure!(
                    delta.abs() <= 65504.0,
                    "center outside FP16 range at node {i}"
                );
                let rendered = origin[c] + packed_center(delta);
                let (lo, hi) = (rendered - radius, rendered + radius);
                ensure!(
                    lo.is_finite() && hi.is_finite(),
                    "non-finite bounds at node {i}"
                );
                self.min[c] = self.min[c].min(lo);
                self.max[c] = self.max[c].max(hi);
            }
        }
        self.entries.push(Entry {
            offset,
            bytes,
            lengths,
            origin,
        });
        Ok(())
    }

    pub(crate) fn finish(self, dest: &Path, v: &Validation, full: bool) -> Result<IndexValidation> {
        let profile = self.profile.context("empty index")?;
        let sh = u8::from(profile.ranges[6] > 0.0);
        let mut data = Vec::with_capacity(HEADER + self.entries.len() * STRIDE + 32);
        data.extend(b"RADX");
        data.extend(1u16.to_le_bytes());
        data.extend((HEADER as u16).to_le_bytes());
        data.extend((BOUNDS | LEAVES | if full { SOURCE_HASH } else { 0 }).to_le_bytes());
        data.extend([self.coordinates.wire(), sh]);
        data.extend(profile.codecs);
        data.extend([0; 3]);
        data.extend((CHUNK_SIZE as u32).to_le_bytes());
        data.extend((self.entries.len() as u32).to_le_bytes());
        data.extend(
            self.entries
                .iter()
                .map(|e| e.bytes)
                .max()
                .context("missing entries")?
                .to_le_bytes(),
        );
        for n in [v.count, v.leaves, v.bytes, v.rad_header_bytes] {
            data.extend(n.to_le_bytes());
        }
        data.extend(digest_bytes(&v.rad_header_sha256)?);
        data.extend(if full {
            digest_bytes(&v.sha256)?
        } else {
            [0; 32]
        });
        for x in profile.ranges.into_iter().chain(self.min).chain(self.max) {
            data.extend(x.to_le_bytes());
        }
        data.extend((STRIDE as u32).to_le_bytes());
        data.extend([0; 16]);
        ensure!(data.len() == HEADER, "unexpected RADX header size");
        for e in self.entries {
            data.extend(e.offset.to_le_bytes());
            data.extend(e.bytes.to_le_bytes());
            for l in e.lengths {
                data.extend(l.to_le_bytes());
            }
            for x in e.origin {
                data.extend(x.to_le_bytes());
            }
        }
        let hash = Sha256::digest(&data);
        data.extend(hash);
        let mut f = File::create_new(dest)?;
        let middle = data.len() / 2;
        f.write_all(&data[..middle])?;
        crate::faults::checkpoint("index-partial");
        f.write_all(&data[middle..])?;
        f.sync_all()?;
        drop(f);
        let receipt = IndexValidation {
            index_bytes: data.len() as u64,
            index_sha256: format!("{:x}", Sha256::digest(&data)),
            source_coordinates: self.coordinates,
        };
        verify(dest, v, &receipt, full)?;
        Ok(receipt)
    }
}

fn digest_bytes(s: &str) -> Result<[u8; 32]> {
    ensure!(s.len() == 64 && s.is_ascii(), "invalid receipt SHA-256");
    let mut a = [0; 32];
    for (b, pair) in a.iter_mut().zip(s.as_bytes().chunks_exact(2)) {
        *b = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
    }
    Ok(a)
}

/// Decode bounded fixed-width records. Validation compares against a trusted RAD
/// receipt, so a self-consistent sidecar for another source is insufficient.
fn decode(data: &[u8], v: &Validation, coords: Coordinates, full: bool) -> Result<Vec<Entry>> {
    ensure!(
        (HEADER + STRIDE + 32..=MAX_INDEX_BYTES).contains(&data.len()),
        "invalid RADX size"
    );
    let (body, footer) = data.split_at(data.len() - 32);
    ensure!(
        Sha256::digest(body)[..] == *footer,
        "RADX self-digest mismatch"
    );
    let h = &body[..HEADER];
    let word = |i: usize| u32::from_le_bytes(h[i..i + 4].try_into().unwrap());
    let wide = |i: usize| u64::from_le_bytes(h[i..i + 8].try_into().unwrap());
    ensure!(
        &h[..4] == b"RADX"
            && h[4..6] == 1u16.to_le_bytes()
            && h[6..8] == (HEADER as u16).to_le_bytes()
            && word(188) == STRIDE as u32,
        "invalid RADX version or layout"
    );
    let flags = word(8);
    ensure!(
        flags & !LEAVES == (BOUNDS | if full { SOURCE_HASH } else { 0 })
            && h[17..20] == [0; 3]
            && h[192..] == [0; 16],
        "invalid RADX flags or reserved bytes"
    );
    ensure!(
        h[12] == coords.wire() && word(20) == CHUNK_SIZE as u32,
        "invalid coordinate system or chunk size"
    );
    let count = wide(32);
    let chunks = word(24) as usize;
    ensure!(
        (1..=MAX_NODES).contains(&count)
            && count == v.count
            && wide(40) == if flags & LEAVES != 0 { v.leaves } else { 0 }
            && v.leaves <= count
            && count.div_ceil(CHUNK_SIZE) == chunks as u64
            && body.len() == HEADER + chunks * STRIDE,
        "RADX counts mismatch"
    );
    ensure!(
        wide(48) == v.bytes
            && wide(56) == v.rad_header_bytes
            && (16..=16 * 1024 * 1024 + 8).contains(&wide(56))
            && wide(56) % 8 == 0
            && h[64..96] == digest_bytes(&v.rad_header_sha256)?
            && h[96..128]
                == if full {
                    digest_bytes(&v.sha256)?
                } else {
                    [0; 32]
                },
        "RADX source identity mismatch"
    );
    let sh = h[13];
    Profile {
        codecs: h[14..17].try_into()?,
        ranges: std::array::from_fn(|i| f32::from_bits(word(128 + 4 * i))),
    }
    .validate(sh)?;
    for c in 0..3 {
        let (lo, hi) = (
            f32::from_bits(word(164 + 4 * c)),
            f32::from_bits(word(176 + 4 * c)),
        );
        ensure!(
            lo.is_finite() && hi.is_finite() && lo <= hi,
            "invalid global bounds"
        );
    }
    let max_bytes = word(28);
    ensure!(
        (1..=16 * 1024 * 1024).contains(&max_bytes),
        "invalid maximum payload"
    );
    let mut entries = Vec::with_capacity(chunks);
    let mut end = wide(56);
    let mut peak = 0;
    for r in body[HEADER..].chunks_exact(STRIDE) {
        let offset = u64::from_le_bytes(r[..8].try_into()?);
        let bytes = u32::from_le_bytes(r[8..12].try_into()?);
        let lengths = std::array::from_fn(|i| {
            u32::from_le_bytes(r[12 + i * 4..16 + i * 4].try_into().unwrap())
        });
        let origin = std::array::from_fn(|i| {
            f32::from_le_bytes(r[52 + i * 4..56 + i * 4].try_into().unwrap())
        });
        ensure!(
            origin.iter().all(|x| x.is_finite()),
            "non-finite page origin"
        );
        ensure!(
            offset % 8 == 0
                && offset
                    .checked_sub(end)
                    .is_some_and(|gap| (24..=65536 + 16).contains(&gap))
                && bytes > 0
                && bytes <= max_bytes
                && offset
                    .checked_add(u64::from(bytes))
                    .is_some_and(|n| n <= v.bytes),
            "invalid payload extent"
        );
        let mut total = 0u64;
        for (i, &len) in lengths.iter().enumerate() {
            let active = i < 5 + sh as usize || i >= 8;
            ensure!((len != 0) == active, "invalid property length for role {i}");
            total += (u64::from(len) + 7) & !7;
        }
        ensure!(total == u64::from(bytes), "RADX payload size mismatch");
        end = offset + total;
        peak = peak.max(bytes);
        entries.push(Entry {
            offset,
            bytes,
            lengths,
            origin,
        });
    }
    ensure!(
        end == v.bytes && peak == max_bytes,
        "RADX file extent or peak mismatch"
    );
    Ok(entries)
}

pub(crate) fn verify(
    path: &Path,
    source: &Validation,
    index: &IndexValidation,
    full: bool,
) -> Result<()> {
    storage::reject_links(path)?;
    let mut data = Vec::new();
    File::open(path)
        .with_context(|| format!("opening index {}", path.display()))?
        .take(MAX_INDEX_BYTES as u64 + 1)
        .read_to_end(&mut data)?;
    decode(&data, source, index.source_coordinates, full)?;
    ensure!(
        data.len() as u64 == index.index_bytes
            && digest_bytes(&index.index_sha256)?[..] == Sha256::digest(&data)[..],
        "published RADX differs from job receipt"
    );
    Ok(())
}

#[cfg(windows)]
fn file_id(path: &Path) -> Result<(u32, u64)> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
    };
    let f = File::open(path)?;
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
    // The handle remains live for the call. On success Windows initialized info.
    if unsafe { GetFileInformationByHandle(f.as_raw_handle(), info.as_mut_ptr()) } == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let info = unsafe { info.assume_init() };
    Ok((
        info.dwVolumeSerialNumber,
        (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    ))
}
#[cfg(unix)]
fn file_id(path: &Path) -> Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = fs::metadata(path)?;
    Ok((m.dev(), m.ino()))
}

pub(crate) fn standalone(args: &[std::ffi::OsString]) -> Result<()> {
    use std::path::PathBuf;
    let mut input = None;
    let mut output = None;
    let mut coords = None;
    let mut full = true;
    let mut force = false;
    let mut args = args.iter();
    let mut seen = std::collections::BTreeSet::new();
    while let Some(arg) = args.next() {
        let text = arg.to_str().context("invalid index option")?;
        let (key, inline) = text
            .split_once('=')
            .map_or((text, None), |(k, v)| (k, Some(v)));
        ensure!(seen.insert(key), "duplicate option {key}");
        let mut value = || -> Result<&std::ffi::OsStr> {
            match inline {
                Some(v) => Ok(v.as_ref()),
                None => Ok(args.next().context("missing option value")?.as_os_str()),
            }
        };
        match key {
            "--rad" => input = Some(PathBuf::from(value()?)),
            "--out" => output = Some(PathBuf::from(value()?)),
            "--coords" => coords = Some(value()?.to_str().context("invalid coordinates")?.parse()?),
            "--skip-full-sha256" if inline.is_none() => full = false,
            "--force" if inline.is_none() => force = true,
            _ => bail!("unknown index option {text}"),
        }
    }
    let path = input.context("index requires --rad <file.rad>")?;
    let coords = coords.context("index requires --coords")?;
    let out = output.unwrap_or_else(|| path.with_extension("radindex"));
    storage::reject_links(&path)?;
    let dest = crate::job::absolute_new(&out)?;
    ensure!(path.is_file(), "missing source RAD: {}", path.display());
    let check = || -> Result<()> {
        storage::reject_links(&dest)?;
        if dest.try_exists()? {
            ensure!(
                file_id(&dest)? != file_id(&path)?,
                "index output aliases source RAD"
            );
            ensure!(
                force && dest.is_file(),
                "refusing to overwrite existing index without --force"
            );
        }
        Ok(())
    };
    check()?;
    let temporary = dest.with_file_name(format!(
        ".spark-index-{}-{}.partial",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ));
    let (v, index) = crate::validate::file_with_index(&path, &temporary, coords, full)?;
    let publish = (|| -> Result<()> {
        check()?;
        if force {
            storage::atomic_replace(&temporary, &dest)
        } else {
            storage::commit_new(&temporary, &dest)
        }
    })();
    if temporary.try_exists()? {
        fs::remove_file(&temporary)?;
    }
    publish?;
    verify(&dest, &v, &index, full)?;
    println!(
        "{}",
        serde_json::to_string_pretty(
            &serde_json::json!({"output":out,"validation":v,"index_validation":index,"has_source_file_sha256":full})
        )?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unity_coordinate_ids_origin_and_half_rounding() {
        for (i, name) in ["ldb", "rdb", "lub", "rub", "ldf", "rdf", "luf", "ruf"]
            .into_iter()
            .enumerate()
        {
            let c = name.parse::<Coordinates>().unwrap();
            assert_eq!(c.wire(), i as u8 + 1);
            assert_eq!(
                c.signs(),
                std::array::from_fn(
                    |j| if b"LDB"[j] == name.to_ascii_uppercase().as_bytes()[j] {
                        -1.0
                    } else {
                        1.0
                    }
                )
            );
        }
        assert!("unspecified".parse::<Coordinates>().is_err());
        assert_eq!(midpoint(2e38, 2e38), 2e38);
        assert_eq!(midpoint(-2e38, 2e38), 0.);
        assert_eq!(midpoint(-0.1, 1.0).to_bits(), 0.45f32.to_bits());
        // Exercise every halfway case between adjacent finite positive half codes.
        for bits in 0..0x7bff {
            let a = f16::from_bits(bits).to_f32();
            let b = f16::from_bits(bits + 1).to_f32();
            assert_eq!(packed_center((a + b) * 0.5), b);
            assert_eq!(packed_center(-(a + b) * 0.5), -b);
        }
        assert_eq!(packed_center(-0.0).to_bits(), (-0.0f32).to_bits());
    }

    fn properties() -> Vec<Value> {
        vec![
            json!({"property":"center","encoding":"f32_lebytes","bytes":3}),
            json!({"property":"alpha","encoding":"f16","bytes":4}),
            json!({"property":"rgb","encoding":"r8_delta","min":0,"max":1,"bytes":5}),
            json!({"property":"scales","encoding":"ln_0r8","min":-12,"max":9,"bytes":6}),
            json!({"property":"orientation","encoding":"oct88r8","bytes":7}),
            json!({"property":"sh1","encoding":"s8","min":-1,"max":1,"bytes":8}),
            json!({"property":"child_count","encoding":"u16","bytes":2}),
            json!({"property":"child_start","encoding":"u32","bytes":1}),
        ]
    }
    #[test]
    fn unity_allowlist_and_range_checks() {
        for (index, key, value) in [
            (0, "encoding", json!("f32")),
            (2, "encoding", json!("r8")),
            (5, "encoding", json!("s8_delta")),
            (5, "min", json!(-2)),
            (5, "max", json!(0)),
            (3, "min", json!(11)),
            (2, "max", json!(1e99)),
            (2, "min", Value::Null),
        ] {
            let mut props = properties();
            props[index][key] = value;
            assert!(Profile::parse(&props, 1).is_err());
        }
    }
    #[test]
    fn radx_roundtrip_and_damaged_records() -> Result<()> {
        for sh in [0, 1] {
            let mut props = properties();
            if sh == 0 {
                props.remove(5);
            }
            let mut idx = Builder::new(Coordinates::Rdf);
            let center: Vec<u8> = (0..4)
                .flat_map(|b| [1.0f32, 3., 4., 8., 10., 12.].map(|x| x.to_le_bytes()[b]))
                .collect();
            let geometry = [center, vec![0, 0x3c, 0, 0x3c], vec![0; 6]];
            let bytes = 8 * props.len() as u32;
            idx.chunk(&props, 40, bytes, 2, sh, &geometry)?;
            assert_eq!(idx.min, [1., -8., 10.]);
            assert_eq!(idx.max, [3., -4., 12.]);
            let v = Validation {
                count: 2,
                leaves: 1,
                bytes: 40 + bytes as u64,
                sha256: "ab".repeat(32),
                rad_header_bytes: 16,
                rad_header_sha256: "cd".repeat(32),
            };
            let path =
                std::env::temp_dir().join(format!("radx-{}-{sh}.radindex", std::process::id()));
            let full = sh == 1;
            let receipt = idx.finish(&path, &v, full)?;
            let data = fs::read(&path)?;
            fs::remove_file(path)?;
            assert_eq!(receipt.index_bytes, 304);
            assert_eq!(&data[0..8], b"RADX\x01\x00\xd0\x00");
            assert_eq!(&data[12..17], &[6, sh, 0, 1, 1]);
            assert_eq!(data[96..128], if full { [0xab; 32] } else { [0; 32] });
            let entries = decode(&data, &v, Coordinates::Rdf, full)?;
            assert_eq!(entries[0].origin, [2., -6., 11.]);
            assert_eq!(
                entries[0].lengths,
                [3, 4, 5, 6, 7, 8 * sh as u32, 0, 0, 2, 1]
            );
            assert!(decode(&data, &v, Coordinates::Rub, full).is_err());
            let mut damaged = data.clone();
            damaged[303] ^= 1;
            assert!(decode(&damaged, &v, Coordinates::Rdf, full).is_err());
            for i in [
                0, 4, 6, 8, 12, 13, 14, 17, 20, 24, 28, 32, 40, 48, 56, 64, 188, 192, 208, 216,
                220, 244,
            ] {
                let mut damaged = data.clone();
                damaged[i] = 0xff;
                let h = Sha256::digest(&damaged[..272]);
                damaged[272..].copy_from_slice(&h);
                assert!(
                    decode(&damaged, &v, Coordinates::Rdf, full).is_err(),
                    "offset {i}"
                );
            }
        }
        Ok(())
    }
}
