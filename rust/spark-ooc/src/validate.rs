//! Independent bounded validation of the published embedded RAD contract.
use crate::rad_index::{Builder, Coordinates, IndexValidation};
use crate::rad_stream::{CHUNK_SIZE, MAX_NODES};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use spark_lib::{
    decoder::{ChunkReceiver, SplatInit, SplatReceiver},
    rad::{RadDecoder, RAD_CHUNK_MAGIC, RAD_MAGIC},
};
use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Validation {
    pub count: u64,
    pub leaves: u64,
    pub bytes: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sha256: String,
    pub rad_header_sha256: String,
    pub rad_header_bytes: u64,
}
fn number(v: &Value, key: &str) -> Result<u64> {
    v[key]
        .as_u64()
        .with_context(|| format!("invalid RAD {key}"))
}
fn align(n: usize) -> usize {
    (n + 7) & !7
}

#[derive(Default)]
struct Receiver {
    counts: Vec<u16>,
    starts: Vec<usize>,
    invalid: bool,
}
impl Receiver {
    fn finite(&mut self, values: &[f32]) {
        self.invalid |= values.iter().any(|v| !v.is_finite());
    }
}
impl SplatReceiver for Receiver {
    fn set_batch(&mut self, _: usize, _: usize, _: &spark_lib::decoder::SplatProps) {
        unreachable!("RAD delivers properties");
    }
    fn init_splats(&mut self, init: &SplatInit) -> Result<()> {
        ensure!(
            init.num_splats <= CHUNK_SIZE as usize && init.lod_tree,
            "invalid bounded chunk"
        );
        self.counts.resize(init.num_splats, 0);
        self.starts.resize(init.num_splats, 0);
        Ok(())
    }
    fn set_center(&mut self, _: usize, _: usize, values: &[f32]) {
        self.finite(values);
    }
    fn set_opacity(&mut self, _: usize, _: usize, values: &[f32]) {
        self.finite(values);
        self.invalid |= values.iter().any(|v| *v < 0.0 || *v > 2.0);
    }
    fn set_rgb(&mut self, _: usize, _: usize, values: &[f32]) {
        self.finite(values);
    }
    fn set_rgba(&mut self, _: usize, _: usize, values: &[f32]) {
        self.finite(values);
    }
    fn set_scale(&mut self, _: usize, _: usize, values: &[f32]) {
        self.finite(values);
        self.invalid |= values.iter().any(|v| *v < 0.0);
    }
    fn set_quat(&mut self, _: usize, _: usize, values: &[f32]) {
        self.finite(values);
    }
    fn set_sh1(&mut self, _: usize, _: usize, values: &[f32]) {
        self.finite(values);
    }
    fn set_child_count(&mut self, _: usize, _: usize, values: &[u16]) {
        self.counts.copy_from_slice(values);
    }
    fn set_child_start(&mut self, _: usize, _: usize, values: &[usize]) {
        self.starts.copy_from_slice(values);
    }
}

/// A 1-bit incoming-edge map is at most 256 MiB at the consumer's absolute
/// node limit. Forward-only edges, unique parents, and N-1 covered nodes prove
/// full root connectivity, including detection of disconnected components.
pub fn file(path: &Path) -> Result<Validation> {
    scan(path, None, true)
}

pub(crate) fn file_with_index(
    path: &Path,
    dest: &Path,
    coords: Coordinates,
    full: bool,
) -> Result<(Validation, IndexValidation)> {
    let mut builder = Builder::new(coords);
    let validation = scan(path, Some(&mut builder), full)?;
    let index = builder.finish(dest, &validation, full)?;
    Ok((validation, index))
}

fn scan(path: &Path, mut builder: Option<&mut Builder>, full: bool) -> Result<Validation> {
    let file = File::open(path)?;
    let bytes = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(1024 * 1024, file);
    let mut hash = Sha256::new();
    let mut header = [0; 8];
    reader.read_exact(&mut header)?;
    hash.update(header);
    ensure!(
        u32::from_le_bytes(header[..4].try_into()?) == RAD_MAGIC,
        "invalid RAD magic"
    );
    let length = u32::from_le_bytes(header[4..].try_into()?) as usize;
    ensure!(
        length > 0 && length <= 16 * 1024 * 1024,
        "RAD metadata exceeds consumer limit"
    );
    let mut metadata = vec![0; align(length)];
    reader.read_exact(&mut metadata)?;
    hash.update(&metadata);
    let rad_header_sha256 = format!("{:x}", hash.clone().finalize());
    let rad_header_bytes = 8 + metadata.len() as u64;
    ensure!(
        metadata[length..].iter().all(|v| *v == 0),
        "nonzero metadata alignment padding"
    );
    let meta: Value = serde_json::from_slice(&metadata[..length])?;
    let count = number(&meta, "count")?;
    let sh = number(&meta, "maxSh")?;
    ensure!(
        count > 0
            && count <= MAX_NODES
            && sh <= 1
            && meta["version"] == 1
            && meta["type"] == "gsplat"
            && meta["lodTree"] == true
            && meta["chunkSize"] == CHUNK_SIZE,
        "unsupported RAD contract"
    );
    let chunks = meta["chunks"]
        .as_array()
        .context("missing embedded chunks")?;
    ensure!(
        chunks.len() as u64 == count.div_ceil(CHUNK_SIZE),
        "chunk count mismatch"
    );
    let mut seen = vec![0_u64; count.div_ceil(64) as usize];
    let mut edges = 0_u64;
    let mut leaves = 0_u64;
    let mut offset = 0_u64;
    let mut signature = None;
    let expected_names = if sh == 0 {
        vec![
            "center",
            "alpha",
            "rgb",
            "scales",
            "orientation",
            "child_count",
            "child_start",
        ]
    } else {
        vec![
            "center",
            "alpha",
            "rgb",
            "scales",
            "orientation",
            "sh1",
            "child_count",
            "child_start",
        ]
    };
    for (chunk_index, chunk) in chunks.iter().enumerate() {
        ensure!(
            number(chunk, "offset")? == offset && chunk.get("filename").is_none(),
            "non-contiguous or external RAD chunk"
        );
        let size = number(chunk, "bytes")?;
        ensure!(
            size > 16 && size <= 16 * 1024 * 1024 && size % 8 == 0,
            "invalid RAD chunk size"
        );
        let mut data = vec![0; size as usize];
        reader.read_exact(&mut data)?;
        if full {
            hash.update(&data);
        }
        ensure!(
            u32::from_le_bytes(data[..4].try_into()?) == RAD_CHUNK_MAGIC,
            "invalid chunk magic"
        );
        let length = u32::from_le_bytes(data[4..8].try_into()?) as usize;
        let payload = 16 + align(length);
        ensure!(
            length <= 65536 && payload <= data.len(),
            "invalid chunk metadata length"
        );
        ensure!(
            data[8 + length..8 + align(length)].iter().all(|v| *v == 0),
            "invalid chunk metadata padding"
        );
        let cm: Value = serde_json::from_slice(&data[8..8 + length])?;
        let base = chunk_index as u64 * CHUNK_SIZE;
        let n = (count - base).min(CHUNK_SIZE) as usize;
        ensure!(
            cm["version"] == 1
                && number(&cm, "base")? == base
                && number(&cm, "count")? == n as u64
                && cm["maxSh"] == sh
                && cm["lodTree"] == true
                && cm["splatEncoding"] == meta["splatEncoding"],
            "chunk profile or address mismatch"
        );
        ensure!(
            number(&cm, "payloadBytes")? == (data.len() - payload) as u64
                && u64::from_le_bytes(data[payload - 8..payload].try_into()?)
                    == (data.len() - payload) as u64,
            "payload length mismatch"
        );
        let props = cm["properties"]
            .as_array()
            .context("missing chunk properties")?;
        ensure!(
            props.len() == expected_names.len(),
            "invalid property count"
        );
        let mut property_offset = 0;
        let mut this_signature = Vec::new();
        let mut geometry: [Vec<u8>; 3] = Default::default();
        // Bound inflation before invoking the shared decoder, whose historical
        // entry point assumes well-formed property sizes.
        for (prop, &name) in props.iter().zip(&expected_names) {
            ensure!(
                prop["property"] == name
                    && number(prop, "offset")? == property_offset as u64
                    && prop["compression"] == "gz",
                "invalid property ordering or compression"
            );
            let encoding = prop["encoding"]
                .as_str()
                .context("missing property encoding")?;
            let width = match (name, encoding) {
                ("child_count", "u16") => 2,
                ("child_start", "u32") => 4,
                ("center", "f32" | "f32_lebytes") => 12,
                ("alpha", "f16") => 2,
                ("alpha", "r8") => 1,
                ("rgb", "f16") | ("scales", "ln_f16") => 6,
                ("rgb", "r8" | "r8_delta") | ("scales", "ln_0r8") | ("orientation", "oct88r8") => 3,
                ("sh1", "s8" | "s8_delta") => 9,
                _ => bail!("unsupported property codec {name}/{encoding}"),
            };
            let size = usize::try_from(number(prop, "bytes")?)?;
            ensure!(
                size > 0
                    && size <= data.len()
                    && property_offset + align(size) <= data.len() - payload,
                "property outside chunk"
            );
            let compressed = &data[payload + property_offset..payload + property_offset + size];
            let mut decoded = Vec::with_capacity(n * width + 1);
            let mut inflater = flate2::read::DeflateDecoder::new(compressed);
            (&mut inflater)
                .take((n * width + 1) as u64)
                .read_to_end(&mut decoded)?;
            ensure!(
                decoded.len() == n * width && inflater.total_in() == size as u64,
                "invalid bounded raw-DEFLATE payload"
            );
            ensure!(
                data[payload + property_offset + size..payload + property_offset + align(size)]
                    .iter()
                    .all(|v| *v == 0),
                "invalid property padding"
            );
            for key in ["min", "max"] {
                if let Some(value) = prop.get(key) {
                    ensure!(
                        value.as_f64().is_some_and(f64::is_finite),
                        "non-finite property range"
                    );
                }
            }
            this_signature.push(serde_json::json!([
                name,
                encoding,
                prop["min"],
                prop["max"]
            ]));
            if builder.is_some() {
                match name {
                    "center" => geometry[0] = decoded,
                    "alpha" => geometry[1] = decoded,
                    "scales" => geometry[2] = decoded,
                    _ => {}
                }
            }
            property_offset += align(size);
        }
        ensure!(
            property_offset == data.len() - payload,
            "unreferenced payload bytes"
        );
        if let Some(ref reference) = signature {
            ensure!(
                &this_signature == reference,
                "property profile varies across chunks"
            );
        } else {
            signature = Some(this_signature);
        }
        if let Some(index) = builder.as_deref_mut() {
            index
                .chunk(
                    props,
                    rad_header_bytes + offset + payload as u64,
                    (data.len() - payload) as u32,
                    n,
                    sh as u8,
                    &geometry,
                )
                .with_context(|| format!("Unity RAD index chunk {chunk_index}"))?;
        }
        let mut decoder = RadDecoder::new(Receiver::default());
        decoder.push(&data)?;
        decoder.finish()?;
        let receiver = decoder.into_splats();
        ensure!(!receiver.invalid, "invalid decoded attributes");
        for (i, (&children, &first)) in receiver.counts.iter().zip(&receiver.starts).enumerate() {
            if children == 0 {
                leaves += 1;
                continue;
            }
            let mut first = first as u64;
            let end = first
                .checked_add(children as u64)
                .context("child overflow")?;
            ensure!(
                first > base + i as u64 && end <= count,
                "backward edge, cycle, or invalid child address"
            );
            while first < end {
                let bits = (end - first).min(64 - first % 64);
                let mask = (u64::MAX >> (64 - bits)) << (first % 64);
                let word = &mut seen[(first / 64) as usize];
                ensure!(*word & mask == 0, "duplicate parent in RAD graph");
                *word |= mask;
                first += bits;
            }
            edges += children as u64;
        }
        offset += size;
    }
    ensure!(
        edges == count - 1,
        "disconnected RAD graph: {edges} edges for {count} nodes"
    );
    ensure!(
        number(&meta, "allChunkBytes")? == offset && 8 + metadata.len() as u64 + offset == bytes,
        "trailing or missing RAD bytes"
    );
    Ok(Validation {
        count,
        leaves,
        bytes,
        sha256: if full {
            format!("{:x}", hash.finalize())
        } else {
            String::new()
        },
        rad_header_sha256,
        rad_header_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rad_stream::RadStreamWriter;
    use glam::{Quat, Vec3A};
    use spark_lib::{
        gsplat::{Gsplat, GsplatArray},
        rad::RadChunkBuffers,
        rad_profile::GsplatProfileAccumulator,
        tsplat::TsplatArray,
    };

    #[test]
    fn graph_validation_rejects_disconnected_duplicate_and_backward_edges() -> Result<()> {
        for (case, children, expected) in [
            (0, vec![vec![1, 2], vec![], vec![]], None),
            (1, vec![vec![1], vec![], vec![]], Some("disconnected")),
            (
                2,
                vec![vec![1, 2], vec![2], vec![]],
                Some("duplicate parent"),
            ),
            (3, vec![vec![1], vec![], vec![1]], Some("backward edge")),
            (
                4,
                vec![vec![1, 2, 3], vec![], vec![]],
                Some("invalid child address"),
            ),
        ] {
            let path = std::env::temp_dir()
                .join(format!("spark-ooc-graph-{}-{case}.rad", std::process::id()));
            let mut nodes = GsplatArray::new_capacity(3, 0);
            for i in 0..3 {
                nodes.push_splat(
                    Gsplat::new(
                        Vec3A::splat(i as f32),
                        0.5,
                        Vec3A::ONE,
                        Vec3A::ONE,
                        Quat::IDENTITY,
                    ),
                    None,
                    None,
                    None,
                );
            }
            nodes.prepare_children();
            for (i, values) in children.iter().enumerate() {
                nodes.set_children(i, values);
            }
            let mut stats = GsplatProfileAccumulator::new(0)?;
            stats.add(&nodes)?;
            let profile = stats.finish()?;
            let chunk =
                profile
                    .encoder(nodes)
                    .encode_chunk_at(0, 3, 0, &mut RadChunkBuffers::default())?;
            let mut writer = RadStreamWriter::create(&path, 3, profile, "graph test".into())?;
            writer.append(&chunk)?;
            writer.finish()?;
            let result = file(&path);
            std::fs::remove_file(&path)?;
            if let Some(expected) = expected {
                assert!(format!("{:#}", result.unwrap_err()).contains(expected));
            } else {
                assert_eq!(result?.leaves, 2);
            }
        }
        Ok(())
    }
}
