use crate::{
    records::{Record, IO_BUFFER},
    storage::{require_space, Artifact, RecordWriter},
};
use anyhow::{bail, ensure, Context, Result};
use glam::{Quat, Vec3A};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use spark_lib::{
    decoder::{ChunkReceiver, SplatInit, SplatProps, SplatReceiver},
    gsplat::{Gsplat, GsplatSH1},
    ply::PlyDecoder,
};
use std::{
    collections::HashSet,
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SourceInfo {
    pub path: String,
    pub bytes: u64,
    pub input_count: u64,
    pub input_sh: usize,
    pub output_sh: usize,
    pub sha256: String,
}

pub fn probe(path: &Path, max_sh: Option<usize>) -> Result<SourceInfo> {
    ensure!(
        max_sh.is_none_or(|v| v <= 1),
        "out-of-core supports --max-sh=0 or 1"
    );
    let path = path.canonicalize().context("input PLY does not exist")?;
    let mut file = BufReader::new(File::open(&path)?);
    let bytes = file.get_ref().metadata()?.len();
    let mut header = String::new();
    let mut line = String::new();
    let mut count = None;
    let mut width = 0_u64;
    let mut properties = HashSet::new();
    let mut header_reader = (&mut file).take(65537);
    loop {
        line.clear();
        ensure!(
            header_reader.read_line(&mut line)? > 0,
            "truncated PLY header"
        );
        header.push_str(&line);
        ensure!(header.len() <= 65536, "PLY header exceeds 64 KiB");
        if line.trim() == "end_header" {
            break;
        }
        let fields: Vec<_> = line.split_whitespace().collect();
        match fields.as_slice() {
            ["element", "vertex", n] => {
                ensure!(count.is_none(), "duplicate PLY vertex element");
                count = Some(n.parse::<u64>()?);
            }
            ["element", ..] => bail!("out-of-core requires a standard vertex-only Gaussian PLY"),
            ["property", kind, name] => {
                ensure!(
                    count.is_some() && properties.insert((*name).to_string()),
                    "invalid or duplicate PLY property"
                );
                width += match *kind {
                    "float" | "float32" | "int" | "uint" | "int32" | "uint32" => 4,
                    "double" | "float64" => 8,
                    "short" | "ushort" | "int16" | "uint16" => 2,
                    "char" | "uchar" | "int8" | "uint8" => 1,
                    _ => bail!("unsupported PLY property type {kind}"),
                };
            }
            ["property", ..] => bail!("PLY list properties are unsupported"),
            _ => {}
        }
    }
    ensure!(
        header.starts_with("ply\n")
            && header
                .lines()
                .any(|v| v == "format binary_little_endian 1.0")
            && !header.contains('\r'),
        "out-of-core requires a standard binary_little_endian Gaussian PLY with LF header lines"
    );
    for property in [
        "x", "y", "z", "opacity", "f_dc_0", "f_dc_1", "f_dc_2", "scale_0", "scale_1", "scale_2",
        "rot_0", "rot_1", "rot_2", "rot_3",
    ] {
        ensure!(
            properties.contains(property),
            "missing Gaussian property {property}"
        );
    }
    let rest = properties
        .iter()
        .filter(|s| s.starts_with("f_rest_"))
        .count();
    let input_sh = match rest {
        0 => 0,
        9 => 1,
        24 => 2,
        45 => 3,
        _ => bail!("unsupported SH property count {rest}"),
    };
    for i in 0..rest {
        ensure!(
            properties.contains(&format!("f_rest_{i}")),
            "non-contiguous SH properties"
        );
    }
    let output_sh = max_sh.map_or(input_sh, |v| v.min(input_sh));
    ensure!(
        output_sh <= 1,
        "SH2/SH3 input requires explicit --max-sh=0 or --max-sh=1"
    );
    let input_count = count.context("missing PLY vertex count")?;
    ensure!(input_count > 0, "empty PLY input");
    let expected = input_count
        .checked_mul(width)
        .and_then(|v| v.checked_add(header.len() as u64))
        .context("PLY size overflow")?;
    ensure!(
        bytes == expected,
        "PLY byte length does not match its header: expected {expected}, found {bytes}"
    );
    Ok(SourceInfo {
        path: path.to_string_lossy().into_owned(),
        bytes,
        input_count,
        input_sh,
        output_sh,
        sha256: String::new(),
    })
}

struct SpoolReceiver {
    writer: Option<RecordWriter>,
    source: SourceInfo,
    next: usize,
}
impl SplatReceiver for SpoolReceiver {
    fn init_splats(&mut self, init: &SplatInit) -> Result<()> {
        ensure!(
            init.num_splats as u64 == self.source.input_count
                && init.max_sh_degree == self.source.input_sh
                && !init.lod_tree,
            "PLY decoder differs from preflight"
        );
        Ok(())
    }
    fn set_batch(&mut self, _: usize, _: usize, _: &SplatProps) {
        unreachable!("PLY uses fallible batch delivery")
    }
    fn try_set_batch(&mut self, base: usize, count: usize, batch: &SplatProps) -> Result<()> {
        ensure!(base == self.next, "non-sequential PLY batch");
        for i in 0..count {
            let splat = Gsplat::new(
                Vec3A::from_slice(&batch.center[i * 3..]),
                batch.opacity[i],
                Vec3A::from_slice(&batch.rgb[i * 3..]),
                Vec3A::from_slice(&batch.scale[i * 3..]),
                Quat::from_slice(&batch.quat[i * 4..]),
            );
            let mut sh1 = GsplatSH1::default();
            if self.source.output_sh == 1 {
                sh1.set_from_array(&batch.sh1[i * 9..i * 9 + 9]);
            }
            let record = Record {
                splat,
                sh1,
                source: (base + i) as u64,
                child_count: 0,
                child_start: 0,
            };
            record.validate(self.source.output_sh)?;
            if record.keep() {
                self.writer.as_mut().unwrap().push(&record)?;
            }
        }
        self.next += count;
        Ok(())
    }
    fn set_center(&mut self, _: usize, _: usize, _: &[f32]) {
        unreachable!()
    }
    fn set_opacity(&mut self, _: usize, _: usize, _: &[f32]) {
        unreachable!()
    }
    fn set_rgb(&mut self, _: usize, _: usize, _: &[f32]) {
        unreachable!()
    }
    fn set_rgba(&mut self, _: usize, _: usize, _: &[f32]) {
        unreachable!()
    }
    fn set_scale(&mut self, _: usize, _: usize, _: &[f32]) {
        unreachable!()
    }
    fn set_quat(&mut self, _: usize, _: usize, _: &[f32]) {
        unreachable!()
    }
}

pub fn ingest(root: &Path, source: &mut SourceInfo) -> Result<Artifact> {
    require_space(
        root,
        source
            .input_count
            .checked_mul(Record::size(source.output_sh) as u64)
            .context("spool size overflow")?,
    )?;
    let receiver = SpoolReceiver {
        writer: Some(RecordWriter::create(
            root,
            "canonical.records",
            source.output_sh,
        )?),
        source: source.clone(),
        next: 0,
    };
    let mut decoder = PlyDecoder::new(receiver);
    let mut input = File::open(&source.path)?;
    let before = input.metadata()?;
    let mut buffer = vec![0; IO_BUFFER];
    let mut hash = Sha256::new();
    let mut read = 0_u64;
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
        decoder.push(&buffer[..n])?;
        read += n as u64;
    }
    decoder.finish()?;
    let after = input.metadata()?;
    ensure!(
        read == source.bytes
            && before.len() == after.len()
            && before.modified()? == after.modified()?,
        "input changed during ingestion"
    );
    let artifact = decoder.into_splats().writer.take().unwrap().finish()?;
    ensure!(artifact.count > 0, "input contains no retained splats");
    source.sha256 = format!("{:x}", hash.finalize());
    Ok(artifact)
}
