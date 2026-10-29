"""Stream a real-data prefix or spatially separated synthetic copies.

Only XYZ is translated. All other original property bits are copied. The PLY
declares exactly --count records; conversion receipts report the retained count
after Spark normalization/filtering. Synthetic output is capacity evidence only.
Requires NumPy for bounded vectorized translation; the converter itself does not.
"""
import argparse
import hashlib
import json
import math
import os
import sys
from pathlib import Path
import numpy as np
sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify import save, sha256, now


def header(path):
    lines = []
    properties = []
    count = None
    with path.open("rb") as stream:
        while True:
            line = stream.readline(65537)
            lines.append(line)
            assert sum(map(len, lines)) <= 65536, "oversized PLY header"
            fields = line.decode("ascii").split()
            if fields[:2] == ["element", "vertex"]:
                count = int(fields[2])
            if fields[:1] == ["property"]:
                assert fields[1] in ["float", "float32"], "qualification helper accepts float-property Gaussian PLY"
                properties.append(fields[2])
            if fields == ["end_header"]:
                break
        assert lines[0] == b"ply\n" and b"format binary_little_endian 1.0\n" in lines
        return lines, properties, count, stream.tell()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--count", required=True, type=int)
    parser.add_argument("--synthetic", action="store_true")
    parser.add_argument("--source-sha256", required=True)
    args = parser.parse_args()
    assert args.count > 0 and not args.output.exists()
    assert sha256(args.source) == args.source_sha256.lower()
    lines, properties, count, offset = header(args.source)
    assert count > 0 and args.source.stat().st_size == offset + count * len(properties) * 4
    assert args.synthetic or args.count <= count, "prefix count exceeds real input"
    xyz = [properties.index(axis) for axis in ["x", "y", "z"]]
    width = len(properties); stride = width * 4; block_count = max(1, (8 * 1024**2) // stride)
    lower = np.full(3, np.inf); upper = np.full(3, -np.inf)
    if args.synthetic:
        with args.source.open("rb") as stream:
            stream.seek(offset)
            remaining = count
            while remaining:
                n = min(remaining, block_count)
                data = stream.read(n * stride); assert len(data) == n * stride
                points = np.frombuffer(data, dtype="<f4").reshape(n, width)[:, xyz]
                assert np.isfinite(points).all()
                lower = np.minimum(lower, points.min(axis=0)); upper = np.maximum(upper, points.max(axis=0))
                remaining -= n
    spacing = upper - lower + 10.0 if args.synthetic else np.zeros(3)
    copies = math.ceil(args.count / count)
    side = math.ceil(copies ** (1 / 3))
    temporary = args.output.with_name(args.output.name + ".partial")
    digest = hashlib.sha256(); translations = []; written = 0
    new_header = b"".join((f"element vertex {args.count}\n".encode() if line.startswith(b"element vertex ") else line) for line in lines)
    with temporary.open("xb") as out:
        out.write(new_header); digest.update(new_header)
        for copy in range(copies):
            delta = spacing * [copy % side, (copy // side) % side, copy // (side * side)]
            translations.append(delta.tolist())
            remaining = min(count, args.count - written)
            with args.source.open("rb") as inp:
                inp.seek(offset)
                while remaining:
                    n = min(remaining, block_count)
                    data = inp.read(n * stride); assert len(data) == n * stride
                    if copy:
                        values = np.frombuffer(data, dtype="<f4").reshape(n, width).copy()
                        for axis, column in enumerate(xyz):
                            values[:, column] = values[:, column].astype(np.float64) + delta[axis]
                        assert np.isfinite(values[:, xyz]).all()
                        data = values.tobytes()
                    out.write(data); digest.update(data); remaining -= n; written += n
        out.flush(); os.fsync(out.fileno())
    assert written == args.count
    os.rename(temporary, args.output)
    save(args.output.with_suffix(".construction.json"), {"at": now(), "source": str(args.source), "source_sha256": args.source_sha256,
         "output": str(args.output), "sha256": digest.hexdigest(), "input_count": args.count, "source_count": count,
         "synthetic": args.synthetic, "capacity_evidence_only": args.synthetic, "translations": translations,
         "non_xyz_properties_bit_preserved": True, "retained_count": "reported by the converter after Spark normalization/filtering"})


if __name__ == "__main__":
    main()
