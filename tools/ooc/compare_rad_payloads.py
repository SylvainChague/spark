"""Compare embedded RAD metadata and encoded chunks, excluding only the comment.

Stock build-lod writes timings and provenance into that comment, so whole-file
hashes alone cannot establish repeatability. This streams at most 8 MiB of
payload at once and bounds metadata at the consumer's 16 MiB limit. It compares
encoded bytes; it does not replace the independent full RAD/graph validator.
Run it only on completed files, outside timed qualification measurements.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import struct


METADATA_LIMIT = 16 * 1024**2
BUFFER_BYTES = 8 * 1024**2


def integer(value, label, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f"Invalid {label}")
    return value


def read_exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise ValueError("Truncated RAD file")
    return data


def fingerprint(path):
    path = Path(path).resolve()
    whole = hashlib.sha256()
    payload = hashlib.sha256()
    with path.open("rb") as stream:
        before = os.fstat(stream.fileno())
        header = read_exact(stream, 8)
        if header[:4] != b"RAD0":
            raise ValueError("Invalid RAD magic")
        length = struct.unpack("<I", header[4:])[0]
        if not 0 < length <= METADATA_LIMIT:
            raise ValueError("RAD metadata exceeds consumer limit")
        raw = read_exact(stream, length)
        padding = read_exact(stream, (-length) % 8)
        if any(padding):
            raise ValueError("Nonzero RAD alignment padding")
        meta = json.loads(raw)
        if not isinstance(meta, dict) or meta.get("version") != 1 or meta.get("type") != "gsplat":
            raise ValueError("Unsupported RAD metadata")
        count = integer(meta.get("count"), "node count", 1)
        chunks = meta.get("chunks")
        if not isinstance(chunks, list) or not chunks:
            raise ValueError("Missing RAD chunks")
        offset = 0
        for chunk in chunks:
            if not isinstance(chunk, dict) or chunk.get("filename") is not None:
                raise ValueError("Expected embedded RAD chunks")
            if integer(chunk.get("offset"), "chunk offset") != offset:
                raise ValueError("RAD chunk ranges are not contiguous")
            offset += integer(chunk.get("bytes"), "chunk size", 8)
        if integer(meta.get("allChunkBytes"), "payload size") != offset:
            raise ValueError("RAD payload size differs from chunk ranges")
        payload_start = 8 + length + len(padding)
        if before.st_size != payload_start + offset:
            raise ValueError("Truncated RAD payload or unexpected trailing bytes")
        for data in (header, raw, padding):
            whole.update(data)
        remaining = offset
        while remaining:
            data = read_exact(stream, min(remaining, BUFFER_BYTES))
            whole.update(data)
            payload.update(data)
            remaining -= len(data)
        after = os.fstat(stream.fileno())
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError("RAD changed during comparison")
    meta.pop("comment", None)
    normalized = json.dumps(meta, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return {"path": str(path), "bytes": before.st_size, "nodes": count, "chunks": len(chunks),
            "sha256": whole.hexdigest(), "payload_bytes": offset, "payload_sha256": payload.hexdigest(),
            "metadata_without_comment_sha256": hashlib.sha256(normalized).hexdigest()}


def compare(left, right):
    left = fingerprint(left)
    right = fingerprint(right)
    metadata_equal = left["metadata_without_comment_sha256"] == right["metadata_without_comment_sha256"]
    payload_equal = left["payload_sha256"] == right["payload_sha256"]
    return {"at": datetime.now(timezone.utc).isoformat(), "left": left, "right": right,
            "metadata_without_comment_equal": metadata_equal, "encoded_payload_equal": payload_equal,
            "equal": metadata_equal and payload_equal, "excluded_metadata_fields": ["comment"],
            "scope": "Metadata and complete encoded payload parity; requires separate full RAD/graph validation"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--left", required=True, type=Path)
    parser.add_argument("--right", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError("Comparison receipt already exists")
    result = compare(args.left, args.right)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")
    print(json.dumps(result, indent=2))
    if not result["equal"]:
        raise SystemExit("RAD profile, structure or encoded payload differs")


if __name__ == "__main__":
    main()
