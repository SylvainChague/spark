"""Compare committed payloads across producer builds, ignoring provenance/timing.

Both jobs must have the same completed subtree set and global profile. The left
job may have fewer committed output chunks after an intentional interruption.
This comparison does not make an incomplete job a completed qualification run.
"""
import argparse
import hashlib
import json
from pathlib import Path


def snapshot(path):
    raw = path.read_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--left", required=True, type=Path)
    parser.add_argument("--right", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    left, left_hash = snapshot(args.left)
    right, right_hash = snapshot(args.right)
    for key in ["sha256", "input_count", "output_sh"]:
        assert left["source"][key] == right["source"][key], f"Source {key} differs"
    assert left["bucket_splats"] == right["bucket_splats"], "Partition setting differs"
    assert left["canonical"] == right["canonical"], "Canonical stored records differ"
    assert left["buckets"] == right["buckets"], "Partitions differ"
    assert left["subtrees"] and left["subtrees"] == right["subtrees"], "Committed subtrees differ"
    assert len(left["subtrees"]) == len(left["buckets"]), "Left hierarchy is incomplete"
    assert left["profile"] is not None and left["profile"] == right["profile"], "Global profile differs"
    count = len(left["chunks"])
    assert count > 0 and count <= len(right["chunks"]), "Right output has not reached the comparison boundary"
    assert left["chunks"] == right["chunks"][:count], "Committed output chunks differ"
    result = {"left_manifest": str(args.left), "right_manifest": str(args.right),
              "left_manifest_sha256": left_hash, "right_manifest_sha256": right_hash,
              "source_sha256": left["source"]["sha256"], "left_producer": left["producer"], "right_producer": right["producer"],
              "identical_subtrees": len(left["subtrees"]), "identical_committed_chunks": count,
              "identical_canonical_records": True, "identical_partitions": True, "identical_global_profile": True,
              "left_complete": left["complete"], "right_complete": right["complete"],
              "scope": "Committed payload parity only; independent full validation and consumer qualification remain separate"}
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
