"""Describe frozen baseline/candidate RGB captures; does not decide quality.

Images must already use the same camera, target size, renderer settings and
residency/selection budgets. Metrics do not establish visual equivalence or
prove complete page residency. Requires Pillow and NumPy.
"""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
from PIL import Image


def compare(left, right):
    with Image.open(left) as image:
        a = np.asarray(image.convert("RGB"), dtype=np.float64)
    with Image.open(right) as image:
        b = np.asarray(image.convert("RGB"), dtype=np.float64)
    assert a.shape == b.shape, "Capture dimensions differ"
    delta = np.abs(a - b)
    return {
        "baseline": left.name,
        "candidate": right.name,
        "baseline_sha256": hashlib.sha256(left.read_bytes()).hexdigest(),
        "candidate_sha256": hashlib.sha256(right.read_bytes()).hexdigest(),
        "width": a.shape[1],
        "height": a.shape[0],
        "mean_absolute_8bit": float(delta.mean()),
        "root_mean_square_8bit": float(np.sqrt(np.mean(delta * delta))),
        "max_absolute_8bit": int(delta.max()),
        "changed_pixel_fraction": float(np.any(delta > 0, axis=2).mean()),
        "pixel_fraction_any_channel_over_16": float(np.any(delta > 16, axis=2).mean()),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--captures", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = {
        "scope": "Full-frame RGB differences, including background; supporting evidence only",
        "views": {
            view: compare(args.captures / f"baseline-{view}.png", args.captures / f"candidate-{view}.png")
            for view in ["near", "overview", "boundary"]
        },
        "temporal_stability": {},
    }
    for variant in ["baseline", "candidate"]:
        second = args.captures / f"{variant}-boundary-stability.png"
        if second.exists():
            result["temporal_stability"][variant] = compare(args.captures / f"{variant}-boundary.png", second)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
