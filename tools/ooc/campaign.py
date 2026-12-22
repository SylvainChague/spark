"""Run the finite Windows qualification sequence from an explicit JSON config.

Capacity runs and matched timing runs are sequential so they cannot compete
with each other. All logs, failed attempts, inputs and checkpoints are retained.
This supervises conversions only; Unity import and visual gates remain separate.
"""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time
sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify import now, save, sha256


def coord_args(item):
    # Older, pinned candidates did not accept this option.
    return ["--coords", item["coords"]] if "coords" in item else []


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    root = args.config.resolve().parent
    scripts = Path(__file__).resolve().parent
    candidate = Path(config["candidate"])
    assert sha256(candidate) == config["candidate_sha256"], "Candidate changed"
    assert sha256(Path(config["baseline"])) == config["baseline_sha256"], "Baseline changed"
    steps = []
    for item in config["real_inputs"]:
        if item.get("matched_only", False):
            continue
        steps.append((item["name"], [sys.executable, "-B", str(scripts / "qualify.py"),
            "--source", item["path"], "--source-sha256", item["sha256"],
            "--candidate", str(candidate), "--work", str(root / item["name"]),
            "--max-sh", str(item["max_sh"]), "--mode", "candidate", *coord_args(item)]))
    synthetic = config["synthetic"]
    synthetic_path = root / "synthetic-1b.ply"
    steps.append(("generate-synthetic-1b", [sys.executable, "-B", str(scripts / "make_input.py"),
        "--source", synthetic["source"], "--source-sha256", synthetic["source_sha256"],
        "--output", str(synthetic_path), "--synthetic", "--count", "1000000000"]))
    # Its SHA is resolved only after construction, never guessed beforehand.
    steps.append(("synthetic-1b", None))
    reference = config["real_inputs"][0]
    steps.append(("matched-226m", [sys.executable, "-B", str(scripts / "qualify.py"),
        "--source", reference["path"], "--source-sha256", reference["sha256"],
        "--candidate", str(candidate), "--baseline", config["baseline"],
        "--baseline-sha256", config["baseline_sha256"], "--work", str(root / "matched-226m"),
        "--max-sh", str(reference["max_sh"]), "--mode", "matched", *coord_args(reference)]))
    for name, command in steps:
        done = root / f"campaign-{name}.complete.json"
        if done.exists():
            continue
        if name == "matched-226m" and config.get("matched_gate"):
            gate = root / config["matched_gate"]
            assert gate.parent.resolve() == root, "Matched gate must be in the campaign directory"
            while not gate.exists():
                save(root / "campaign-status.json", {"at": now(), "phase": "awaiting-matched-readiness", "gate": str(gate)})
                time.sleep(10)
            readiness = json.loads(gate.read_text())
            assert readiness["ready"] is True and readiness["candidate_sha256"] == config["candidate_sha256"], "Matched gate identity differs"
        if command is None:
            receipt = json.loads(synthetic_path.with_suffix(".construction.json").read_text())
            assert receipt["synthetic"] and receipt["input_count"] == 1_000_000_000
            command = [sys.executable, "-B", str(scripts / "qualify.py"), "--source", str(synthetic_path),
                "--source-sha256", receipt["sha256"], "--candidate", str(candidate),
                "--work", str(root / name), "--max-sh", str(synthetic["max_sh"]), "--mode", "candidate", *coord_args(synthetic)]
        state = {"at": now(), "phase": name, "command": command}
        save(root / "campaign-status.json", state)
        try:
            with (root / f"campaign-{name}.stdout.log").open("xb") as out, (root / f"campaign-{name}.stderr.log").open("xb") as err:
                process = subprocess.Popen(command, cwd=root, stdin=subprocess.DEVNULL, stdout=out, stderr=err)
                state["pid"] = process.pid
                save(root / "campaign-status.json", state)
                if process.wait() != 0:
                    raise RuntimeError(f"{name} failed; retained logs and checkpoints must be inspected")
        except BaseException as error:
            save(root / "campaign-error.json", {"at": now(), "phase": name, "error": str(error)})
            raise
        save(done, {"at": now(), "phase": name, "command": command})
    save(root / "campaign-status.json", {"at": now(), "phase": "conversion-sequence-complete",
         "unity_import_and_visual_gates": "tracked separately; not established by conversion success"})


if __name__ == "__main__":
    main()
