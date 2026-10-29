"""Resume a diagnosed, interrupted capacity job without counting it as a fresh timing run.

The caller must inspect the original failure first and supply its reason. The
native converter verifies all checkpoints; completed payloads are compared again
after success. Original logs, inputs, manifests and campaign errors are retained.
"""
import argparse
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify import conditions, now, run, save, sha256


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--recovery", required=True, type=Path)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args()
    work = args.work.resolve()
    candidate = args.candidate.resolve()
    recovery = args.recovery.resolve()
    intent = json.loads((work / "intent.json").read_text())
    assert intent["mode"] == "candidate", "Interrupted matched measurements must not be resumed into timing results"
    assert sha256(candidate) == intent["candidate_sha256"], "Candidate identity changed"
    job = work / "01-candidate" / "job"
    manifest_path = job / "manifest.json"
    before = json.loads(manifest_path.read_text())
    assert not before["complete"], "Job already completed"
    assert before["source"]["sha256"] == intent["source_sha256"]
    recovery.mkdir(parents=False, exist_ok=False)
    save(recovery / "before-manifest.json", before)
    old_status = json.loads((work / "status.json").read_text())
    save(recovery / "start.json", {"at": now(), "reason": args.reason, "intent": intent,
        "original_status": old_status, "manifest_sha256": sha256(manifest_path), "conditions": conditions(),
        "classification": "Interrupted-and-resumed capacity evidence; not an uninterrupted end-to-end timing"})
    conversion = run([str(candidate), "--resume", f"--job-dir={job}",
                      f"--memory-gib={intent['memory_gib']}", f"--workers={intent['workers']}"],
                     recovery, recovery / "status.json", "resume-convert")
    after = json.loads(manifest_path.read_text())
    assert after["complete"] and after["source"] == before["source"] and after["producer"] == before["producer"]
    assert after["canonical"] == before["canonical"]
    completed_buckets = set(before["subtrees"])
    before_buckets = {str(bucket["id"]): bucket for bucket in before["buckets"]}
    after_buckets = {str(bucket["id"]): bucket for bucket in after["buckets"]}
    for bucket in completed_buckets:
        assert after_buckets[bucket] == before_buckets[bucket], f"Completed partition {bucket} changed"
    for bucket, payload in before["subtrees"].items():
        assert after["subtrees"][bucket] == payload, f"Completed subtree {bucket} changed"
    assert after["chunks"][:len(before["chunks"])] == before["chunks"]
    validation = run([str(candidate), "--validate-rad", after["output"]],
                     recovery, recovery / "status.json", "validate")
    verified = json.loads((recovery / "validate.stdout.log").read_text())
    result = {"at": now(), "complete": True, "classification": "Interrupted-and-resumed synthetic capacity run",
              "reason": args.reason, "candidate_sha256": intent["candidate_sha256"],
              "source_sha256": intent["source_sha256"], "unchanged_committed_subtrees": len(before["subtrees"]),
              "unchanged_committed_chunks": len(before["chunks"]), "resume_convert": conversion,
              "independent_validation": validation, "rad": verified,
              "timing_scope": "Resume process and independent validation only; excludes interrupted attempt and downtime",
              "conditions_after": conditions(), "unity_import_and_render": "pending separate verification"}
    save(recovery / "complete.json", result)
    save(work / "recovery-complete.json", result)
    save(recovery / "status.json", {"at": now(), "phase": "complete"})


if __name__ == "__main__":
    main()
