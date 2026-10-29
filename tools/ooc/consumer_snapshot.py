"""Fingerprint the Unity consumer source and render settings without LFS filters.

Only source/configuration files are read. Model payloads, Library, build output
and user settings are excluded. This records existing dirt without changing it.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    project = args.project.resolve()
    package = project / "Packages/gsplat-unity-artanim"
    extensions = {".cs", ".shader", ".hlsl", ".compute", ".cginc", ".asmdef", ".json", ".asset", ".meta"}
    paths = [path for folder in [package / "Runtime", package / "Editor", project / "Assets/Settings"]
             for path in folder.rglob("*") if path.is_file() and path.suffix in extensions]
    paths += [project / "ProjectSettings" / name for name in ["GraphicsSettings.asset", "QualitySettings.asset", "ProjectVersion.txt"]]
    records = []
    aggregate = hashlib.sha256()
    for path in sorted(set(paths), key=lambda p: p.relative_to(project).as_posix()):
        relative = path.relative_to(project).as_posix()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        aggregate.update(f"{relative}\0{digest}\n".encode())
        records.append({"path": relative, "sha256": digest, "modified_utc": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()})
    def revision(folder):
        return subprocess.check_output(["git", "-C", str(folder), "rev-parse", "HEAD"], text=True).strip()
    result = {"at": datetime.now(timezone.utc).isoformat(), "project": str(project), "project_commit": revision(project),
              "package_commit": revision(package), "scope": "Runtime, Editor, Assets/Settings and selected ProjectSettings source/configuration; includes existing uncommitted files",
              "aggregate_sha256": aggregate.hexdigest(), "files": records}
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, indent=2)
        stream.write("\n")
    print(json.dumps({"files": len(records), "aggregate_sha256": result["aggregate_sha256"], "latest_modified_utc": max(r["modified_utc"] for r in records)}))


if __name__ == "__main__":
    main()
