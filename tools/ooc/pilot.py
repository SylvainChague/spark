"""Small real-prefix release smoke before scheduling large measurements."""
from pathlib import Path
import subprocess
import sys
import time
sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify import save, sha256, now

root = Path(__file__).resolve().parent
source = Path(r"D:\3DGS\ChateaudOexVolDrone\Datasets\Chateau_dOex_v2_Tiles\campaigns\mrsc-sixteen-blend5m-sh1-20261028\MRSC-R2C5-R5C8-opacity-5m-SH1.ply")
candidate = root / "build-lod-ooc-703f602-900eb04a.exe"
work = root / "pilot"
work.mkdir(exist_ok=False)
started = time.perf_counter()
try:
    subprocess.run([sys.executable, "-B", str(root / "make_input.py"), "--source", str(source), "--output", str(work / "prefix.ply"),
                    "--count", "2000000", "--source-sha256", "59b80086eece9d1360e6118f61ab7827072eb7fa500e73be86bba72d1daf4e01"], check=True)
    command = [str(candidate), "--out-of-core", str(work / "prefix.ply"), f"--output={work / 'prefix.rad'}", f"--job-dir={work / 'job'}",
               "--memory-gib=32", "--workers=4", "--bucket-splats=500000", "--max-sh=1"]
    with (work / "convert.stdout.log").open("xb") as out, (work / "convert.stderr.log").open("xb") as err:
        subprocess.run(command, stdout=out, stderr=err, check=True)
    save(work / "complete.json", {"at": now(), "seconds_including_prefix_generation": time.perf_counter() - started,
         "candidate_sha256": sha256(candidate), "command": command, "unity_import": "pending"})
except BaseException as error:
    save(work / "error.json", {"at": now(), "error": str(error)})
    raise
