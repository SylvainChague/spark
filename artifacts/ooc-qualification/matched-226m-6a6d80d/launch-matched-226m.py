import hashlib, json, subprocess, sys
from pathlib import Path
from datetime import datetime, timezone
root = Path(r"E:\SparkOocQualification\20261029-6a6d80d")
candidate = root / "build-lod-ooc-6a6d80d.exe"
expected = "892145c51e656b672749e8b342c4881451a7e4cfec6856bb6bcca92f460baa35"
ready = json.loads((root / "matched-ready.json").read_text())
assert ready["ready"] is True and ready["candidate_sha256"] == expected
assert ready["real824_unity_complete"] and ready["synthetic_unity_complete"]
with candidate.open("rb") as stream:
    digest = hashlib.sha256()
    for block in iter(lambda: stream.read(8 * 1024**2), b""): digest.update(block)
assert digest.hexdigest() == expected, "Candidate changed"
assert not (root / "matched-226m").exists(), "Matched work directory already exists"
command = [sys.executable, "-B", str(root / "tools-matched-final" / "qualify.py"), "--source", r"D:\3DGS\ChateaudOexVolDrone\Datasets\Chateau_dOex_v2_Tiles\campaigns\mrsc-sixteen-blend5m-sh1-20261028\MRSC-R2C5-R5C8-opacity-5m-SH1.ply", "--source-sha256", "59b80086eece9d1360e6118f61ab7827072eb7fa500e73be86bba72d1daf4e01", "--candidate", str(candidate), "--baseline", r"C:\Tools\build-lod.exe", "--baseline-sha256", "8295710a3bdd333de332650c91e56eb60050e09b9640882a8fd08cd07ae37ff5", "--work", str(root / "matched-226m"), "--max-sh", "1", "--mode", "matched"]
with (root / "matched-226m.stdout.log").open("xb") as out, (root / "matched-226m.stderr.log").open("xb") as err:
    process = subprocess.Popen(command, cwd=root, stdin=subprocess.DEVNULL, stdout=out, stderr=err, creationflags=0x01000208, close_fds=True)
    record = {"at": datetime.now(timezone.utc).isoformat(), "pid": process.pid, "command": command, "order": ["baseline", "candidate", "candidate", "baseline", "baseline", "candidate"]}
    with (root / "matched-226m.launch.json").open("x") as receipt: json.dump(record, receipt, indent=2)
    print(json.dumps(record))
