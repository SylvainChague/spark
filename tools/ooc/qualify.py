"""Finite, restartable matched conversion harness. Never replaces a converter.

Writes durable status/logs/receipts, preserves every model and checkpoint, and
performs the same independent complete RAD validation after each converter.
Use a fresh work root; completed measurements can be inspected with --resume.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import time
from datetime import datetime, timezone


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path, value):
    temporary = path.with_name(path.name + ".new")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    # Windows readers without FILE_SHARE_DELETE can briefly block replacement.
    # Keep the flushed temporary file and retry only these sharing/access errors;
    # permanent failures still stop the supervisor after a bounded interval.
    for attempt in range(51):
        try:
            os.replace(temporary, path)
            break
        except PermissionError as error:
            if getattr(error, "winerror", None) not in (5, 32) or attempt == 50:
                raise
            time.sleep(0.1)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024**2), b""):
            digest.update(block)
    return digest.hexdigest()


def conditions():
    result = {"at": now(), "machine": platform.node(), "platform": platform.platform(),
              "cpu_count": os.cpu_count(), "cache_policy": "No cache flush; alternating paired order; OS cache state uncontrolled"}
    if os.name == "nt":
        # Executable identity is enough to identify co-tenants. Unrelated
        # command lines can contain session credentials and are not retained.
        command = "$ProgressPreference='SilentlyContinue'; Get-CimInstance Win32_Process | Where-Object {$_.Name -match 'build-lod|Licht|python|Unity|train'} | Select-Object ProcessId,Name,ExecutablePath,WorkingSetSize | ConvertTo-Json -Compress"
        process = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command], capture_output=True, text=True, check=True)
        result["co_tenants"] = json.loads(process.stdout or "[]")
    return result


class Counters(ctypes.Structure):
    _fields_ = [("cb", ctypes.c_ulong), ("faults", ctypes.c_ulong)] + [(key, ctypes.c_size_t) for key in
        ["peak_ws", "ws", "peak_paged", "paged", "peak_nonpaged", "nonpaged", "commit", "peak_commit", "private"]]


class IoCounters(ctypes.Structure):
    _fields_ = [(key, ctypes.c_ulonglong) for key in
        ["read_operations", "write_operations", "other_operations", "read_bytes", "write_bytes", "other_bytes"]]


def run(command, folder, status, phase):
    started = time.perf_counter()
    peak_ws = peak_commit = 0
    with (folder / f"{phase}.stdout.log").open("xb") as out, (folder / f"{phase}.stderr.log").open("xb") as err:
        process = subprocess.Popen(command, cwd=folder, stdout=out, stderr=err)
        save(folder / f"{phase}.process.json", {"at": now(), "pid": process.pid, "command": command})
        try:
            while process.poll() is None:
                if os.name == "nt":
                    value = Counters(); value.cb = ctypes.sizeof(value)
                    function = ctypes.windll.psapi.GetProcessMemoryInfo
                    function.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ulong]
                    if function(int(process._handle), ctypes.byref(value), value.cb):
                        peak_ws = max(peak_ws, value.peak_ws)
                        peak_commit = max(peak_commit, value.peak_commit)
                save(status, {"at": now(), "supervisor_pid": os.getpid(), "phase": phase, "process_pid": process.pid,
                              "folder": str(folder), "elapsed_seconds": time.perf_counter() - started,
                              "coordinator_peak_commit_bytes_sampled": peak_commit, "coordinator_peak_working_set_bytes_sampled": peak_ws})
                if shutil.disk_usage(folder).free < 20 * 1024**3:
                    raise RuntimeError("Free disk reserve fell below 20 GiB")
                time.sleep(2)
            if process.returncode:
                raise RuntimeError(f"{phase} exited {process.returncode}; inspect retained logs")
        except BaseException:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait()
            raise
    result = {"seconds": time.perf_counter() - started, "peak_commit_bytes_sampled": peak_commit,
              "peak_working_set_bytes_sampled": peak_ws, "measurement_scope": "converter process; candidate workers measured in its manifest"}
    if os.name == "nt":
        io = IoCounters()
        function = ctypes.windll.kernel32.GetProcessIoCounters
        function.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
        if function(int(process._handle), ctypes.byref(io)):
            result["io_counters"] = {key: getattr(io, key) for key, _ in io._fields_}
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--source-sha256", required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--baseline-sha256")
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--mode", choices=["candidate", "matched"], default="candidate")
    parser.add_argument("--max-sh", type=int, choices=[0, 1], required=True)
    parser.add_argument("--coords", choices=["ldb", "rdb", "lub", "rub", "ldf", "rdf", "luf", "ruf"],
                        help="Source frame for paired RAD/index candidates. Omit for legacy binaries.")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    args.source = args.source.resolve(); args.candidate = args.candidate.resolve(); args.work = args.work.resolve()
    if args.mode == "matched":
        assert args.baseline and args.baseline_sha256
        args.baseline = args.baseline.resolve()
        assert sha256(args.baseline) == args.baseline_sha256.lower(), "Stock baseline changed"
    intent = dict(source=str(args.source), source_sha256=args.source_sha256.lower(), candidate=str(args.candidate),
                  candidate_sha256=sha256(args.candidate), baseline=str(args.baseline), baseline_sha256=args.baseline_sha256,
                  mode=args.mode, max_sh=args.max_sh, memory_gib=64, workers=8, bucket_splats=2_000_000)
    if args.coords:
        intent["coords"] = args.coords
    if args.resume:
        assert json.loads((args.work / "intent.json").read_text()) == intent, "Qualification identity changed"
    else:
        args.work.mkdir(parents=False, exist_ok=False)
        save(args.work / "intent.json", intent)
    assert sha256(args.source) == args.source_sha256.lower(), "Source identity differs"
    save(args.work / "preflight.json", conditions())
    # Both variants read the same verified bytes on the same volume. Copy is
    # setup outside the timed measurements; all round inputs are hard links.
    source = args.work / "input.ply"
    if not source.exists():
        temporary = args.work / "input.ply.partial"
        with args.source.open("rb") as inp, temporary.open("xb") as out:
            shutil.copyfileobj(inp, out, 8 * 1024**2); out.flush(); os.fsync(out.fileno())
        assert sha256(temporary) == args.source_sha256.lower()
        os.rename(temporary, source)
    assert sha256(source) == args.source_sha256.lower()
    order = ["candidate"] if args.mode == "candidate" else ["baseline", "candidate", "candidate", "baseline", "baseline", "candidate"]
    receipts = []
    for index, variant in enumerate(order):
        folder = args.work / f"{index + 1:02}-{variant}"
        if (folder / "complete.json").exists():
            receipts.append(json.loads((folder / "complete.json").read_text())); continue
        # A failed measurement is retained and must not be overwritten or used
        # as a complete end-to-end measurement by a resume run.
        folder.mkdir(exist_ok=False)
        local_input = folder / "input.ply"; os.link(source, local_input)
        output = folder / "input-lod.rad"
        before = conditions(); started = time.perf_counter()
        if variant == "candidate":
            command = [str(args.candidate), "--out-of-core", str(local_input), f"--output={output}",
                       f"--job-dir={folder / 'job'}", "--memory-gib=64", "--workers=8", "--bucket-splats=2000000", f"--max-sh={args.max_sh}"]
            if args.coords:
                command.append(f"--coords={args.coords}")
        else:
            command = [str(args.baseline), "--gsplat", "--quality", f"--max-sh={args.max_sh}", "--rad", str(local_input)]
        conversion = run(command, folder, args.work / "status.json", "convert")
        validation = run([str(args.candidate), "--validate-rad", str(output)], folder, args.work / "status.json", "validate")
        elapsed = time.perf_counter() - started
        verified = json.loads((folder / "validate.stdout.log").read_text())
        receipt = {"at": now(), "variant": variant, "input_sha256": args.source_sha256.lower(), "seconds": elapsed,
                   "convert": conversion, "validate": validation, "rad": verified, "conditions_before": before, "conditions_after": conditions()}
        save(folder / "complete.json", receipt); receipts.append(receipt)
    result = {"at": now(), "measurements": receipts, "unity_import": "not yet run", "visual_quality": "not yet reviewed"}
    if args.mode == "matched":
        baseline = [v["seconds"] for v in receipts if v["variant"] == "baseline"]
        candidate = [v["seconds"] for v in receipts if v["variant"] == "candidate"]
        result.update(baseline_median=statistics.median(baseline), candidate_median=statistics.median(candidate),
                      speedup=statistics.median(baseline) / statistics.median(candidate),
                      variation_separated=max(candidate) < min(baseline),
                      rule="Faster candidate median and nonoverlapping observed min/max intervals; not a statistical confidence claim")
    save(args.work / "complete.json", result)
    save(args.work / "status.json", {"at": now(), "phase": "complete", "supervisor_pid": os.getpid()})


if __name__ == "__main__":
    try:
        main()
    except BaseException:
        import traceback
        traceback.print_exc()
        raise
