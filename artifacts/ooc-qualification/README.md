# Out-of-core qualification evidence

These receipts distinguish implementation checks, preliminary measurements and
the final qualification campaign. Large source files, checkpoints and RAD files
remain on their recorded workstations; only compact receipts and review images
are stored here. No stock converter was replaced.

## Candidate identity

The current candidate was built from `6a6d80d` without default features or test
hooks. Its Windows executable SHA-256 is
`892145c51e656b672749e8b342c4881451a7e4cfec6856bb6bcca92f460baa35`.
The preserved stock executable is `C:\Tools\build-lod.exe` on station 17, SHA-256
`8295710a3bdd333de332650c91e56eb60050e09b9640882a8fd08cd07ae37ff5`.

The current campaign uses `campaign-6a6d80d.json`, with remote root
`E:\SparkOocQualification\20261029-6a6d80d`. It runs the 824,354,910-input real
model, synthetic one-billion input, then three alternating 226.7M matched pairs
in order B,C,C,B,B,C. Every measured conversion includes the same independent
complete validation. Input staging and hashing occur before the measurement.
Cache state is uncontrolled and recorded; there is no cache-flush claim.
The matched stage waits for `matched-ready.json` so capacity-output transfers
finish before timed baseline/candidate work begins. Remaining Unity checks run
on the separate local workstation and can overlap remote measurements without
competing for station 17's CPU, memory or disk. No model transfers run during
the matched measurements.

## Completed conversion evidence

| Run | Input / retained leaves | Final nodes | Conversion incl. internal validation | Independent validation |
| --- | ---: | ---: | ---: | ---: |
| 2M pilot (`703f602`) | 2,000,000 / 2,000,000 | 2,837,818 | 8.35 s | Separate full Unity import passed |
| 2M pilot (`6a6d80d`) | 2,000,000 / 2,000,000 | 2,837,818 | 8.06 s | Complete validation passed; RAD bytes identical to prior pilot |
| 226.7M (`41a0f88`) | 226,745,462 / 226,743,636 | 319,615,122 | 999.42 s | 76.20 s |
| 824.4M (`6a6d80d`) | 824,354,910 / 824,347,332 | 1,161,314,333 | 2,912.19 s | 182.47 s |
| Synthetic 1B (`6a6d80d`) | 1,000,000,000 / 1,000,000,000 | 1,419,132,652 | Interrupted and resumed; no uninterrupted timing | 318.85 s |

The final 824M candidate produced 17,721 chunks in 20,000,966,976 bytes, SHA-256
`59ebe6b1c7eacc4c0520c722da1d3f4ded7ef9477cd53a1d0a98bbdd48907b1a`.
Its coordinator peak commit was 202,768,384 bytes and its largest individual
worker peak was 1,083,289,600 bytes, with eight concurrent workers. Scratch
high-water was 154,881,619,232 bytes. The independent validation overlapped part
of the transfer to the Unity workstation; these are capacity measurements,
not matched speedup measurements. The native conversion finished before that
transfer. `real-824m-6a6d80d/` contains native, harness, transfer and payload-parity
receipts. All 413 subtrees and the 2,952 chunks common to the stopped `f4c4b08`
attempt matched exactly. That comparison was taken before the replacement run
finished, as recorded in the parity receipt.
The full 1.161B-node result imported into the existing Unity consumer in 682.34 s
and rendered in three inspected views through Unity MCP. A helper-triggered
repeat import also passed; the helper has been corrected to avoid repeating an
import already performed by MCP's refresh. `unity-review.json` records the
scope, camera settings and scene restoration. The distant view continued
refining between samples, so it does not establish fully settled residency.
The consumer source/configuration fingerprint remained unchanged.

The synthetic run was interrupted after 336/500 subtrees by the Python
supervisor's status-file replacement failing with Windows error 5. The live
PowerShell reader could block replacement because it did not share deletion.
The supervisor stopped its child; this was not a reported native hierarchy or
memory failure. The originals remain intact. `2d43472` adds a bounded retry and
four focused tests, including a real Windows sharing conflict; all four passed
locally and on station 17. A second interruption after all 500 subtrees and
3,480 chunks exposed the same sharing conflict in native manifest publication.
A local `MoveFileExW` reproduction confirmed that an open destination can block
replacement even with `FileShare.Delete`. Live monitoring now reads only the
supervisor's retry-protected status, leaving native checkpoints closed until
process completion. The same candidate resumed through
`tools/ooc/resume_capacity.py`; its output is
classified as interrupted-and-resumed capacity evidence, never a fresh timing
measurement. `synthetic-1b-6a6d80d/interruption/` records the diagnosis. The
original finite campaign stopped at that failure; the local coordinator runs
the remaining recovery, consumer checks and fresh matched stage explicitly.

The synthetic conversion and independent full validation have now completed.
Its 21,655 chunks occupy 31,698,977,712 bytes, SHA-256
`003672c6ced657563c75b71922892590e22f25d8edb9b6740a70f1e942bdce48`.
The final recovery verified all 500 prior subtrees and 3,480 prior chunks
unchanged. Coordinator peak commit in the final process was 235,315,200 bytes;
largest individual worker peak across the recorded buckets was 1,052,803,072
bytes, with eight concurrent workers during hierarchy construction. Scratch
high-water was 257,361,982,439 bytes. The input retained exactly one billion
splats, constructed from 500 spatially separated copies of the validated 2M
real-data prefix. This is synthetic capacity evidence.

The complete 1.419B-node synthetic output imported into Unity 6000.5.8f1 in
804.85 s. An unnecessary helper-triggered repeat import also passed in 773.72 s;
both produced import result `37a2c36d181bc3b443cc997af5b69ca1`. The imported
asset reports all 21,655 chunks, SH1 and RDF coordinates. The helper now loads an
existing asset before requesting explicit import; its reuse check loaded the
2M pilot in 0.0021 s without requesting or triggering another import (five full
pilot imports in the Editor log before and after). `import-helper-reuse.json`,
`unity-import-command.json`, `unity-import-log.txt`
and `transfer.json` retain the evidence. Representative desktop rendering and
streaming have also passed through Unity MCP, with first-copy, far-copy and
overview views and a supplementary close view. Each accepted capture checks a
60-degree field of view, 16:9 projection and mono rendering. Earlier captures
with a Play Mode projection override were excluded and retained locally.
The overview repeat had mean absolute RGB8 difference 0.000073, with 0.00868%
of pixels changed; this does not prove complete page residency.

The separate "Add RAD LOD color debugging" chat changed the consumer after the
first import. Its updated consumer also completed a full import in 844.90 s;
that source remained fixed throughout the subsequent render review. This is a
different recorded consumer from the earlier 226M/824M review. The converter
task changed no importer or renderer code. `unity-review.json` records these
boundaries and confirms restoration of the user's 824M scene and camera.

`synthetic-1b-6a6d80d/` retains the construction, failures, recovery and native
receipts. Timings span multiple processes: ingestion and partition belong to
the first attempt; `phase-checkpoints.json` retains completed phases before
each resume. The final process reused all hierarchies and reports only the
remaining encoding/validation work. Its 1,588.21 s harness duration is not a
whole-conversion measurement. Incomplete phase wall times and downtime are
not reconstructed into a claimed uninterrupted result.

The 226.7M harness measured 1,076.86 s including process overhead and independent
validation. This is **not a matched speedup result**. Its coordinator peak commit
was 203,177,984 bytes; maximum individual worker peak commit was 1,062,076,416
bytes, with eight concurrent workers. Scratch high-water was 58,279,999,029
bytes. These are distinct measurements; summing individual peaks is not a
measured simultaneous peak.

The full 226.7M RAD imported in Unity 6000.5.8f1 using the existing RDF consumer.
`real-226m-41a0f88/unity-review.json` records the import and three frozen desktop
views; `visual-metrics.json` and `captures/` retain the comparisons. No obvious
new holes or seams were seen in those views. Fine-detail differences remain.
The consumer checkout had preexisting uncommitted changes; this is evidence for
that exact checkout, not an unchanged package release or physical headset.
`consumer-source-snapshot.json` fingerprints 253 consumer source/configuration
files for the remaining checks. It was collected after the preliminary captures;
its latest file modification time predates those captures. It is not a
retrospective proof of a pre-capture hash. The snapshot helper uses direct reads,
avoiding Git LFS filters and large model files.

The preliminary campaign was stopped after its first completed conversion so
the final recovery/preflight fixes could be qualified. `campaign-bab4651.json`
records an intermediate prepared configuration that was not launched.

The `f4c4b08` 824M attempt exposed unbuffered checkpoint JSON writes. At an
intentional stop, its coordinator had issued 573,684,287 write operations;
all 413 subtrees and 2,952 output chunks were committed. The entire remote job
and old binary remain available for recovery. `stopped-f4c4b08.json` records
the interruption, which is excluded from completed conversion timing results.
`6a6d80d` adds a bounded 1 MiB JSON write buffer and propagates flush errors
before the existing file sync and atomic commit. Checkpoint bytes and output
semantics are unchanged. Large qualification restarted in a fresh directory;
the old producer's manifest was not rewritten to bypass build-identity checks.

## Implementation checks

The Windows CPU workspace test run passed 39 tests (including fault injection,
resource guards, bounded encoding, graph coverage, property-codec/profile
parity, worker-count parity and interrupted resume). The CPU release build,
Linux cross-target check and existing WASM release build passed. Native CI is
configured but has not been run on the remote service. Linux runtime and large
Linux benchmarks have not been qualified.

Nine local Python helper tests passed: four for bounded status publication and
five for encoded RAD comparison. `tools/ooc/compare_rad_payloads.py` compares
all metadata except the stock producer's timing/provenance comment, then streams
and hashes every encoded chunk byte. It detects profile changes even when chunk
bytes match. Run these comparisons outside timed measurements; they do not
replace the complete native format/graph validator. Whole-file hashes remain
recorded, including their timing-dependent differences.

## Outstanding campaign gates

The replacement 824M conversion, independent validation, complete Unity import
and representative render checks have completed. The synthetic one-billion
conversion and independent validation have completed after two diagnosed I/O
interruptions and verified resumes. Its complete Unity import has also passed.
Representative synthetic streaming/render checks have passed. The matched
timing sequence and final payload comparisons remain outstanding. The matched
B,C,C,B,B,C sequence started on station
17 at 2026-10-29 16:00 UTC; `matched-226m-6a6d80d/` retains its preflight and
launch receipts. The first baseline completed conversion and independent
validation in 6,889.78 s; the first candidate completed in 842.51 s. Their
8.18x ratio is one matched pair, not the final three-run-median result. The
candidate SHA-256 matches the previously reviewed 226M output exactly. The
installed stock converter remains the baseline.
Final receipts will supersede this status as those stages complete. A synthetic
one-billion result is capacity evidence only; real-scene one-billion quality
qualification remains outstanding even after it passes.

Reproduce image metrics with:

```powershell
python tools/ooc/compare_captures.py --captures artifacts/ooc-qualification/real-226m-41a0f88/captures --output new-visual-metrics.json
```

The helper never overwrites existing receipts. Full-frame metrics include the
background and must be interpreted together with the images and frozen settings.
