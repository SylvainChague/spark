# Native out-of-core RAD conversion

`build-lod --out-of-core` is an opt-in CPU converter for standard binary
little-endian Gaussian PLY files. It produces an embedded SH0 or SH1 Spark RAD
and a sibling Unity `.radindex` v1 file. The standalone `spark-ooc` executable
supports the same out-of-core commands. Other `build-lod` conversions keep
their existing behavior.

```powershell
cargo build --locked --manifest-path rust/Cargo.toml -p build-lod -p spark-ooc --no-default-features --release
rust/target/release/build-lod.exe --out-of-core input.ply --coords=rdf --output=scene.rad --job-dir=scene-job --memory-gib=64 --workers=8 --bucket-splats=2000000 --max-sh=1
rust/target/release/build-lod.exe --resume --job-dir=scene-job --workers=4 --memory-gib=32
rust/target/release/build-lod.exe --validate-rad scene.rad
rust/target/release/build-lod.exe --cleanup --job-dir=scene-job
```

Paths must have existing parent directories. A new job requires an empty or
absent job directory. Both output names and their adjacent
`.spark-ooc.partial` files must be available. Unsupported input layouts,
legacy transformation/export flags, duplicate options, and insufficient budgets
fail with a nonzero exit code. SH2/SH3 inputs require explicit `--max-sh=0` or
`--max-sh=1`. Otherwise SH0/SH1 degree is preserved. Empty retained models fail
explicitly.

## Choosing a frame and indexing existing files

Set `--coords` to the source axes in X/Y/Z order. Use `ldb`, `rdb`, `lub`,
`rub`, `ldf`, `rdf`, `luf` or `ruf`. For example, MRSC uses `rdf` (right,
down, forward). Conversion preserves the original coordinates in the RAD.
The index stores Unity-space page origins and bounds for the declared frame.

To index an existing embedded RAD without re-conversion, run

```powershell
rust/target/release/spark-ooc.exe index --rad existing.rad --coords rdf
```

This validates the complete hierarchy and Unity encoding profile, then
publishes `existing.radindex`. Use `--out <path>` to choose another destination.
Only `--force` permits replacement. An alias of the input is always rejected.
External chunk files and SH degrees above 1 are unsupported by this producer.

The index includes SHA-256 digests of the aligned RAD header and the full
source file, plus a self-digest. Verify the full source digest at deployment
and keep the pair immutable. A length and header check alone cannot detect a
same-size payload change. Standalone `--skip-full-sha256` skips the full hash
while preserving payload validation, header identity and bounds.

## Resource contract

The coordinator has a 4 GiB allowance. Each admitted bucket worker has a 4 GiB
limit. Concurrency is the minimum of the requested worker ceiling, available
logical CPUs, and `floor((memoryGiB - 4) / 4)`. At least 8 GiB is required.
The default 64 GiB / eight-worker settings admit at most 36 GiB of processes.
The initial bucket cap accepts 1–2,000,000 input records. Tiny caps are useful for
tests; normal conversions should start with 2,000,000.

Windows Job Objects enforce committed process memory, with an aggregate job
ceiling. Linux uses `RLIMIT_AS`, which measures address space, not resident RAM.
Windows receipts distinguish peak commit from working set; Linux receipts label
peak resident memory separately from the enforced address-space cap. A worker
cannot load its bucket before its guard and start gate are established. Guard
setup failure stops the job. Windows memory-limit notifications are attributed
to the failing PID even when delivered to the inherited coordinator job.
Unknown crashes stop without automatic retry. Linux currently stops on an
allocation abort unless there is independent confirmed evidence of the limit;
it does not mislabel a generic abort or SIGKILL as a confirmed resource event.

Partitioning uses a 256³ Morton histogram and prefix sums. A shared bounded
scatter buffer writes each bucket into one contiguous range in a single file.
This keeps open handles and checkpoint metadata bounded even for randomly
ordered input. Overfull spatial cells are refined; coincident positions split
by stable input order. The top tree accepts at most 100,000 buckets. A confirmed
worker memory event or excessive pruned fanout causes deterministic subdivision;
failure at or below 32,768 input records stops with checkpoints retained.

Disk use includes canonical records (48 bytes for SH0, 66 for SH1), retained
partition files, retained subtree records, and the partial RAD. Subtree count is
data dependent and can approach twice the retained leaf count. Refinement keeps
older committed partitions for recovery. Free space is checked before stages;
write errors propagate immediately. Use a fast local scratch volume and allow
several times the canonical spool size. Disk space checks are estimates, not a
reservation against writes by other programs.

## Hierarchy and format

The native path uses Spark's half-float `Gsplat` fields, Bhatt merge arithmetic,
neighbor order and pruning policy, with `lod_base=1.75`. Local arithmetic caches
are derived from stored values and refreshed after each merge. The original
uncached builder remains the parity reference. Changing partitions changes
coarse LoD merges; visual qualification is required before adopting output.

Each bucket worker builds a stop-early Bhatt forest down to at most `K` coarse
portal roots (capped at 4,096 per bucket and 1.5M–2.0M total across buckets).
The coordinator merges all portals globally across bucket boundaries with Bhatt
and lays out the global top tree with `chunk_tree_size` (`phase=0`), packing the
coarsest 1.5M–2.0M scene nodes into the earliest ~35–45 RAD chunks. Each bucket
body is then laid out in parallel with phase-aligned `chunk_tree_size`
(`phase = global_body_base % 65536`) so every 64K Hilbert octant aligns to actual
RAD page boundaries, and superseded Stage 1 subtree files are immediately
reclaimed. Portal roots stay in the original opacity domain until all top merges
finish; compact LoD opacity and half-float rounding are applied exactly once to
the logical stream.

An asset-wide immutable profile is resolved using 65,536-bin, 64-bit histograms.
Their percentile ranks and half-log-scale decoding match the existing resolver.
The second stream pass reads the global top tree followed by one sequential pass
per bucket body, using the existing RAD property codecs, raw DEFLATE at level
six, and 65,536-node chunks. At most 32 encoding tasks/results occupy one
submission window. A slow early chunk prevents submitting the next window.
During encoding, committed chunk receipts are appended to a bounded `chunks.jsonl`
journal and synced every 64 chunks (avoiding quadratic `manifest.json` rewrites
and per-chunk fsyncs), then consolidated into `manifest.json` on completion. The
writer reserves bounded JSON space, fills unused JSON bytes with whitespace, and
uses normal zero alignment padding outside JSON. It emits no `.rad.meta` sidecar.

Publication requires an independent complete scan. That scan checks all chunks,
profiles, property order, codec lengths, numeric values, and graph connectivity.
A node incoming-edge bitset is capped at 256 MiB by Unity's 2,147,483,647-node
limit. Forward edges plus unique parents and complete coverage prove a single
connected rooted graph. Every retained input leaf must survive exactly once.

## Recovery and receipts

The job holds an exclusive lock. `manifest.json` records source SHA-256, producer
identity, immutable options, partitions, completed subtree checksums, profile,
committed output chunks, timings and resource measurements. Resume requires the
same producer build and source content. Only workers and memory may change.
A v3 job retains the declared frame. Omit `--coords` on resume or repeat it
unchanged. Use the original converter for older job manifests.
Changing source, features, compiler identity, or algorithm source requires a new
job. Completed worker receipts can be adopted after a coordinator interruption.
Workers are tied to their coordinator's lifetime using a Windows kill-on-close
job or a Linux parent-death signal. Bucket leases prevent an immediate resume
from replacing a checkpoint while an old worker is still shutting down.
Uncommitted trailing output is discarded to the last verified chunk boundary.

The producer saves both validation receipts before publishing the RAD and then
its index. Each rename is atomic. Wait for completion and `receipt.json` before
consuming the pair. If interrupted between renames, resume verifies the RAD and
publishes the verified temporary index. Completed resume and cleanup reject a
missing or changed member of the pair.

Success retains the source, both outputs and checkpoints. Explicit cleanup
requires a completed job and fresh verification of both files. It removes only
listed scratch files inside the resolved job directory, rejects reparse/symlink
paths, and preserves unknown files, `manifest.json`, `receipt.json`, ingestion
and worker receipts. Partial jobs are never cleaned by this operation.

## Validation and qualification

```powershell
cargo test --locked --manifest-path rust/Cargo.toml --workspace --no-default-features --features build-lod/ooc-test-hooks
cargo check --locked --manifest-path rust/Cargo.toml -p build-lod --no-default-features --target x86_64-unknown-linux-gnu
cargo build --locked --manifest-path rust/Cargo.toml -p spark-rs --target wasm32-unknown-unknown --release
```

`ooc-test-hooks` is an explicit test-only feature for process termination,
disk-full injection and transaction-boundary interruptions. Do not enable it in
the release candidate. Native Windows/Linux small tests and the WASM build are
covered by `.github/workflows/ci-out-of-core.yml`. A Linux compile check alone
does not establish Linux runtime qualification.

`tools/ooc/qualify.py` runs a finite candidate pilot or three matched alternating
baseline/candidate pairs with independent full validation in both measurements.
Pass `--coords` for v3 candidates, or set `coords` on each real and synthetic
input in a campaign config. Omit the option for older pinned candidates.
It preserves the stock binary, hashes inputs and binaries, records cache policy,
co-tenants, timings and resource samples, and never deletes generated evidence.
Interrupted partial benchmark attempts must be retained and excluded from
end-to-end timing comparisons; use the converter's resume command separately.
For a diagnosed interruption of a capacity-only run,
`tools/ooc/resume_capacity.py --work=<existing-work> --candidate=<same-binary> --recovery=<new-directory> --reason=<diagnosis>`
records the interrupted state, invokes native checkpoint verification/resume,
checks that committed payloads remain unchanged, and independently validates the
final RAD. It refuses matched timing runs. Its timings cover the resume process,
not an uninterrupted conversion. Keep the original failure logs.

On Windows, both the native converter's `atomic_replace` and the Python
supervisor retry transient `MoveFileExW` sharing/access errors (Windows errors 5
and 32) for up to five seconds before failing and preserving checkpoints for
resume. Still prefer monitoring `status.json` while a job runs and close reader
handles promptly. Persistent sharing failures and other I/O errors stop the job.
`tools/ooc/make_input.py --synthetic --count=1000000000` generates separated
copies of validated real PLY data with an exact declared count, truncating the
last copy. It records the construction and hash; retained counts come from the
converter. This is synthetic capacity evidence, not a real-scene billion-splat
quality result. These qualification helpers use Python and NumPy; the native
converter has no Python dependency.

`tools/ooc/campaign.py --config=<file.json>` supervises the finite, sequential
real-model, synthetic-billion and matched-performance conversion campaign.
It never runs two conversion measurements together. A failed step stops the
sequence and retains its evidence; no incomplete run is counted as a timing.
An optional `matched_gate` filename in the campaign configuration holds the
matched stage until the coordinator writes a JSON receipt containing
`ready: true` and the matching `candidate_sha256`. Use it to finish capacity
transfers and consumer checks before measured runs. Windows harness receipts
also record process I/O counters when the OS exposes them after exit.

Release qualification additionally needs complete Unity imports, frozen matched
near/detail/overview/boundary views, and representative residency/streaming
checks. Follow the compact receipts under `artifacts/ooc-qualification/` for
actual results and outstanding gates; source inspection and small tests are not
large-model performance or visual-quality evidence.

The 2026-10-29 Windows campaign on station 17 completed three matched runs per
variant on the 226,745,462-input scene. Median conversion plus the same
independent complete validation fell from 6,889.78 s to 844.73 s (8.16x), with
nonoverlapping observed timing ranges. All candidate outputs were byte-identical
to the reviewed Unity asset; stock payloads and metadata excluding their timing
comment also matched the reviewed baseline. This is measured evidence for that
scene, machine, eight-worker configuration and uncontrolled cache conditions.

The largest real input (824,354,910 splats) produced 1,161,314,333 hierarchy nodes.
The synthetic one-billion input produced 1,419,132,652 nodes after two diagnosed
I/O interruptions and verified resumes. Both completed independent validation,
full Unity import and representative desktop streaming/render checks. The latter
is capacity evidence, with no fresh end-to-end timing claim. Linux runtime,
real-scene billion-input quality and physical-headset qualification remain
outstanding. See `artifacts/ooc-qualification/README.md` and
`matched-226m-6a6d80d/qualification-summary.json` there for receipts and limits.

Stock RAD comments include run timings and source provenance. To compare two
completed outputs while excluding only that comment, run this outside the timed
measurements:

```powershell
python tools/ooc/compare_rad_payloads.py --left=reviewed.rad --right=measured.rad --output=payload-parity.json
```

The helper compares all other metadata and hashes the complete encoded chunk
stream with bounded buffers. A changed profile or chunk payload fails the
comparison. Both files still require independent full RAD/graph validation.

`tools/ooc/unity_import_command.cs.txt` is a Unity MCP command template for a
complete consumer import with a durable JSON receipt. In an idle Editor, pause
automatic refresh with `AssetDatabase.DisallowAutoRefresh()`, then stage a
hash-verified new RAD and RDF-configured Unity importer metadata using ordinary
file tools. Give the metadata a fresh GUID and preserve the installed importer
script GUID. Substitute the template's asset path, receipt path and expected
node count, then execute it. Its `finally` releases the refresh pause; if the
command cannot compile or execute, release that pause explicitly. Only a
`phase: complete` receipt with the expected count and coordinates confirms the
import. A caller timeout is not an import failure or a completion result. This
helper changes no consumer implementation and measures no GPU performance.
