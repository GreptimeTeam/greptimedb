# Metric export cold-disk and S3 A/B benchmark

The manual `Metric Export Cold-Disk & S3 A/B Benchmark` workflow
(`.github/workflows/metric-export-s3-bench.yml`) compares a baseline and a
candidate GreptimeDB image on one Netdata-like physical Metric table against
local NVMe storage and real AWS S3. It must exist on the repository's default
branch for GitHub to register `workflow_dispatch`. It was validated at 64 GiB
on AWS by run
[50213967296](https://github.com/GreptimeTeam/greptimedb/actions/runs/50213967296);
[#11366](https://github.com/GreptimeTeam/greptimedb/pull/11366) tracks the
workflow and [#11393](https://github.com/GreptimeTeam/greptimedb/issues/11393)
records the A/B results.

## Run

For a free smoke check on `ubuntu-latest` with a local MinIO fixture (50 tables
x 7 days; timings are not meaningful):

```bash
gh workflow run metric-export-s3-bench.yml \
  --repo GreptimeTeam/greptimedb --ref main \
  -f smoke=true \
  -f baseline_image=greptime/greptimedb:v1.4.0-beta.1 \
  -f candidate_image=greptime/greptimedb-nightly:latest
```

For a cold-disk and same-region S3 A/B run on an ephemeral EC2 instance, use
the repository's existing EC2 runner configuration and CI S3 credentials.
`AWS_CI_TEST_BUCKET_REGION` and `EC2_RUNNER_REGION` must be nonempty and equal
(for example, `us-east-1`), and the configured subnet, security group and AMI
must belong to that region. Both `baseline_image` and `candidate_image` must
point to `greptime/greptimedb`, `greptime/greptimedb-nightly` or
`greptime/greptimedb-dev` with a tag or `@sha256` digest:

```bash
gh workflow run metric-export-s3-bench.yml \
  --repo GreptimeTeam/greptimedb --ref main \
  -f smoke=false \
  -f baseline_image=greptime/greptimedb-dev@sha256:<baseline-digest> \
  -f candidate_image=greptime/greptimedb-dev@sha256:<candidate-digest> \
  -f instance_type=c6id.4xlarge \
  -f num_tables=739 \
  -f num_days=183 \
  -f target_gib=64 \
  -f baseline_timeout_minutes=20 \
  -f run_s3_restore=true \
  -f benchmark_timeout_minutes=300 \
  -f janitor_ttl_hours=7 \
  -f ec2_hourly_usd=0.9408 \
  -f prior_spend_usd=0
```

## Inputs, budget and IAM permissions

- **Scale and disk fit**: `num_tables` accepts 10–10,000, `num_days` accepts
  2–365, and `target_gib` accepts 1–200. Allowed instances are `c6id.4xlarge`
  (16 vCPU, 32 GiB RAM, 950 GB NVMe) and `c6id.2xlarge` (8 vCPU, 16 GiB RAM,
  474 GB NVMe, capped at `target_gib <= 105` so the dataset, one local export
  and 200 GiB spill fit inside 93% of ext4 space).
- **Timeouts and janitor TTL**: `baseline_timeout_minutes` accepts 5–180
  (packed baseline cells get 1.5x; baseline timeouts are recorded rather than
  failing the run). `benchmark_timeout_minutes` accepts 30–300; full 64 GiB
  runs with `run_s3_restore=true` need 300 minutes (the 240-minute default
  suits smaller `target_gib` or `run_s3_restore=false`). `janitor_ttl_hours`
  accepts 2–24 and must be at least `benchmark_timeout_minutes / 60 + 2` so the
  daily EC2 janitor cannot terminate an active benchmark.
- **Cumulative $25 campaign budget**: `ec2_hourly_usd` must be positive and
  finite (the $0.9408/hour default is a historical estimate, not live AWS
  pricing). Preflight reserves `benchmark_timeout_minutes + 75` minutes (45 min
  provision, 10 min queue, 20 min cleanup) plus $1.50 for S3/disk/IPv4, and
  rejects a run if `prior_spend_usd + reserve > $25`. Update `prior_spend_usd`
  on every retry; these checks are estimates, not a hard AWS billing cap.
- **Required S3 IAM permissions**: in addition to `s3:ListBucket`,
  `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` under the CI bucket, the
  CI role must allow `s3:ListBucketMultipartUploads` and
  `s3:AbortMultipartUpload` so preflight and teardown can detect and abort
  incomplete multipart uploads under `metric-export-bench/<run_id>-<attempt>/`.

## Workload, cold cache and validation

- Generates one physical Metric table with `num_tables` logical tables (the
  first 20 tables hold 10x the series) and explicit `1d` TWCS compaction,
  calibrated via Prometheus Remote Write (capped at 50,000 samples per request)
  to `target_gib` of compressed SSTs.
- Runs `sync && echo 3 > /proc/sys/vm/drop_caches` before every cell in cloud
  mode and fails closed if dropping caches fails.
- Compares six cells on the same data directory, starting a fresh server per
  cell: `baseline_ordinary_local`, `baseline_packed_p1_local`,
  `baseline_packed_7d_c4_s3`, `candidate_packed_p1_local`,
  `candidate_packed_p1_s3` and `candidate_packed_30d_s3`. Aborts the run if any
  server exits uncleanly or OOMs.
- When `run_s3_restore=true`, runs `export-v2 verify` and
  `import-v2 --task-parallelism 8` against `candidate_packed_30d_s3` using the
  **baseline** image into a fresh data directory, then verifies exact table-set
  equality, total physical rows and deterministic per-row composite digests for
  every logical table.

## Results and cleanup

- S3 credentials are mounted into S3 cell containers via a temporary `0600`
  `AWS_SHARED_CREDENTIALS_FILE` that is removed on exit or `SIGTERM`, and never
  appear in Docker arguments or `config.toml`.
- Every artifact file is credential-scanned fail-closed before upload
  (14-day retention), capturing `summary.md`, `results.json`, 0.5 s CPU/RSS/FD/spill
  samples, host swap/OOM deltas, server/CLI logs, Prometheus snapshots and S3
  inventories.
- Preflight records `prefix_owned=true` as soon as the run prefix is confirmed
  empty and before writing the `_probe` object, so teardown removes any
  leftover `_probe` object even if the probe fails mid-step.
- A parallel GitHub-hosted `teardown` job monitors `benchmark` within the
  allocation deadline, terminates the EC2 instance and its temporary disks,
  unregisters the runner, aborts incomplete multipart uploads and deletes every
  object strictly under `metric-export-bench/<run_id>-<attempt>/`, and verifies
  the prefix listing is empty (`0` objects, `0` incomplete uploads). The daily
  EC2 janitor is only a fallback for instances and does not clean S3.
