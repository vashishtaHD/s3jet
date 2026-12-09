# s3jet

`s3jet` is a fast, pure-Rust S3 command-line client with a native interface and compatibility personalities for common `s5cmd` and `s3cmd` workflows.

## Features

- S3 and local transfers: `cp`, `mv`, `rm`, `sync`, `put`, `get`, `cat`, and `pipe`
- Bucket and object inspection: `ls`, `la`, `du`, `head`, `info`, presigning, and signing
- Multipart upload, ranged multipart download, resumable transfers, bounded memory pooling, positional file I/O, and pipelined deletes
- Synchronization with size-only, MD5, strict-mtime, delete, cache-file, and exclusion rules
- S3 Select, versioning, object/bucket governance endpoints, batch `run` files, and CloudFront distribution/invalidation commands
- SigV4/SigV2 authentication, custom endpoints, TLS verification controls, proxy support, retries, requester-pays, checksumming, and rate limiting
- `s5cmd` and `s3cmd` flag personalities through `--compat` or executable-name detection
- High-speed local mock S3 server and reproducible head-to-head benchmark harness

## Quick start

```console
cargo build --release
target/release/s3jet --help
target/release/s3jet-bench
```

Examples:

```console
s3jet ls s3://bucket/prefix/
s3jet cp ./file.bin s3://bucket/file.bin
s3jet cp --recursive ./data s3://bucket/data/
s3jet sync ./data s3://bucket/data --delete
s3jet run commands.txt
s3jet select --query "select * from s3object" s3://bucket/data.csv
```

Compatibility mode:

```console
s3jet --compat s5cmd cp 's3://bucket/prefix/*' .
s3jet --compat s3cmd sync ./data s3://bucket/data
```

## Head-to-head benchmark

Benchmark host:

- Windows 11 Home build 26300
- AMD Ryzen 9 5900HX (8 cores / 16 logical processors), 16 GiB RAM
- Rust 1.99.1
- `s5cmd` v2.3.0 (`v2.3.0-991c9fb`)
- `s3cmd` v2.4.0
- loopback mock S3 server implemented in `s3jet-bench`; all three tools ran as independent external OS processes

Methodology: four rotating-order trials per workload; the first trial is warmup and excluded from timing statistics. Values below are medians of the three measured trials. Cold startup used 5 warmup and 15 measured executions. Local and remote fixtures use deterministic, non-zero, object- and offset-dependent bytes; remote fixtures are seeded from exactly the same bytes as the local upload datasets. Mutating operations are verified for exact object/file names, counts, byte counts, and deterministic content samples. `ls` output line counts and `du` output byte counts are also verified. Download directories are removed immediately after verification so artifacts do not accumulate across the matrix. All benchmark downloads write every received byte to disk unconditionally. The final two rows use `-c 16` for both `s3jet` and `s5cmd`.

Reproduce with:

```console
cargo build --release --bin s3jet --bin s3jet-bench
target/release/s3jet-bench --compare
```

Peak memory is the maximum child-process working-set peak sampled during that workload.

Median values are shown as `median (min–max) / peak memory`.

| Workload | s3jet | s5cmd | s3cmd | s3jet vs s5cmd |
|---|---:|---:|---:|---:|
| cold startup | 21.21 ms / 8.70 MiB | 26.92 ms / 13.52 MiB | 407.77 ms / 36.46 MiB | **1.27x** |
| 1000x4KiB upload | 182.74 ms (161.71–196.70) / 30.75 MiB | 331.07 ms (316.97–335.53) / 500.78 MiB | 1807.72 ms (1803.24–1848.60) / 39.55 MiB | **1.81x** |
| 1000x4KiB download | 706.95 ms (658.51–781.43) / 24.84 MiB | 1173.05 ms (1138.43–1185.05) / 197.04 MiB | 2059.00 ms (1984.55–2091.81) / 39.66 MiB | **1.66x** |
| 1000x4KiB ls | 50.03 ms (46.12–68.35) / 16.98 MiB | 81.58 ms (68.46–96.20) / 21.80 MiB | 544.04 ms (533.39–582.80) / 39.79 MiB | **1.63x** |
| 1000x4KiB du | 48.58 ms (42.44–48.81) / 16.92 MiB | 63.04 ms (58.16–121.72) / 21.52 MiB | 465.39 ms (461.80–485.84) / 39.55 MiB | **1.30x** |
| 1000x4KiB sync | 133.64 ms (126.10–161.04) / 28.71 MiB | 473.82 ms (465.89–579.79) / 35.55 MiB | 1914.42 ms (1913.76–2007.78) / 39.94 MiB | **3.55x** |
| 1000x4KiB rm | 50.61 ms (50.45–56.61) / 16.84 MiB | 100.05 ms (98.67–105.59) / 25.18 MiB | 868.32 ms (855.16–886.07) / 39.82 MiB | **1.98x** |
| 1000x64KiB upload | 208.35 ms (204.59–224.29) / 46.84 MiB | 393.38 ms (389.31–488.28) / 500.19 MiB | 2352.75 ms (2347.38–2451.72) / 39.50 MiB | **1.89x** |
| 1000x64KiB download | 1265.27 ms (1261.92–1266.83) / 44.82 MiB | 1270.64 ms (1265.53–1380.75) / 208.91 MiB | 2515.63 ms (2342.50–2778.70) / 39.79 MiB | **1.00x** |
| 1000x64KiB rm | 58.36 ms (56.09–88.99) / 16.93 MiB | 94.17 ms (88.99–123.41) / 25.06 MiB | 907.95 ms (898.27–1006.69) / 39.73 MiB | **1.61x** |
| 1000x1MiB upload | 989.06 ms (942.23–1095.37) / 119.09 MiB | 1605.95 ms (1602.21–1612.30) / 892.95 MiB | 9685.04 ms (9653.58–9922.38) / 39.64 MiB | **1.62x** |
| 1000x1MiB download | 1839.80 ms (1832.35–1871.61) / 154.02 MiB | 1828.03 ms (1738.48–1896.22) / 239.65 MiB | 6619.82 ms (6412.82–6969.17) / 39.85 MiB | **0.99x** |
| 1000x1MiB rm | 103.25 ms (98.38–108.26) / 17.07 MiB | 155.31 ms (141.84–175.07) / 25.27 MiB | 1006.61 ms (924.12–1135.56) / 39.80 MiB | **1.50x** |
| 1x512MiB upload | 815.38 ms (805.09–816.63) / 109.57 MiB | 1243.91 ms (1203.94–1334.10) / 32.29 MiB | 4596.43 ms (4595.68–4744.65) / 37.27 MiB | **1.53x** |
| 1x512MiB download | 609.75 ms (589.91–611.21) / 34.21 MiB | 581.93 ms (570.77–592.12) / 24.08 MiB | 1997.38 ms (1885.23–2147.40) / 37.32 MiB | **0.95x** |
| 1x512MiB rm | 66.71 ms (63.88–69.42) / 16.95 MiB | 62.43 ms (60.07–71.22) / 17.68 MiB | 440.47 ms (415.18–440.70) / 37.11 MiB | **0.94x** |
| 1x512MiB-c16 upload | 809.03 ms (794.22–850.68) / 109.76 MiB | 1219.16 ms (1147.60–1273.50) / 32.93 MiB | — | **1.51x** |
| 1x512MiB-c16 download | 598.86 ms (588.76–615.57) / 34.30 MiB | 579.19 ms (567.19–601.70) / 30.22 MiB | — | **0.97x** |

Most measured rows favor `s3jet`, often with substantially lower peak memory than `s5cmd`; `1000x64KiB download` is at parity within measurement noise. The remaining throughput outliers are the two `1x512MiB download` rows (0.95x and 0.97x). `1000x1MiB download` is also effectively at parity (0.99x) while using 35% less peak memory than `s5cmd`. Single-object `rm` rows are process-startup-dominated and differ by only a few milliseconds.

## License

MIT OR Apache-2.0
