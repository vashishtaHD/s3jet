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

Methodology: four rotating-order trials per workload; the first trial is warmup and excluded from timing statistics. Values below are medians of the three measured trials. Object-count and byte-count verification ran after mutating operations. Cold startup used 5 warmup and 15 measured executions. Local upload datasets use a deterministic non-zero repeating 1 MiB pattern generated as `((i * 31) ^ (i >> 7)) | 1`; multi-object remote fixtures contain byte `0x07`. All benchmark downloads write every received byte to disk unconditionally. The final three rows use `-c 16` for both `s3jet` and `s5cmd`.

Reproduce with:

```console
cargo build --release --bin s3jet --bin s3jet-bench
target/release/s3jet-bench --compare
```

Peak memory is the maximum child-process working-set peak sampled during that workload.

| Workload | s3jet median / peak | s5cmd median / peak | s3cmd median / peak | s3jet vs s5cmd |
|---|---:|---:|---:|---:|
| cold startup | 21.15 ms / 8.70 MiB | 26.22 ms / 13.53 MiB | 385.97 ms / 36.50 MiB | **1.24x** |
| 1000x4KiB upload | 172.65 ms / 31.77 MiB | 352.23 ms / 494.82 MiB | 1767.81 ms / 39.40 MiB | **2.04x** |
| 1000x4KiB download | 529.25 ms / 24.24 MiB | 1175.05 ms / 194.99 MiB | 2157.74 ms / 39.83 MiB | **2.22x** |
| 1000x4KiB ls | 46.83 ms / 17.09 MiB | 62.82 ms / 21.58 MiB | 526.29 ms / 39.66 MiB | **1.34x** |
| 1000x4KiB du | 47.15 ms / 16.92 MiB | 61.30 ms / 21.82 MiB | 461.29 ms / 39.57 MiB | **1.30x** |
| 1000x4KiB sync | 178.39 ms / 26.94 MiB | 481.48 ms / 34.88 MiB | 1885.43 ms / 39.70 MiB | **2.70x** |
| 1000x4KiB rm | 49.99 ms / 16.91 MiB | 83.33 ms / 25.24 MiB | 888.66 ms / 39.71 MiB | **1.67x** |
| 1000x64KiB upload | 240.04 ms / 47.93 MiB | 514.33 ms / 459.75 MiB | 2389.39 ms / 39.49 MiB | **2.14x** |
| 1000x64KiB download | 1631.60 ms / 45.20 MiB | 1283.61 ms / 194.70 MiB | 2418.64 ms / 39.88 MiB | **0.79x** |
| 1000x64KiB rm | 58.78 ms / 16.94 MiB | 91.93 ms / 25.71 MiB | 903.37 ms / 39.77 MiB | **1.56x** |
| 1000x1MiB upload | 1099.99 ms / 287.44 MiB | 1723.84 ms / 964.38 MiB | 9554.35 ms / 39.48 MiB | **1.57x** |
| 1000x1MiB download | 2044.72 ms / 305.80 MiB | 2274.89 ms / 244.43 MiB | 6287.37 ms / 39.84 MiB | **1.11x** |
| 1000x1MiB rm | 192.91 ms / 16.93 MiB | 201.89 ms / 25.42 MiB | 1255.59 ms / 39.74 MiB | **1.05x** |
| 1x512MiB upload | 849.55 ms / 141.70 MiB | 1335.35 ms / 32.45 MiB | 4725.50 ms / 37.27 MiB | **1.57x** |
| 1x512MiB download | 633.56 ms / 82.17 MiB | 621.69 ms / 24.11 MiB | 1822.55 ms / 37.14 MiB | **0.98x** |
| 1x512MiB rm | 76.77 ms / 16.97 MiB | 76.63 ms / 17.61 MiB | 462.61 ms / 37.29 MiB | **1.00x** |
| 1x512MiB-c16 upload | 809.06 ms / 141.75 MiB | 1213.07 ms / 33.05 MiB | — | **1.50x** |
| 1x512MiB-c16 download | 844.81 ms / 82.19 MiB | 967.39 ms / 30.20 MiB | — | **1.15x** |
| 1x512MiB-c16 rm | 73.38 ms / 16.98 MiB | 75.24 ms / 17.50 MiB | — | **1.03x** |

Most measured rows favor `s3jet`, often with substantially lower peak memory than `s5cmd`. The remaining performance outliers in this run are `1000x64KiB download` (0.79x) and default-concurrency `1x512MiB download` (0.98x); single-object `rm` rows are process-startup-dominated and differ by less than 3 ms.

## License

MIT OR Apache-2.0
