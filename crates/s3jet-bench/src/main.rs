use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use s3jet_bench::MockS3Server;
use s3jet_core::{Credentials, ProviderCapabilities, Result};
use s3jet_engine::{BufferPool, SyncEndpoint, SyncMode, SyncOptions, TransferEngine, TransferOptions, delete_objects_pipelined, sync};
use s3jet_s3::{S3Client, S3ClientConfig, TransportConfig};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct BenchRow {
    name: &'static str,
    elapsed: Duration,
    bytes: u64,
    ops: u64,
    peak_mem: u64,
}

fn memory_usage() -> u64 {
    memory_stats::memory_stats().map(|m| m.physical_mem as u64).unwrap_or(0)
}

async fn make_engine(endpoint: &str, numworkers: usize) -> Result<Arc<TransferEngine>> {
    let client = Arc::new(S3Client::new(S3ClientConfig {
        endpoint_url: Some(endpoint.to_string()),
        region: "us-east-1".into(),
        credentials: Some(Credentials::new("bench", "bench")),
        no_sign_request: false,
        max_retries: 3,
        provider: ProviderCapabilities::for_endpoint(Some(endpoint)),
        transport: TransportConfig { concurrency: numworkers, ..TransportConfig::default() },
        ..S3ClientConfig::default()
    })?);
    Ok(Arc::new(TransferEngine::new(
        client,
        BufferPool::new(512 * 1024 * 1024),
        TransferOptions { numworkers, part_size: Some(5 * 1024 * 1024), ..TransferOptions::default() },
    )))
}

async fn time_row(name: &'static str, bytes: u64, ops: u64, f: impl std::future::Future<Output = Result<()>>) -> Result<BenchRow> {
    let start_mem = memory_usage();
    let mut peak = start_mem;
    let begin = Instant::now();
    f.await?;
    let elapsed = begin.elapsed();
    peak = peak.max(memory_usage());
    Ok(BenchRow { name, elapsed, bytes, ops, peak_mem: peak })
}

fn bench_objects(count: usize, size: usize) -> Arc<Vec<Bytes>> {
    Arc::new(
        (0..count)
            .map(|object| Bytes::from((0..size).map(|offset| dataset_byte(object, offset)).collect::<Vec<_>>()))
            .collect(),
    )
}

async fn put_many(engine: Arc<TransferEngine>, bucket: &str, prefix: &str, objects: Arc<Vec<Bytes>>, workers: usize) -> Result<u64> {
    let count = objects.len();
    let size = objects.first().map(|data| data.len()).unwrap_or(0);
    let mut tasks = FuturesUnordered::new();
    let mut next = 0usize;
    let mut bytes = 0u64;
    while next < count || !tasks.is_empty() {
        while next < count && tasks.len() < workers {
            let client = engine.client.clone();
            let bucket = bucket.to_string();
            let key = format!("{prefix}{next:06}.bin");
            let data = objects[next].clone();
            tasks.push(tokio::spawn(async move { client.put_object(&bucket, &key, data, None, &[]).await }));
            next += 1;
        }
        let Some(joined) = tasks.next().await else { break };
        joined.map_err(|e| s3jet_core::S3JetError::Io(std::io::Error::other(e.to_string())))??;
        bytes += size as u64;
    }
    Ok(bytes)
}

async fn get_many(engine: Arc<TransferEngine>, bucket: &str, prefix: &str, count: usize, size: usize, workers: usize) -> Result<u64> {
    let mut tasks = FuturesUnordered::new();
    let mut next = 0usize;
    let mut bytes = 0u64;
    while next < count || !tasks.is_empty() {
        while next < count && tasks.len() < workers {
            let client = engine.client.clone();
            let bucket = bucket.to_string();
            let key = format!("{prefix}{next:06}.bin");
            tasks.push(tokio::spawn(async move { client.get_object(&bucket, &key, None).await }));
            next += 1;
        }
        let Some(joined) = tasks.next().await else { break };
        let out = joined.map_err(|e| s3jet_core::S3JetError::Io(std::io::Error::other(e.to_string())))??;
        bytes += out.data.len() as u64;
    }
    debug_assert_eq!(bytes, (count * size) as u64);
    Ok(bytes)
}

fn cold_start_ms() -> Option<f64> {
    let exe = std::env::current_exe().ok()?.parent()?.join(if cfg!(windows) { "s3jet.exe" } else { "s3jet" });
    if !exe.exists() { return None; }
    let mut total = Duration::ZERO;
    const N: u32 = 10;
    for _ in 0..N {
        let start = Instant::now();
        let ok = std::process::Command::new(&exe).arg("--version").output().ok()?.status.success();
        if !ok { return None; }
        total += start.elapsed();
    }
    Some(total.as_secs_f64() * 1000.0 / N as f64)
}

async fn bench() -> Result<()> {
    let server = MockS3Server::start().await?;
    println!("mock_s3={}", server.endpoint);
    if let Some(ms) = cold_start_ms() {
        println!("cold_start_version_avg_ms={ms:.3}");
    } else {
        println!("cold_start_version_avg_ms=unavailable (s3jet binary not found next to benchmark)");
    }
    let workers = 256usize;
    let engine = make_engine(&server.endpoint, workers).await?;
    engine.client.create_bucket("bench").await?;
    engine.client.create_bucket("bench-sync").await?;
    let mut rows = Vec::new();

    let bytes4 = 1000usize * 4096;
    let small_objects = bench_objects(1000, 4096);
    let e = engine.clone();
    rows.push(time_row("upload_1000x4KiB", bytes4 as u64, 1000, async move { put_many(e, "bench", "small/", small_objects, workers).await.map(|_| ()) }).await?);
    let e = engine.clone();
    rows.push(time_row("download_1000x4KiB", bytes4 as u64, 1000, async move { get_many(e, "bench", "small/", 1000, 4096, workers).await.map(|_| ()) }).await?);
    let e = engine.clone();
    rows.push(time_row("ls_after_1000x4KiB", 0, 1, async move {
        let mut token = None;
        loop {
            let p = e.client.list_objects_v2("bench", "small/", None, Some(1000), token.as_deref(), None).await?;
            token = p.next_continuation_token;
            if !p.is_truncated || token.is_none() { break; }
        }
        Ok(())
    }).await?);
    let e = engine.clone();
    rows.push(time_row("du_1000x4KiB", bytes4 as u64, 1000, async move {
        let mut total = 0u64;
        let mut token = None;
        loop {
            let p = e.client.list_objects_v2("bench", "small/", None, Some(1000), token.as_deref(), None).await?;
            total += p.objects.iter().map(|o| o.size).sum::<u64>();
            token = p.next_continuation_token;
            if !p.is_truncated || token.is_none() { break; }
        }
        if total == 0 { return Err(s3jet_core::S3JetError::Aborted("empty du".into())); }
        Ok(())
    }).await?);
    let e = engine.clone();
    rows.push(time_row("sync_copy_1000x4KiB", bytes4 as u64, 1000, async move {
        let filter = s3jet_core::FilterEngine::default();
        let src = SyncEndpoint::S3 { bucket: "bench".into(), prefix: "small/".into() };
        let dst = SyncEndpoint::S3 { bucket: "bench-sync".into(), prefix: "copied/".into() };
        sync(&e, &src, &dst, &filter, SyncOptions { delete: false, mode: SyncMode::SizeOnly, follow_symlinks: true, dry_run: false, ..SyncOptions::default() }).await.map(|_| ())
    }).await?);
    let keys: Vec<s3jet_s3::DeleteTarget> = (0..1000).map(|i| s3jet_s3::DeleteTarget::new(format!("small/{i:06}.bin"))).collect();
    let e = engine.clone();
    rows.push(time_row("rm_1000x4KiB", 0, 1000, async move { delete_objects_pipelined(e.client.clone(), "bench", keys, workers, None).await.map(|_| ()) }).await?);

    let bytes64 = 1000usize * 65536;
    let medium_objects = bench_objects(1000, 65536);
    let e = engine.clone();
    rows.push(time_row("upload_1000x64KiB", bytes64 as u64, 1000, async move { put_many(e, "bench", "medium/", medium_objects, workers).await.map(|_| ()) }).await?);
    let e = engine.clone();
    rows.push(time_row("download_1000x64KiB", bytes64 as u64, 1000, async move { get_many(e, "bench", "medium/", 1000, 65536, workers).await.map(|_| ()) }).await?);

    let large_size = 12u64 * 1024 * 1024;
    let temp = std::env::temp_dir().join(format!("s3jet-bench-large-{}", std::process::id()));
    tokio::fs::write(&temp, vec![3u8; large_size as usize]).await?;
    let e = engine.clone();
    let temp_up = temp.clone();
    rows.push(time_row("multipart_upload_12MiB", large_size, 1, async move { e.upload_file(temp_up, "bench", "large.bin").await.map(|_| ()) }).await?);
    let download_path = std::env::temp_dir().join(format!("s3jet-bench-large-download-{}", std::process::id()));
    let e = engine.clone();
    let dp = download_path.clone();
    rows.push(time_row("multipart_download_12MiB", large_size, 1, async move { e.download_object("bench", "large.bin", dp, Some(large_size), None).await.map(|_| ()) }).await?);
    let _ = tokio::fs::remove_file(&temp).await;
    let _ = tokio::fs::remove_file(&download_path).await;

    println!("\nbenchmark                         wall_ms      MiB/s       ops/s   peak_mem_mib");
    for row in rows {
        let secs = row.elapsed.as_secs_f64().max(0.000001);
        let mib_s = row.bytes as f64 / 1024.0 / 1024.0 / secs;
        let ops_s = row.ops as f64 / secs;
        println!("{:<32} {:>10.2} {:>11.2} {:>11.2} {:>13.2}", row.name, row.elapsed.as_secs_f64() * 1000.0, mib_s, ops_s, row.peak_mem as f64 / 1024.0 / 1024.0);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExternalTool {
    S3jet,
    S5cmd,
    S3cmd,
}

impl ExternalTool {
    fn name(self) -> &'static str {
        match self {
            Self::S3jet => "s3jet",
            Self::S5cmd => "s5cmd",
            Self::S3cmd => "s3cmd",
        }
    }

    fn all() -> [Self; 3] {
        [Self::S3jet, Self::S5cmd, Self::S3cmd]
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CompareOp {
    Upload,
    Download,
    Ls,
    Du,
    Sync,
    Rm,
}

impl CompareOp {
    fn name(self) -> &'static str {
        match self {
            Self::Upload => "upload",
            Self::Download => "download",
            Self::Ls => "ls",
            Self::Du => "du",
            Self::Sync => "sync",
            Self::Rm => "rm",
        }
    }
}

struct ExternalRun {
    elapsed: Duration,
    peak_mem: u64,
    stdout: String,
}

struct PeakSampler {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<u64>>,
}

impl PeakSampler {
    fn start(pid: u32) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_thread = stop.clone();
        let handle = std::thread::spawn(move || {
            #[cfg(windows)]
            {
                use windows_sys::Win32::Foundation::CloseHandle;
                use windows_sys::Win32::System::ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS};
                use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION};
                let mut peak = 0u64;
                unsafe {
                    let process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
                    if process.is_null() {
                        return 0;
                    }
                    while !stop_thread.load(Ordering::Relaxed) {
                        let mut info: PROCESS_MEMORY_COUNTERS = std::mem::zeroed();
                        info.cb = std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
                        if GetProcessMemoryInfo(process, &mut info, info.cb) != 0 {
                            peak = peak.max(info.PeakWorkingSetSize as u64);
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    CloseHandle(process);
                }
                peak
            }
            #[cfg(not(windows))]
            {
                let _ = stop_thread;
                0
            }
        });
        Self { stop, handle: Some(handle) }
    }

    fn finish(mut self) -> u64 {
        self.stop.store(true, Ordering::Relaxed);
        self.handle.take().and_then(|h| h.join().ok()).unwrap_or(0)
    }
}

fn bench_tools_dir() -> PathBuf {
    std::env::var_os("S3JET_BENCH_TOOLS_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(r"C:\Users\vashi\AppData\Local\Temp\s3jet-bench-tools"))
}

fn s3jet_exe() -> Result<PathBuf> {
    let exe = std::env::current_exe()?
        .parent()
        .ok_or_else(|| s3jet_core::S3JetError::Aborted("benchmark executable has no parent directory".into()))?
        .join(if cfg!(windows) { "s3jet.exe" } else { "s3jet" });
    if exe.exists() { Ok(exe) } else { Err(s3jet_core::S3JetError::Aborted(format!("s3jet executable not found at {}", exe.display()))) }
}

fn run_external(tool: ExternalTool, args: &[String], cwd: &Path, timeout: Duration) -> Result<ExternalRun> {
    let tools = bench_tools_dir();
    let mut command = match tool {
        ExternalTool::S3jet => Command::new(s3jet_exe()?),
        ExternalTool::S5cmd => Command::new(tools.join(if cfg!(windows) { "s5cmd.exe" } else { "s5cmd" })),
        ExternalTool::S3cmd => {
            let mut c = Command::new("python");
            c.arg(tools.join("s3cmd-pkg").join("bin").join("s3cmd"));
            c.env("PYTHONPATH", tools.join("s3cmd-pkg"));
            c
        }
    };
    command
        .args(args)
        .current_dir(cwd)
        .env("AWS_ACCESS_KEY_ID", "bench")
        .env("AWS_SECRET_ACCESS_KEY", "bench")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_DEFAULT_REGION", "us-east-1")
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let start = Instant::now();
    let mut child = command.spawn()?;
    let mut stdout_reader = child.stdout.take().map(|mut pipe| {
        std::thread::spawn(move || {
            let mut output = String::new();
            let _ = pipe.read_to_string(&mut output);
            output
        })
    });
    let mut stderr_reader = child.stderr.take().map(|mut pipe| {
        std::thread::spawn(move || {
            let mut output = String::new();
            let _ = pipe.read_to_string(&mut output);
            output
        })
    });
    let sampler = PeakSampler::start(child.id());
    loop {
        if let Some(status) = child.try_wait()? {
            let elapsed = start.elapsed();
            let peak_mem = sampler.finish();
            if status.success() {
                let stdout = stdout_reader.take().and_then(|h| h.join().ok()).unwrap_or_default();
                let _ = stderr_reader.take().and_then(|h| h.join().ok());
                return Ok(ExternalRun { elapsed, peak_mem, stdout });
            }
            let _ = stdout_reader.take().and_then(|h| h.join().ok());
            let stderr = stderr_reader.take().and_then(|h| h.join().ok()).unwrap_or_default();
            return Err(s3jet_core::S3JetError::Aborted(format!("{} failed with {status}: {}", tool.name(), stderr.trim())));
        }
        if start.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            let _ = sampler.finish();
            let _ = stdout_reader.take().and_then(|h| h.join().ok());
            let _ = stderr_reader.take().and_then(|h| h.join().ok());
            return Err(s3jet_core::S3JetError::Aborted(format!("{} timed out after {:?}", tool.name(), timeout)));
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn dataset_byte(object_index: usize, offset: usize) -> u8 {
    let mut x = ((offset as u64) + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ (((object_index as u64) + 1).wrapping_mul(0xbf58_476d_1ce4_e5b9));
    x ^= x >> 29;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 32;
    (x as u8) | 1
}

fn dataset_sample_positions(size: usize) -> Vec<usize> {
    if size == 0 {
        Vec::new()
    } else {
        vec![0, size / 2, size - 1]
    }
}

fn verify_file_sample(path: &Path, object_index: usize, size: usize) -> Result<bool> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(_) => return Ok(false),
    };
    if file.metadata()?.len() != size as u64 {
        return Ok(false);
    }
    for position in dataset_sample_positions(size) {
        file.seek(SeekFrom::Start(position as u64))?;
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte)?;
        if byte[0] != dataset_byte(object_index, position) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn write_dataset(dir: &Path, count: usize, size: usize) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let mut present = 0usize;
    if dir.exists() {
        for i in 0..count {
            if verify_file_sample(&dir.join(format!("f{i:06}.bin")), i, size)? {
                present += 1;
            }
        }
    }
    if present == count {
        return Ok(());
    }
    use std::io::Write;
    let mut chunk = vec![0u8; (1024 * 1024).min(size.max(1))];
    for i in 0..count {
        let path = dir.join(format!("f{i:06}.bin"));
        let mut file = std::fs::File::create(&path)?;
        let mut offset = 0usize;
        while offset < size {
            let len = chunk.len().min(size - offset);
            for (index, byte) in chunk[..len].iter_mut().enumerate() {
                *byte = dataset_byte(i, offset + index);
            }
            file.write_all(&chunk[..len])?;
            offset += len;
        }
    }
    Ok(())
}

fn local_stats(dir: &Path) -> Result<(u64, u64)> {
    let mut count = 0u64;
    let mut bytes = 0u64;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            count += 1;
            bytes += entry.metadata()?.len();
        }
    }
    Ok((count, bytes))
}

fn verify_local_dataset(dir: &Path, count: usize, size: usize) -> Result<()> {
    let mut entries = std::fs::read_dir(dir)?
        .map(|entry| entry.map(|e| e.file_name().to_string_lossy().into_owned()))
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort();
    let expected: Vec<String> = (0..count).map(|i| format!("f{i:06}.bin")).collect();
    if entries != expected {
        return Err(s3jet_core::S3JetError::Aborted(format!("download file names differ: got {} entries, expected {count}", entries.len())));
    }
    for i in 0..count {
        if !verify_file_sample(&dir.join(format!("f{i:06}.bin")), i, size)? {
            return Err(s3jet_core::S3JetError::Aborted(format!("download content verification failed for f{i:06}.bin")));
        }
    }
    Ok(())
}

async fn verify_remote_sample(client: &S3Client, bucket: &str, prefix: &str, count: usize, size: usize) -> Result<()> {
    if count == 0 || size == 0 {
        return Ok(());
    }
    for object_index in [0usize, count / 2, count - 1] {
        let key = format!("{prefix}f{object_index:06}.bin");
        for position in dataset_sample_positions(size) {
            let out = client.get_object_range(bucket, &key, position as u64, position as u64, None).await?;
            if out.data.len() != 1 || out.data[0] != dataset_byte(object_index, position) {
                return Err(s3jet_core::S3JetError::Aborted(format!("remote content verification failed for {key} at byte {position}")));
            }
        }
    }
    Ok(())
}

async fn remote_stats(client: &S3Client, bucket: &str, prefix: &str) -> Result<(u64, u64)> {
    let mut count = 0u64;
    let mut bytes = 0u64;
    let mut token = None;
    loop {
        let page = client.list_objects_v2(bucket, prefix, None, Some(1000), token.as_deref(), None).await?;
        count += page.objects.len() as u64;
        bytes += page.objects.iter().map(|o| o.size).sum::<u64>();
        token = page.next_continuation_token;
        if !page.is_truncated || token.is_none() { break; }
    }
    Ok((count, bytes))
}

async fn clear_prefix(client: &S3Client, bucket: &str, prefix: &str) -> Result<()> {
    let mut keys = Vec::new();
    let mut token = None;
    loop {
        let page = client.list_objects_v2(bucket, prefix, None, Some(1000), token.as_deref(), None).await?;
        keys.extend(page.objects.into_iter().map(|o| s3jet_s3::DeleteTarget::new(o.key)));
        token = page.next_continuation_token;
        if !page.is_truncated || token.is_none() { break; }
    }
    if !keys.is_empty() {
        delete_objects_pipelined(Arc::new(client.clone()), bucket, keys, 128, None).await?;
    }
    Ok(())
}

fn first_decimal_u64(text: &str) -> Option<u64> {
    let token = text.split_whitespace().find(|token| token.chars().next().is_some_and(|c| c.is_ascii_digit()))?;
    let digits: String = token.chars().filter(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

fn endpoint_host(endpoint: &str) -> String {
    endpoint.trim_start_matches("http://").trim_start_matches("https://").trim_end_matches('/').to_string()
}

fn write_s3cmd_config(path: &Path, endpoint: &str) -> Result<()> {
    let cfg = format!(
        "[default]\naccess_key = bench\nsecret_key = bench\nhost_base = {}\nhost_bucket = {}\nuse_https = False\nsignature_v2 = True\nuse_mime_magic = False\ncheck_ssl_certificate = False\ncheck_ssl_hostname = False\n",
        endpoint_host(endpoint),
        endpoint_host(endpoint)
    );
    std::fs::write(path, cfg)?;
    Ok(())
}

fn compare_args(tool: ExternalTool, op: CompareOp, endpoint: &str, bucket: &str, count: usize, tuned_c16: bool, s3cmd_config: &Path) -> Vec<String> {
    let remote = format!("s3://{bucket}/data/");
    let remote_wildcard = format!("{remote}*");
    let src = if tool == ExternalTool::S5cmd {
        format!("s3://{bucket}/src/*")
    } else {
        format!("s3://{bucket}/src/")
    };
    let dst = format!("s3://{bucket}/dst/");
    let mut args = Vec::new();
    match tool {
        ExternalTool::S3jet => {
            args.extend(["--endpoint-url".into(), endpoint.into(), "--numworkers".into(), "256".into()]);
        }
        ExternalTool::S5cmd => {
            args.extend(["--endpoint-url".into(), endpoint.into()]);
        }
        ExternalTool::S3cmd => {
            args.extend([format!("--config={}", s3cmd_config.display()), "--force".into()]);
        }
    }
    match (tool, op) {
        (_, CompareOp::Upload) => {
            args.push(if tool == ExternalTool::S3cmd { "put" } else { "cp" }.into());
            if tuned_c16 && tool != ExternalTool::S3cmd {
                args.push("--concurrency".into());
                args.push("16".into());
            }
            if tool == ExternalTool::S3cmd {
                // Match shell-expanded invocation on Windows: s3cmd expects the shell to expand '*'
                // and therefore receives the equivalent explicit file list here.
                for i in 0..count {
                    args.push(format!("f{i:06}.bin"));
                }
            } else {
                args.push("*".into());
            }
            args.push(remote);
        }
        (_, CompareOp::Download) => {
            args.push(if tool == ExternalTool::S3cmd { "get" } else { "cp" }.into());
            if tuned_c16 && tool != ExternalTool::S3cmd {
                args.push("--concurrency".into());
                args.push("16".into());
            }
            if tool == ExternalTool::S3jet { args.push("--recursive".into()); }
            args.push(remote_wildcard);
            args.push(".".into());
        }
        (_, CompareOp::Ls) => {
            args.push("ls".into());
            args.push(remote_wildcard);
        }
        (_, CompareOp::Du) => {
            args.push("du".into());
            args.push(remote);
        }
        (_, CompareOp::Sync) => {
            args.push("sync".into());
            args.push(if tool == ExternalTool::S3cmd { "--no-check-md5".into() } else { "--size-only".into() });
            args.push(src);
            args.push(dst);
        }
        (_, CompareOp::Rm) => {
            args.push(if tool == ExternalTool::S3cmd { "del" } else { "rm" }.into());
            if tool == ExternalTool::S3jet { args.push("--recursive".into()); }
            args.push(remote_wildcard);
        }
    }
    args
}

async fn seed_remote(engine: &Arc<TransferEngine>, dataset: &Path, bucket: &str, prefix: &str, count: usize, size: usize) -> Result<()> {
    if count == 1 {
        let file = dataset.join("f000000.bin");
        engine.upload_file(file, bucket, &format!("{prefix}f000000.bin")).await?;
    } else {
        let mut tasks = FuturesUnordered::new();
        let mut next = 0usize;
        while next < count || !tasks.is_empty() {
            while next < count && tasks.len() < 32 {
                let client = engine.client.clone();
                let bucket = bucket.to_string();
                let key = format!("{prefix}f{next:06}.bin");
                let data = Bytes::from(std::fs::read(dataset.join(format!("f{next:06}.bin")))?);
                tasks.push(tokio::spawn(async move { client.put_object(&bucket, &key, data, None, &[]).await }));
                next += 1;
            }
            let Some(joined) = tasks.next().await else { break };
            joined.map_err(|e| s3jet_core::S3JetError::Io(std::io::Error::other(e.to_string())))??;
        }
    }
    debug_assert!(size > 0);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn measure_compare_op(
    tool: ExternalTool,
    op: CompareOp,
    label: &str,
    trial: usize,
    engine: &Arc<TransferEngine>,
    endpoint: &str,
    dataset: &Path,
    count: usize,
    size: usize,
    tuned_c16: bool,
    scratch: &Path,
    s3cmd_config: &Path,
) -> Result<ExternalRun> {
    let bucket = format!("cmp-{}-{}-{}-{}", tool.name(), op.name(), label, trial).replace('_', "-").to_ascii_lowercase();
    engine.client.create_bucket(&bucket).await?;
    match op {
        CompareOp::Upload => {}
        CompareOp::Sync => seed_remote(engine, dataset, &bucket, "src/", count, size).await?,
        _ => seed_remote(engine, dataset, &bucket, "data/", count, size).await?,
    }

    let run_dir = scratch.join(format!("{}-{}-{}-{}", tool.name(), op.name(), label, trial));
    if run_dir.exists() { std::fs::remove_dir_all(&run_dir)?; }
    std::fs::create_dir_all(&run_dir)?;
    let cwd = if op == CompareOp::Upload { dataset } else { &run_dir };
    let args = compare_args(tool, op, endpoint, &bucket, count, tuned_c16, s3cmd_config);
    let timeout = if size >= 1024 * 1024 { Duration::from_secs(900) } else { Duration::from_secs(240) };
    let result = run_external(tool, &args, cwd, timeout);

    let expected_bytes = (count * size) as u64;
    let verification: Result<ExternalRun> = async {
        match (result, op) {
        (Ok(run), CompareOp::Upload) => {
            let (n, b) = remote_stats(&engine.client, &bucket, "data/").await?;
            if n != count as u64 || b != expected_bytes {
                Err(s3jet_core::S3JetError::Aborted(format!("{} upload verification failed: objects={n} bytes={b}", tool.name())))
            } else {
                verify_remote_sample(&engine.client, &bucket, "data/", count, size).await?;
                clear_prefix(&engine.client, &bucket, "data/").await?;
                Ok(run)
            }
        }
        (Ok(run), CompareOp::Download) => {
            let (n, b) = local_stats(&run_dir)?;
            if n != count as u64 || b != expected_bytes {
                Err(s3jet_core::S3JetError::Aborted(format!("{} download verification failed: files={n} bytes={b}", tool.name())))
            } else {
                verify_local_dataset(&run_dir, count, size)?;
                clear_prefix(&engine.client, &bucket, "data/").await?;
                Ok(run)
            }
        }
        (Ok(run), CompareOp::Ls | CompareOp::Du) => {
            let (n, b) = remote_stats(&engine.client, &bucket, "data/").await?;
            if n != count as u64 || b != expected_bytes {
                Err(s3jet_core::S3JetError::Aborted(format!("{} listing verification failed: objects={n} bytes={b}", tool.name())))
            } else if op == CompareOp::Ls && run.stdout.lines().filter(|line| !line.trim().is_empty()).count() != count {
                Err(s3jet_core::S3JetError::Aborted(format!("{} ls output verification failed: {} lines", tool.name(), run.stdout.lines().count())))
            } else if op == CompareOp::Du && first_decimal_u64(&run.stdout) != Some(expected_bytes) {
                Err(s3jet_core::S3JetError::Aborted(format!("{} du output verification failed: stdout={:?}, expected {expected_bytes} bytes", tool.name(), run.stdout.trim())))
            } else {
                clear_prefix(&engine.client, &bucket, "data/").await?;
                Ok(run)
            }
        }
        (Ok(run), CompareOp::Sync) => {
            let (n, b) = remote_stats(&engine.client, &bucket, "dst/").await?;
            if n != count as u64 || b != expected_bytes {
                Err(s3jet_core::S3JetError::Aborted(format!("{} sync verification failed: objects={n} bytes={b}", tool.name())))
            } else {
                verify_remote_sample(&engine.client, &bucket, "dst/", count, size).await?;
                clear_prefix(&engine.client, &bucket, "src/").await?;
                clear_prefix(&engine.client, &bucket, "dst/").await?;
                Ok(run)
            }
        }
        (Ok(run), CompareOp::Rm) => {
            let (n, _) = remote_stats(&engine.client, &bucket, "data/").await?;
            if n != 0 {
                Err(s3jet_core::S3JetError::Aborted(format!("{} rm verification failed: {n} objects remain", tool.name())))
            } else {
                Ok(run)
            }
        }
        (Err(e), _) => Err(e),
        }
    }.await;
    if run_dir.exists() {
        std::fs::remove_dir_all(&run_dir)?;
    }
    verification
}

fn summarize_runs(runs: &[ExternalRun], bytes: u64, ops: u64) -> (f64, f64, f64, f64, f64, f64, u64) {
    let measured: Vec<f64> = runs.iter().skip(if runs.len() > 1 { 1 } else { 0 }).map(|r| r.elapsed.as_secs_f64()).collect();
    let mut sorted = measured.clone();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let median = if sorted.is_empty() {
        0.0
    } else if sorted.len() % 2 == 1 {
        sorted[sorted.len() / 2]
    } else {
        (sorted[sorted.len() / 2 - 1] + sorted[sorted.len() / 2]) / 2.0
    };
    let mean = if measured.is_empty() { 0.0 } else { measured.iter().sum::<f64>() / measured.len() as f64 };
    let mib_s = if median > 0.0 { bytes as f64 / 1024.0 / 1024.0 / median } else { 0.0 };
    let ops_s = if median > 0.0 { ops as f64 / median } else { 0.0 };
    let min = sorted.first().copied().unwrap_or(0.0);
    let max = sorted.last().copied().unwrap_or(0.0);
    let peak = runs.iter().map(|r| r.peak_mem).max().unwrap_or(0);
    (median * 1000.0, mean * 1000.0, min * 1000.0, max * 1000.0, mib_s, ops_s, peak)
}

async fn compare() -> Result<()> {
    let server = MockS3Server::start().await?;
    let endpoint = server.endpoint.clone();
    println!("mock_s3={endpoint}");
    let engine = make_engine(&endpoint, 256).await?;
    let root = std::env::temp_dir().join(format!("s3jet-compare-{}", std::process::id()));
    std::fs::create_dir_all(&root)?;
    let s3cmd_config = root.join("s3cmd.cfg");
    write_s3cmd_config(&s3cmd_config, &endpoint)?;

    let small = root.join("small");
    let medium = root.join("medium");
    let one_mib = root.join("one-mib");
    let large = root.join("large");
    write_dataset(&small, 1000, 4 * 1024)?;
    write_dataset(&medium, 1000, 64 * 1024)?;
    write_dataset(&one_mib, 1000, 1024 * 1024)?;
    write_dataset(&large, 1, 512 * 1024 * 1024)?;

    println!("cold_startup");
    let mut cold_medians = BTreeMap::new();
    for tool in ExternalTool::all() {
        let args = match tool {
            ExternalTool::S3jet => vec!["--version".to_string()],
            ExternalTool::S5cmd => vec!["version".to_string()],
            ExternalTool::S3cmd => vec![format!("--config={}", s3cmd_config.display()), "--version".to_string()],
        };
        for _ in 0..5 {
            run_external(tool, &args, &root, Duration::from_secs(20))?;
        }
        let mut times = Vec::new();
        let mut peak = 0u64;
        for _ in 0..15 {
            let run = run_external(tool, &args, &root, Duration::from_secs(20))?;
            times.push(run.elapsed.as_secs_f64() * 1000.0);
            peak = peak.max(run.peak_mem);
        }
        times.sort_by(|a, b| a.total_cmp(b));
        let median = times[times.len() / 2];
        cold_medians.insert(tool.name(), median);
        println!("  {:<8} median_ms={:.2} mean_ms={:.2} peak_mem_mib={:.2}", tool.name(), median, times.iter().sum::<f64>() / times.len() as f64, peak as f64 / 1024.0 / 1024.0);
    }
    if let (Some(s3jet), Some(s5cmd), Some(s3cmd)) = (cold_medians.get("s3jet"), cold_medians.get("s5cmd"), cold_medians.get("s3cmd")) {
        println!("  speedup  s3jet_vs_s5cmd={:.2}x s3jet_vs_s3cmd={:.2}x", *s5cmd / *s3jet, *s3cmd / *s3jet);
    }

    let mut results: BTreeMap<String, Vec<ExternalRun>> = BTreeMap::new();
    let workloads = [
        ("1000x4KiB", small.as_path(), 1000usize, 4 * 1024usize, false, vec![CompareOp::Upload, CompareOp::Download, CompareOp::Ls, CompareOp::Du, CompareOp::Sync, CompareOp::Rm]),
        ("1000x64KiB", medium.as_path(), 1000, 64 * 1024, false, vec![CompareOp::Upload, CompareOp::Download, CompareOp::Rm]),
        ("1000x1MiB", one_mib.as_path(), 1000, 1024 * 1024, false, vec![CompareOp::Upload, CompareOp::Download, CompareOp::Rm]),
        ("1x512MiB", large.as_path(), 1, 512 * 1024 * 1024, false, vec![CompareOp::Upload, CompareOp::Download, CompareOp::Rm]),
        ("1x512MiB-c16", large.as_path(), 1, 512 * 1024 * 1024, true, vec![CompareOp::Upload, CompareOp::Download]),
    ];
    for (label, dataset, count, size, tuned_c16, ops) in workloads {
        for op in ops {
            for trial in 0..4 {
                let mut tools = ExternalTool::all().to_vec();
                let rotation = trial % tools.len();
                tools.rotate_left(rotation);
                for tool in tools {
                    if tuned_c16 && tool == ExternalTool::S3cmd { continue; }
                    println!("running {} {} {} trial {}", label, op.name(), tool.name(), trial);
                    let _ = std::io::stdout().flush();
                    let run = measure_compare_op(tool, op, label, trial, &engine, &endpoint, dataset, count, size, tuned_c16, &root, &s3cmd_config).await?;
                    results.entry(format!("{label} {} {}", op.name(), tool.name())).or_default().push(run);
                }
            }
        }
    }

    println!("\ncomparison                         tool       median_ms    mean_ms      min_ms      max_ms      MiB/s       ops/s   peak_mem_mib");
    let mut medians: BTreeMap<(String, String), BTreeMap<String, f64>> = BTreeMap::new();
    for (key, runs) in &results {
        let mut parts = key.split(' ');
        let label = parts.next().unwrap_or("");
        let op = parts.next().unwrap_or("");
        let tool = parts.next().unwrap_or("");
        let (count, size) = if label.starts_with("1x512MiB") { (1u64, 512u64 * 1024 * 1024) } else if label == "1000x1MiB" { (1000, 1024 * 1024) } else if label == "1000x64KiB" { (1000, 64 * 1024) } else { (1000, 4 * 1024) };
        let data_bytes = match op { "ls" | "rm" => 0, _ => count * size };
        let (median, mean, min, max, mib_s, ops_s, peak) = summarize_runs(runs, data_bytes, count);
        medians.entry((label.to_string(), op.to_string())).or_default().insert(tool.to_string(), median);
        println!("{:<32} {:<10} {:>10.2} {:>10.2} {:>10.2} {:>10.2} {:>11.2} {:>11.2} {:>13.2}", format!("{label} {op}"), tool, median, mean, min, max, mib_s, ops_s, peak as f64 / 1024.0 / 1024.0);
    }

    println!("\nworkload                         s3jet_vs_s5cmd   s3jet_vs_s3cmd");
    for ((label, op), tools) in medians {
        let Some(s3jet) = tools.get("s3jet") else { continue };
        let s5 = tools.get("s5cmd").map(|x| *x / *s3jet).unwrap_or(0.0);
        let s3cmd = tools.get("s3cmd").map(|x| *x / *s3jet).unwrap_or(0.0);
        println!("{:<32} {:>13.2}x {:>14.2}x", format!("{label} {op}"), s5, s3cmd);
    }

    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() >= 3 && args[1] == "--serve" {
        match MockS3Server::start_addr(&args[2]).await {
            Ok(server) => {
                println!("{}", server.endpoint);
                let _ = std::io::stdout().flush();
                std::future::pending::<()>().await;
            }
            Err(e) => {
                eprintln!("server failed: {e}");
                std::process::exit(1);
            }
        }
    }
    if args.len() >= 2 && args[1] == "--compare" {
        if let Err(e) = compare().await {
            eprintln!("compare failed: {e}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(e) = bench().await {
        eprintln!("benchmark failed: {e}");
        std::process::exit(1);
    }
}
