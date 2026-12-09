fn main() {
    let argv: Vec<String> = std::env::args().collect();
    if let Some(code) = s3jet_cli::fast_path(&argv) {
        std::process::exit(code);
    }
    let worker_threads = std::env::var("S3JET_RUNTIME_THREADS").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(4);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads.max(1))
        .enable_all()
        .build()
        .expect("failed to create Tokio runtime");
    let task = runtime.spawn(s3jet_cli::main_async(argv));
    let code = runtime.block_on(task).unwrap_or(101);
    std::process::exit(code);
}
