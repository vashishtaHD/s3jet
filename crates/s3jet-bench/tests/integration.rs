use bytes::Bytes;
use s3jet_bench::MockS3Server;
use s3jet_cli::main_async;
use s3jet_core::{Credentials, ProviderCapabilities, Result, sanitize_relative_path};
use s3jet_engine::{BufferPool, SyncEndpoint, SyncOptions, TransferEngine, TransferOptions, delete_objects_pipelined, sync};
use s3jet_s3::{S3Client, S3ClientConfig, TransportConfig};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);
static CURRENT_DIR_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn unique(prefix: &str) -> String {
    format!("{}-{}-{}", prefix, std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed))
}

fn tempdir(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("s3jet-it-{name}-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    std::fs::create_dir_all(&p).unwrap();
    p
}

async fn cli(endpoint: &str, args: &[&str]) -> i32 {
    let mut argv = vec!["s3jet".to_string(), "--endpoint-url".into(), endpoint.into(), "--no-sign-request".into()];
    argv.extend(args.iter().map(|s| s.to_string()));
    main_async(argv).await
}

async fn cli_signed(endpoint: &str, args: &[&str]) -> i32 {
    let dir = tempdir("creds");
    let creds = dir.join("credentials");
    std::fs::write(&creds, "[default]\naws_access_key_id=test\naws_secret_access_key=test\n").unwrap();
    let mut argv = vec!["s3jet".to_string(), "--endpoint-url".into(), endpoint.into(), "--credentials-file".into(), creds.to_string_lossy().into_owned()];
    argv.extend(args.iter().map(|s| s.to_string()));
    main_async(argv).await
}

async fn client(endpoint: &str) -> Result<Arc<S3Client>> {
    Ok(Arc::new(S3Client::new(S3ClientConfig {
        endpoint_url: Some(endpoint.into()),
        region: "us-east-1".into(),
        credentials: Some(Credentials::new("test", "test")),
        max_retries: 2,
        provider: ProviderCapabilities::for_endpoint(Some(endpoint)),
        transport: TransportConfig::default(),
        ..S3ClientConfig::default()
    })?))
}

async fn engine(endpoint: &str, part_mib: u64) -> Result<Arc<TransferEngine>> {
    let c = client(endpoint).await?;
    Ok(Arc::new(TransferEngine::new(
        c,
        BufferPool::new(128 * 1024 * 1024),
        TransferOptions { part_size: Some(part_mib * 1024 * 1024), numworkers: 32, ..TransferOptions::default() },
    )))
}

#[tokio::test(flavor = "multi_thread")]
async fn all_basic_commands_lifecycle() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("basic");
    let uri = format!("s3://{b}");
    assert_eq!(cli(&server.endpoint, &["mb", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["ls", "s3://"]).await, 0);

    let dir = tempdir("basic");
    let file = dir.join("hello.txt");
    std::fs::write(&file, b"hello world\n").unwrap();
    let dest = format!("s3://{b}/hello.txt");
    assert_eq!(cli(&server.endpoint, &["cp", file.to_str().unwrap(), &dest]).await, 0);
    assert_eq!(cli(&server.endpoint, &["ls", &format!("s3://{b}/")]).await, 0);
    assert_eq!(cli(&server.endpoint, &["cat", &dest]).await, 0);
    assert_eq!(cli(&server.endpoint, &["head", &dest]).await, 0);
    assert_eq!(cli(&server.endpoint, &["du", &format!("s3://{b}/")]).await, 0);
    assert_eq!(cli_signed(&server.endpoint, &["presign", &dest]).await, 0);

    assert_eq!(cli(&server.endpoint, &["cp", &dest, &format!("s3://{b}/copy.txt")]).await, 0);
    assert_eq!(cli(&server.endpoint, &["mv", &format!("s3://{b}/copy.txt"), &format!("s3://{b}/moved.txt")]).await, 0);
    assert!(server.state.buckets.get(&b).unwrap().objects.contains_key("moved.txt"));
    assert!(!server.state.buckets.get(&b).unwrap().objects.contains_key("copy.txt"));

    server.put_object(&b, "select.jsonl", "{\"a\":1}\n");
    assert_eq!(cli(&server.endpoint, &["select", "--query", "select * from s3object", &format!("s3://{b}/select.jsonl")]).await, 0);

    assert_eq!(cli(&server.endpoint, &["bucket-version", "set", &uri, "enabled"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["bucket-version", "show", &uri]).await, 0);
    assert!(server.state.buckets.get(&b).unwrap().objects.contains_key("moved.txt"));
    assert_eq!(cli(&server.endpoint, &["rm", &format!("s3://{b}/moved.txt")]).await, 0);
    assert_eq!(cli(&server.endpoint, &["rm", &format!("s3://{b}/*")]).await, 0);
    assert_eq!(cli(&server.endpoint, &["rb", &uri]).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_upload_download_and_copy() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("multipart");
    server.create_bucket(&b);
    let e = engine(&server.endpoint, 5).await.unwrap();
    let dir = tempdir("multipart");
    let src = dir.join("large.bin");
    let data = vec![42u8; 6 * 1024 * 1024 + 17];
    std::fs::write(&src, &data).unwrap();
    e.upload_file(src, &b, "large.bin").await.unwrap();
    let stored = server.state.buckets.get(&b).unwrap().objects.get("large.bin").unwrap().clone();
    assert_eq!(stored.data.len(), data.len());
    assert!(stored.etag.contains('-'));

    let dst = dir.join("download.bin");
    e.download_object(&b, "large.bin", dst.clone(), Some(data.len() as u64), Some(&stored.etag)).await.unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), data);

    e.copy_object(&b, "large.bin", &b, "large-copy.bin").await.unwrap();
    assert_eq!(server.state.buckets.get(&b).unwrap().objects.get("large-copy.bin").unwrap().data.len(), data.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn wildcard_filters_run_and_sync_delete_safety() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("syncit");
    assert_eq!(cli(&server.endpoint, &["mb", &format!("s3://{b}")]).await, 0);
    let dir = tempdir("syncsrc");
    std::fs::create_dir_all(dir.join("nested")).unwrap();
    std::fs::write(dir.join("a.txt"), b"a").unwrap();
    std::fs::write(dir.join("nested").join("b.log"), b"b").unwrap();

    let batch = dir.join("commands.txt");
    std::fs::write(&batch, format!("cp '{}' s3://{b}/a.txt\ncp '{}' s3://{b}/nested/b.log\n", dir.join("a.txt").display(), dir.join("nested").join("b.log").display())).unwrap();
    assert_eq!(cli(&server.endpoint, &["run", batch.to_str().unwrap()]).await, 0);
    assert_eq!(cli(&server.endpoint, &["ls", &format!("s3://{b}/nested/*"), "--include", "*.log"]).await, 0);

    server.put_object(&b, "delete-me.txt", "x");
    server.put_object(&b, "keep.txt", "x");
    let code = cli(&server.endpoint, &["sync", dir.to_str().unwrap(), &format!("s3://{b}/"), "--delete", "--exclude", "keep.txt", "--size-only"]).await;
    assert_eq!(code, 0);
    let bucket = server.state.buckets.get(&b).unwrap();
    assert!(bucket.objects.contains_key("keep.txt"), "excluded destination key must survive --delete");
    assert!(!bucket.objects.contains_key("delete-me.txt"));
    drop(bucket);

    let guard_bucket = unique("syncguard");
    server.create_bucket(&guard_bucket);
    server.put_object(&guard_bucket, "do-not-delete.txt", "x");
    let code = cli(&server.endpoint, &["sync", "s3://missing-source-bucket/", &format!("s3://{guard_bucket}/"), "--delete"]).await;
    assert_ne!(code, 0);
    assert!(server.state.buckets.get(&guard_bucket).unwrap().objects.contains_key("do-not-delete.txt"));
}

#[tokio::test(flavor = "multi_thread")]
async fn pipe_select_versioning_and_versions_listing() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("objects");
    server.create_bucket(&b);
    let e = engine(&server.endpoint, 5).await.unwrap();
    e.pipe_upload(Bytes::from("{\"x\":1}\n"), &b, "pipe.jsonl").await.unwrap();
    assert_eq!(server.state.buckets.get(&b).unwrap().objects.get("pipe.jsonl").unwrap().data.as_ref(), b"{\"x\":1}\n");
    let selected = e.client.select_object_content(&b, "pipe.jsonl", "select * from s3object", "json", "json").await.unwrap();
    assert_eq!(selected.records, b"{\"x\":1}\n");
    assert!(selected.events.iter().any(|ev| matches!(ev, s3jet_s3::SelectEvent::End)));
    e.client.put_bucket_versioning(&b, true).await.unwrap();
    assert_eq!(e.client.get_bucket_versioning(&b).await.unwrap(), "Enabled");
    let versions = e.client.list_object_versions(&b, "").await.unwrap();
    assert_eq!(versions.objects.len(), 1);
    assert_eq!(e.client.detect_bucket_region(&b).await.unwrap().as_deref(), Some("us-east-1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn fault_injection_cases() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("faults");
    server.create_bucket(&b);
    let e = engine(&server.endpoint, 5).await.unwrap();
    server.put_object(&b, "src.txt", "abc");

    server.faults().embedded_error_copy.store(true, Ordering::Relaxed);
    assert!(e.client.copy_object(&b, "src.txt", &b, "dst.txt").await.is_err());
    server.faults().embedded_error_copy.store(false, Ordering::Relaxed);
    e.client.copy_object(&b, "src.txt", &b, "dst.txt").await.unwrap();

    server.faults().slow_down_remaining.store(1, Ordering::Relaxed);
    e.client.put_object(&b, "retry.txt", Bytes::from("ok"), None, &[]).await.unwrap();

    server.faults().partial_delete.store(true, Ordering::Relaxed);
    let st = delete_objects_pipelined(e.client.clone(), &b, vec!["src.txt".into(), "dst.txt".into()], 8, None).await.unwrap();
    assert_eq!(st.errors.len(), 1);
    server.faults().partial_delete.store(false, Ordering::Relaxed);

    server.faults().embedded_error_complete.store(true, Ordering::Relaxed);
    let big = vec![1u8; 6 * 1024 * 1024];
    assert!(e.pipe_upload(Bytes::from(big), &b, "big.bin").await.is_err());
    server.faults().embedded_error_complete.store(false, Ordering::Relaxed);

    server.put_object(&b, "range.bin", vec![9u8; 6 * 1024 * 1024]);
    server.faults().change_etag_mid_range.store(true, Ordering::Relaxed);
    assert!(e.cat_object(&b, "range.bin").await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn path_traversal_and_empty_bucket_semantics() {
    for path in ["../evil", "a/../../evil", "C:/evil", "NUL", "evil/../x"] {
        assert!(sanitize_relative_path(path).is_err());
    }
    let server = MockS3Server::start().await.unwrap();
    let b = unique("empty");
    assert_eq!(cli(&server.endpoint, &["mb", &format!("s3://{b}")]).await, 0);
    assert_eq!(cli(&server.endpoint, &["ls", &format!("s3://{b}/")]).await, 0);
    assert_ne!(cli(&server.endpoint, &["ls", "s3://definitely-missing-bucket/"]).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn s3cmd_governance_commands_end_to_end() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("governance");
    let uri = format!("s3://{b}");
    assert_eq!(cli(&server.endpoint, &["mb", &uri]).await, 0);
    let dir = tempdir("governance");
    let file = dir.join("obj.txt");
    std::fs::write(&file, b"object-data").unwrap();
    let object = format!("s3://{b}/obj.txt");
    assert_eq!(cli(&server.endpoint, &["put", file.to_str().unwrap(), &object]).await, 0);
    let download = dir.join("downloaded.txt");
    assert_eq!(cli(&server.endpoint, &["get", &object, download.to_str().unwrap()]).await, 0);
    assert_eq!(std::fs::read(&download).unwrap(), b"object-data");
    assert_eq!(cli(&server.endpoint, &["la"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["info", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["info", &object]).await, 0);

    assert_eq!(cli(&server.endpoint, &["setpolicy", r#"{"Version":"2012-10-17","Statement":[]}"#, &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["getpolicy", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["delpolicy", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setcors", "<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["getcors", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["delcors", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setlifecycle", "<LifecycleConfiguration><Rule><ID>x</ID><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["getlifecycle", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["dellifecycle", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setnotification", "<NotificationConfiguration />", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["getnotification", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["delnotification", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["settagging", &uri, "a=1&b=2"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["gettagging", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["deltagging", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setownership", &uri, "BucketOwnerEnforced"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setblockpublicaccess", &uri, "BlockPublicAcls,IgnorePublicAcls"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["payer", &uri, "enable"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["accesslog", &uri, "--access-logging-target-bucket", &b, "--access-logging-target-prefix", "logs/"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["expire", &uri, "--expiry-days", "7", "--expiry-prefix", "tmp/"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["ws-create", &uri, "--ws-index", "index.html", "--ws-error", "error.html"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["ws-info", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["ws-delete", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setversioning", &uri, "enable"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setversioning", &uri, "disable"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["fixbucket", &uri]).await, 0);
    assert_eq!(cli(&server.endpoint, &["--dump-config"]).await, 0);

    assert_eq!(cli(&server.endpoint, &["setacl", "--acl-public", &object]).await, 0);
    assert_eq!(cli(&server.endpoint, &["modify", "--metadata", "x=1", &object]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setobjectlegalhold", "ON", &object]).await, 0);
    assert_eq!(cli(&server.endpoint, &["setobjectretention", "GOVERNANCE", "2035-01-01T00:00:00Z", &object]).await, 0);
    assert_eq!(cli(&server.endpoint, &["restore", "--restore-days", "2", "--restore-priority", "bulk", &object]).await, 0);
    assert_eq!(cli(&server.endpoint, &["multipart", &uri]).await, 0);
    assert_eq!(cli_signed(&server.endpoint, &["sign", "abc"]).await, 0);
    assert_eq!(cli_signed(&server.endpoint, &["signurl", &object, "+3600"]).await, 0);
    assert_eq!(cli(&server.endpoint, &["del", &object]).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_utilities_and_cloudfront_commands() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("cfmp");
    server.create_bucket(&b);
    let c = client(&server.endpoint).await.unwrap();
    let upload = c.create_multipart_upload(&b, "multipart.bin").await.unwrap();
    assert_eq!(cli(&server.endpoint, &["multipart", &format!("s3://{b}")]).await, 0);
    assert_eq!(cli(&server.endpoint, &["listmp", &format!("s3://{b}/multipart.bin"), &upload]).await, 0);
    assert_eq!(cli(&server.endpoint, &["abortmp", &format!("s3://{b}/multipart.bin"), &upload]).await, 0);

    let cf = ["--cf-endpoint-url", server.endpoint.as_str()];
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "cfcreate", &format!("{b}.s3.amazonaws.com")]).await, 0);
    let id = server.state.cf_distributions.iter().next().map(|x| x.key().clone()).expect("created distribution");
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "cflist"]).await, 0);
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "cfinfo", &id]).await, 0);
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "cfmodify", &id, "--disable"]).await, 0);
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "cfinval", &id, "/index.html"]).await, 0);
    let inv = server.state.cf_invalidations.iter().next().map(|x| x.key().1.clone()).expect("created invalidation");
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "cfinvalinfo", &id, &inv]).await, 0);
    let dir = tempdir("cfput");
    let file = dir.join("cf.txt");
    std::fs::write(&file, b"cf").unwrap();
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "put", "--cf-invalidate", file.to_str().unwrap(), &format!("s3://{b}/cf.txt")]).await, 0);
    assert!(server.state.cf_invalidations.iter().any(|x| x.value().iter().any(|p| p == "/cf.txt")));
    assert_eq!(cli(&server.endpoint, &[cf[0], cf[1], "cfdelete", &id]).await, 0);
}


#[tokio::test(flavor = "multi_thread")]
async fn transfer_feature_flags_end_to_end() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("features");
    let root = format!("s3://{b}/");
    assert_eq!(cli(&server.endpoint, &["mb", &format!("s3://{b}")]).await, 0);

    let dir = tempdir("feature-upload");
    std::fs::create_dir_all(dir.join("nested/empty")).unwrap();
    std::fs::write(dir.join("nested/site.css"), "body{}").unwrap();
    std::fs::write(dir.join("data.bin"), b"data").unwrap();
    let dest = format!("{root}main/");
    let extra = format!("{root}extra/");
    assert_eq!(cli(&server.endpoint, &["put", "-r", "--keep-dirs", "--add-encoding-exts", "css,js", "--add-destination", &extra, dir.to_str().unwrap(), &dest]).await, 0);
    {
        let bucket = server.state.buckets.get(&b).unwrap();
        assert!(bucket.objects.contains_key("main/nested/site.css"));
        assert!(bucket.objects.contains_key("main/nested/empty/"));
        assert!(bucket.objects.contains_key("extra/site.css") || bucket.objects.contains_key("extra/nested/site.css"));
        let css = bucket.objects.get("main/nested/site.css").unwrap();
        assert!(css.content_type.as_deref().unwrap_or_default().contains("charset=UTF-8"));
    }

    server.put_object(&b, "resume.txt", b"hello world".to_vec());
    let partial = dir.join("partial.txt");
    std::fs::write(&partial, b"hello").unwrap();
    assert_eq!(cli(&server.endpoint, &["get", "--continue", &format!("{root}resume.txt"), partial.to_str().unwrap()]).await, 0);
    assert_eq!(std::fs::read(&partial).unwrap(), b"hello world");

    let big = dir.join("big.bin");
    std::fs::write(&big, vec![7u8; 6 * 1024 * 1024]).unwrap();
    let c = client(&server.endpoint).await.unwrap();
    let upload = c.create_multipart_upload(&b, "big.bin").await.unwrap();
    let first = vec![7u8; 5 * 1024 * 1024];
    c.upload_part(&b, "big.bin", &upload, 1, Bytes::from(first)).await.unwrap();
    assert_eq!(cli(&server.endpoint, &["put", "--continue-put", "--part-size", "5", big.to_str().unwrap(), &format!("{root}big.bin")]).await, 0);
    assert!(server.state.buckets.get(&b).unwrap().objects.contains_key("big.bin"));

    assert_eq!(cli(&server.endpoint, &["put", "--limit-rate", "100m", dir.join("data.bin").to_str().unwrap(), &format!("{root}limited.bin")]).await, 0);
    let cache = dir.join("md5-cache.json");
    assert_eq!(cli(&server.endpoint, &["sync", "--check-md5", "--cache-file", cache.to_str().unwrap(), dir.to_str().unwrap(), &format!("{root}synced/")]).await, 0);
    assert!(cache.exists());

    assert_eq!(cli(&server.endpoint, &["--compat", "s3cmd", "put", "-r", dir.to_str().unwrap(), &format!("{root}shortflags/")]).await, 0);
    assert!(server.state.buckets.get(&b).unwrap().objects.contains_key("shortflags/data.bin"));
    assert_eq!(cli(&server.endpoint, &["--compat", "s5cmd", "cp", "-recursive", dir.to_str().unwrap(), &format!("{root}s5flags/")]).await, 0);
    assert!(server.state.buckets.get(&b).unwrap().objects.contains_key("s5flags/data.bin"));

    assert_eq!(cli(&server.endpoint, &["put", "--preserve", dir.join("data.bin").to_str().unwrap(), &format!("{root}preserved.bin")]).await, 0);
    assert!(server.state.buckets.get(&b).unwrap().objects.get("preserved.bin").unwrap().metadata.contains_key("s3cmd-attrs"));

    server.put_object(&b, "mvsrc/keep.txt", b"keep".to_vec());
    server.put_object(&b, "mvsrc/skip.skip", b"skip".to_vec());
    assert_eq!(cli(&server.endpoint, &["mv", "--exclude", "*.skip", &format!("{root}mvsrc/"), &format!("{root}mvdst/")]).await, 0);
    let bucket = server.state.buckets.get(&b).unwrap();
    assert!(bucket.objects.contains_key("mvdst/keep.txt"));
    assert!(!bucket.objects.contains_key("mvsrc/keep.txt"));
    assert!(bucket.objects.contains_key("mvsrc/skip.skip"));
    assert!(!bucket.objects.contains_key("mvdst/skip.skip"));
}


#[tokio::test(flavor = "multi_thread")]
async fn local_star_wildcard_upload_matches_s5cmd_flow() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("starupload");
    assert_eq!(cli(&server.endpoint, &["mb", &format!("s3://{b}")]).await, 0);
    let dir = tempdir("star-cwd");
    std::fs::write(dir.join("a.bin"), b"a").unwrap();
    std::fs::write(dir.join("b.bin"), b"bb").unwrap();
    let _guard = CURRENT_DIR_LOCK.lock().await;
    let original = std::env::current_dir().unwrap();
    std::env::set_current_dir(&dir).unwrap();
    let code = cli(&server.endpoint, &["cp", "*", &format!("s3://{b}/star/")]).await;
    std::env::set_current_dir(original).unwrap();
    assert_eq!(code, 0);
    let bucket = server.state.buckets.get(&b).unwrap();
    assert_eq!(bucket.objects.get("star/a.bin").unwrap().data.len(), 1);
    assert_eq!(bucket.objects.get("star/b.bin").unwrap().data.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_default_mode_requires_strictly_newer_source() {
    let server = MockS3Server::start().await.unwrap();
    let e = engine(&server.endpoint, 5).await.unwrap();
    let base = tempdir("sync-mtime");
    let src_root = base.join("src");
    let dst_root = base.join("dst");
    std::fs::create_dir_all(&src_root).unwrap();
    std::fs::create_dir_all(&dst_root).unwrap();
    let src = src_root.join("file.txt");
    let dst = dst_root.join("file.txt");
    std::fs::write(&src, b"new!").unwrap();
    std::fs::write(&dst, b"old!").unwrap();
    let now = std::time::SystemTime::now();
    std::fs::File::options().write(true).open(&src).unwrap().set_modified(now - std::time::Duration::from_secs(100)).unwrap();
    std::fs::File::options().write(true).open(&dst).unwrap().set_modified(now).unwrap();
    let filter = s3jet_core::FilterEngine::default();
    let st = sync(&e, &SyncEndpoint::Local { root: src_root.clone() }, &SyncEndpoint::Local { root: dst_root.clone() }, &filter, SyncOptions::default()).await.unwrap();
    assert_eq!(st.transferred, 0);
    assert_eq!(std::fs::read(&dst).unwrap(), b"old!");
    std::fs::File::options().write(true).open(&src).unwrap().set_modified(now + std::time::Duration::from_secs(100)).unwrap();
    let st = sync(&e, &SyncEndpoint::Local { root: src_root }, &SyncEndpoint::Local { root: dst_root }, &filter, SyncOptions::default()).await.unwrap();
    assert_eq!(st.transferred, 1);
    assert_eq!(std::fs::read(&dst).unwrap(), b"new!");
}

#[tokio::test(flavor = "multi_thread")]
async fn dry_run_cp_mv_and_rm_make_no_mutations() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("dryrun");
    server.create_bucket(&b);
    let dir = tempdir("dryrun");
    let file = dir.join("source.txt");
    std::fs::write(&file, b"dry-run-data").unwrap();
    let remote = format!("s3://{b}/source.txt");

    assert_eq!(cli(&server.endpoint, &["cp", "--dry-run", file.to_str().unwrap(), &remote]).await, 0);
    assert!(!server.state.buckets.get(&b).unwrap().objects.contains_key("source.txt"));

    server.put_object(&b, "source.txt", "dry-run-data");
    assert_eq!(cli(&server.endpoint, &["rm", "--dry-run", &remote]).await, 0);
    assert!(server.state.buckets.get(&b).unwrap().objects.contains_key("source.txt"));

    assert_eq!(cli(&server.endpoint, &["mv", "--dry-run", &remote, &format!("s3://{b}/moved.txt")]).await, 0);
    let bucket = server.state.buckets.get(&b).unwrap();
    assert!(bucket.objects.contains_key("source.txt"));
    assert!(!bucket.objects.contains_key("moved.txt"));
    drop(bucket);

    let local_copy = dir.join("copied.txt");
    assert_eq!(cli(&server.endpoint, &["cp", "--dry-run", file.to_str().unwrap(), local_copy.to_str().unwrap()]).await, 0);
    assert!(!local_copy.exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_to_local_mv_deletes_source_after_download() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("mvlocal");
    server.create_bucket(&b);
    server.put_object(&b, "move-me.txt", "moved bytes");
    let dir = tempdir("mvlocal");
    let code = cli(&server.endpoint, &["mv", &format!("s3://{b}/move-me.txt"), dir.to_str().unwrap()]).await;
    assert_eq!(code, 0);
    assert_eq!(std::fs::read(dir.join("move-me.txt")).unwrap(), b"moved bytes");
    assert!(!server.state.buckets.get(&b).unwrap().objects.contains_key("move-me.txt"));
}

#[tokio::test(flavor = "multi_thread")]
async fn small_pool_multipart_download_does_not_deadlock() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("pooldeadlock");
    server.create_bucket(&b);
    let data = vec![0x5au8; 12 * 1024 * 1024];
    server.put_object(&b, "large.bin", data.clone());
    let c = client(&server.endpoint).await.unwrap();
    let e = TransferEngine::new(
        c,
        BufferPool::new(2 * 1024 * 1024),
        TransferOptions { part_size: Some(5 * 1024 * 1024), concurrency: Some(1), numworkers: 4, ..TransferOptions::default() },
    );
    let dst = tempdir("pooldeadlock").join("download.bin");
    let size = data.len() as u64;
    tokio::time::timeout(std::time::Duration::from_secs(15), e.download_object(&b, "large.bin", dst.clone(), Some(size), None))
        .await
        .expect("multipart download deadlocked")
        .unwrap();
    assert_eq!(std::fs::read(dst).unwrap(), data);
}

#[tokio::test(flavor = "multi_thread")]
async fn disable_multipart_uploads_large_file_as_single_put() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("singleput");
    server.create_bucket(&b);
    let c = client(&server.endpoint).await.unwrap();
    let e = TransferEngine::new(
        c,
        BufferPool::new(32 * 1024 * 1024),
        TransferOptions { part_size: Some(5 * 1024 * 1024), disable_multipart: true, numworkers: 4, ..TransferOptions::default() },
    );
    let dir = tempdir("singleput");
    let src = dir.join("large.bin");
    let data = vec![0x33u8; 6 * 1024 * 1024 + 13];
    std::fs::write(&src, &data).unwrap();
    e.upload_file(src, &b, "large.bin").await.unwrap();
    let bucket = server.state.buckets.get(&b).unwrap();
    let stored = bucket.objects.get("large.bin").unwrap();
    assert_eq!(stored.data.as_ref(), data.as_slice());
    assert!(!stored.etag.contains('-'));
}

#[tokio::test(flavor = "multi_thread")]
async fn gcs_provider_delete_uses_individual_delete_requests() {
    let server = MockS3Server::start().await.unwrap();
    let b = unique("gcsdelete");
    server.create_bucket(&b);
    server.put_object(&b, "a.txt", "a");
    server.put_object(&b, "b.txt", "b");
    let mut config = S3ClientConfig {
        endpoint_url: Some(server.endpoint.clone()),
        region: "us-east-1".into(),
        credentials: Some(Credentials::new("test", "test")),
        max_retries: 2,
        transport: TransportConfig::default(),
        ..S3ClientConfig::default()
    };
    config.provider = s3jet_core::ProviderCapabilities::for_kind(s3jet_core::ProviderKind::Gcs);
    let c = Arc::new(S3Client::new(config).unwrap());
    let stats = delete_objects_pipelined(c, &b, vec!["a.txt".into(), "b.txt".into()], 8, None).await.unwrap();
    assert_eq!(stats.deleted, 2);
    assert!(server.state.buckets.get(&b).unwrap().objects.is_empty());
}
