use crate::delete::delete_objects_pipelined;
use crate::fs::{safe_destination, walk_local, walk_local_dirs};
use crate::transfer::{TransferEngine, TransferStats};
use futures::stream::{FuturesUnordered, StreamExt};
use s3jet_core::{FilterEngine, Result, S3JetError, StorageUrl, md5_hex};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use time::OffsetDateTime;
use time::macros::format_description;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncMode {
    #[default]
    Default,
    SizeOnly,
    CheckMd5,
    SkipExisting,
}

#[derive(Debug, Clone)]
pub struct SyncOptions {
    pub delete: bool,
    pub mode: SyncMode,
    pub follow_symlinks: bool,
    pub dry_run: bool,
    pub max_delete: Option<usize>,
    pub delete_after: bool,
    pub cache_file: Option<PathBuf>,
    pub preserve: bool,
    pub keep_dirs: bool,
    pub exit_on_error: bool,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self { delete: false, mode: SyncMode::Default, follow_symlinks: true, dry_run: false, max_delete: None, delete_after: false, cache_file: None, preserve: false, keep_dirs: false, exit_on_error: false }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CacheRecord {
    size: u64,
    mtime: Option<i64>,
    md5: String,
}

type Md5Cache = std::collections::HashMap<String, CacheRecord>;

fn load_md5_cache(path: Option<&PathBuf>) -> Md5Cache {
    path.and_then(|p| std::fs::read_to_string(p).ok()).and_then(|text| serde_json::from_str(&text).ok()).unwrap_or_default()
}

fn save_md5_cache(path: Option<&PathBuf>, cache: &Md5Cache) {
    if let Some(path) = path {
        if let Some(parent) = path.parent() { let _ = std::fs::create_dir_all(parent); }
        if let Ok(text) = serde_json::to_string_pretty(cache) { let _ = std::fs::write(path, text); }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncEntry {
    pub relative: String,
    pub size: u64,
    pub mtime: Option<i64>,
    pub etag: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SyncStats {
    pub transferred: usize,
    pub transferred_keys: Vec<(String, String)>,
    pub deleted: usize,
    pub skipped: usize,
    pub bytes: u64,
}

#[derive(Debug, Clone)]
pub enum SyncEndpoint {
    S3 { bucket: String, prefix: String },
    Local { root: PathBuf },
}

pub fn endpoint_from_storage(url: &StorageUrl) -> Result<SyncEndpoint> {
    match url {
        StorageUrl::S3(u) => Ok(SyncEndpoint::S3 { bucket: u.bucket.clone(), prefix: u.key.clone() }),
        StorageUrl::Local(p) => Ok(SyncEndpoint::Local { root: p.0.clone() }),
    }
}

async fn collect_s3(engine: &TransferEngine, bucket: &str, prefix: &str) -> Result<(BTreeMap<String, SyncEntry>, bool)> {
    let mut out = BTreeMap::new();
    let mut token = None;
    let mut marker = None;
    let mut last_key: Option<String> = None;
    loop {
        let result = if engine.client.config.use_list_objects_v1 {
            engine.client.list_objects_v1(bucket, prefix, None, Some(1000), marker.as_deref()).await
        } else {
            engine.client.list_objects_v2(bucket, prefix, None, Some(1000), token.as_deref(), None).await
        };
        let page = match result {
            Ok(p) => p,
            Err(_) => return Ok((out, false)),
        };
        for obj in page.objects {
            last_key = Some(obj.key.clone());
            if obj.key.ends_with('/') && obj.size == 0 {
                continue;
            }
            let relative = obj.key.strip_prefix(prefix).unwrap_or(&obj.key).trim_start_matches('/').to_string();
            if relative.is_empty() {
                continue;
            }
            let mtime = obj.last_modified.as_deref().and_then(parse_s3_time);
            out.insert(relative.clone(), SyncEntry { relative, size: obj.size, mtime, etag: obj.etag });
        }
        if !page.is_truncated {
            break;
        }
        if engine.client.config.use_list_objects_v1 {
            let next = page.next_marker.or_else(|| last_key.clone());
            if next.is_none() || next == marker {
                return Ok((out, false));
            }
            marker = next;
        } else {
            let next = page.next_continuation_token;
            if next.is_none() || next == token {
                return Ok((out, false));
            }
            token = next;
        }
    }
    Ok((out, true))
}

fn collect_local(root: &Path, follow: bool, check_md5: bool, cache: Option<&mut Md5Cache>) -> Result<BTreeMap<String, SyncEntry>> {
    let mut out = BTreeMap::new();
    let mut cache = cache;
    for obj in walk_local(root, follow)? {
        let rel = obj.relative.to_string_lossy().replace('\\', "/");
        let mtime = obj.modified.and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs() as i64);
        let mut etag = None;
        if check_md5 {
            let cache_key = format!("{}:{}", root.display(), rel);
            let cached = cache.as_ref().and_then(|c| c.get(&cache_key)).filter(|r| r.size == obj.size && r.mtime == mtime).map(|r| r.md5.clone());
            let md5 = if let Some(md5) = cached {
                Some(md5)
            } else {
                let digest = std::fs::read(&obj.path).ok().map(|data| md5_hex(&data));
                if let (Some(cache), Some(digest)) = (cache.as_deref_mut(), digest.as_ref()) {
                    cache.insert(cache_key, CacheRecord { size: obj.size, mtime, md5: digest.clone() });
                }
                digest
            };
            etag = md5;
        }
        out.insert(rel.clone(), SyncEntry { relative: rel, size: obj.size, mtime, etag });
    }
    Ok(out)
}

async fn collect_endpoint(engine: &TransferEngine, endpoint: &SyncEndpoint, follow_symlinks: bool, check_md5: bool, initial_cache: Md5Cache) -> Result<(BTreeMap<String, SyncEntry>, bool, Md5Cache)> {
    match endpoint {
        SyncEndpoint::S3 { bucket, prefix } => {
            let (map, complete) = collect_s3(engine, bucket, prefix).await?;
            Ok((map, complete, initial_cache))
        }
        SyncEndpoint::Local { root } => {
            if !root.exists() {
                return Ok((BTreeMap::new(), true, initial_cache));
            }
            let root = root.clone();
            let (map, cache) = tokio::task::spawn_blocking(move || -> Result<(BTreeMap<String, SyncEntry>, Md5Cache)> {
                let mut cache = initial_cache;
                let map = collect_local(&root, follow_symlinks, check_md5, Some(&mut cache))?;
                Ok((map, cache))
            })
            .await
            .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
            Ok((map, true, cache))
        }
    }
}

pub fn parse_s3_time(s: &str) -> Option<i64> {
    let fmt = format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]Z");
    let s = s.split('.').next().unwrap_or(s);
    let s = if s.ends_with('Z') { s.to_string() } else { format!("{s}Z") };
    time::PrimitiveDateTime::parse(&s, &fmt).ok().map(|t| t.assume_offset(time::UtcOffset::UTC).unix_timestamp())
}

fn changed(src: &SyncEntry, dst: Option<&SyncEntry>, mode: SyncMode) -> bool {
    let Some(dst) = dst else { return true };
    match mode {
        SyncMode::SkipExisting => false,
        SyncMode::SizeOnly => src.size != dst.size,
        SyncMode::CheckMd5 => {
            if let (Some(a), Some(b)) = (&src.etag, &dst.etag) {
                a != b || src.size != dst.size
            } else {
                src.size != dst.size
            }
        }
        SyncMode::Default => src.size != dst.size || src.mtime.zip(dst.mtime).is_some_and(|(s, d)| s > d),
    }
}

pub async fn sync(engine: &TransferEngine, source: &SyncEndpoint, dest: &SyncEndpoint, filter: &FilterEngine, opts: SyncOptions) -> Result<SyncStats> {
    if let SyncEndpoint::Local { root } = source {
        if !root.exists() {
            return Err(S3JetError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, format!("sync source does not exist: {}", root.display()))));
        }
    }
    let mut md5_cache = load_md5_cache(opts.cache_file.as_ref());
    let check_md5 = opts.mode == SyncMode::CheckMd5;
    let source_future = collect_endpoint(engine, source, opts.follow_symlinks, check_md5, md5_cache.clone());
    let dest_future = collect_endpoint(engine, dest, opts.follow_symlinks, check_md5, md5_cache.clone());
    let (source_result, dest_result) = tokio::join!(source_future, dest_future);
    let (src_map, complete, source_cache) = source_result?;
    let (dst_map, dest_complete, dest_cache) = dest_result?;
    md5_cache.extend(source_cache);
    md5_cache.extend(dest_cache);
    if !complete {
        return Err(S3JetError::Aborted("source inventory incomplete; refusing sync and delete operations".into()));
    }
    if opts.delete && !dest_complete {
        return Err(S3JetError::Aborted("destination inventory incomplete; refusing sync delete operations".into()));
    }

    let filtered_src: BTreeMap<_, _> = src_map.into_iter().filter(|(rel, _)| filter.allows(rel)).collect();
    let mut jobs = Vec::new();
    for (rel, src) in &filtered_src {
        if changed(src, dst_map.get(rel), opts.mode) {
            jobs.push((rel.clone(), src.clone()));
        }
    }

    let mut stats = SyncStats::default();
    let mut transfers = FuturesUnordered::new();
    let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(engine.opts.numworkers.max(1)));
    for (rel, entry) in jobs {
        if opts.dry_run {
            stats.transferred += 1;
            stats.bytes += entry.size;
            continue;
        }
        let engine = engine.clone();
        let source = source.clone();
        let dest = dest.clone();
        let slot = slots.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("sync scheduler closed".into()))?;
        transfers.push(tokio::spawn(async move {
            let _slot = slot;
            let cf_target = match &dest {
                SyncEndpoint::S3 { bucket, prefix } => Some((bucket.clone(), join_key(prefix, &rel))),
                SyncEndpoint::Local { .. } => None,
            };
            let result: Result<TransferStats> = match (&source, &dest) {
                (SyncEndpoint::Local { root }, SyncEndpoint::S3 { bucket, prefix }) => {
                    let key = join_key(prefix, &rel);
                    engine.upload_file_with_size(root.join(&rel), bucket, &key, Some(entry.size)).await
                }
                (SyncEndpoint::S3 { bucket, prefix }, SyncEndpoint::Local { root }) => {
                    let key = join_key(prefix, &rel);
                    let dst = safe_destination(root, &rel)?;
                    engine.download_object(bucket, &key, dst, Some(entry.size), entry.etag.as_deref()).await
                }
                (SyncEndpoint::S3 { bucket, prefix }, SyncEndpoint::S3 { bucket: db, prefix: dp }) => {
                    let sk = join_key(prefix, &rel);
                    let dk = join_key(dp, &rel);
                    if entry.size <= 5 * 1024 * 1024 * 1024 {
                        engine.client.copy_object_with_options(bucket, &sk, db, &dk, &engine.opts.object_options)
                            .await
                            .map(|_| TransferStats { bytes: entry.size, files: 1, parts: 1 })
                    } else {
                        engine.copy_object(bucket, &sk, db, &dk).await
                    }
                }
                (SyncEndpoint::Local { root }, SyncEndpoint::Local { root: dr }) => {
                    let src = root.join(&rel);
                    let dst = safe_destination(dr, &rel)?;
                    if let Some(p) = dst.parent() { tokio::fs::create_dir_all(p).await?; }
                    tokio::fs::copy(src, dst).await.map(|n| TransferStats { bytes: n, files: 1, parts: 1 }).map_err(Into::into)
                }
            };
            result.map(|s| (rel.clone(), s.bytes, entry.size, cf_target))
        }));
    }
    let mut transferred_rels = Vec::new();
    let mut first_error: Option<S3JetError> = None;
    while let Some(joined) = transfers.next().await {
        let outcome = joined.map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string()))).and_then(|x| x);
        match outcome {
            Ok((rel, bytes, size, cf_target)) => {
                transferred_rels.push(rel);
                if let Some(target) = cf_target {
                    stats.transferred_keys.push(target);
                }
                stats.transferred += 1;
                stats.bytes += bytes.max(size);
            }
            Err(e) => {
                if opts.exit_on_error { return Err(e); }
                if first_error.is_none() { first_error = Some(e); }
            }
        }
    }
    if let Some(e) = first_error { return Err(e); }

    if opts.keep_dirs && !opts.dry_run {
        if let (SyncEndpoint::Local { root }, SyncEndpoint::S3 { bucket, prefix }) = (source, dest) {
            for dir in walk_local_dirs(root, opts.follow_symlinks)? {
                let rel = dir.to_string_lossy().replace('\\', "/");
                if filter.allows(&rel) {
                    let mut key = join_key(prefix, &rel);
                    if !key.ends_with('/') { key.push('/'); }
                    engine.client.put_object_with_options(bucket, &key, bytes::Bytes::new(), &engine.opts.object_options).await?;
                }
            }
        }
    }

    if opts.delete_after && !opts.dry_run {
        match source {
            SyncEndpoint::Local { root } => {
                for rel in &transferred_rels {
                    let path = root.join(rel);
                    if path.is_file() { std::fs::remove_file(path)?; }
                }
            }
            SyncEndpoint::S3 { bucket, prefix } => {
                let targets: Vec<_> = transferred_rels.iter().map(|rel| s3jet_s3::DeleteTarget::new(join_key(prefix, rel))).collect();
                if !targets.is_empty() { delete_objects_pipelined(engine.client.clone(), bucket, targets, engine.opts.numworkers, None).await?; }
            }
        }
    }

    if opts.delete {
        // Excludes are applied before calculating deletes: filtered-out destination objects are
        // never removed merely because they are absent from the source inventory.
        let extras: Vec<String> = dst_map
            .keys()
            .filter(|rel| !filtered_src.contains_key(*rel) && filter.allows(rel))
            .cloned()
            .collect();
        if let Some(max) = opts.max_delete {
            if extras.len() > max {
                return Err(S3JetError::Aborted(format!("sync would delete {} objects, exceeding --max-delete {max}", extras.len())));
            }
        }
        if opts.dry_run {
            stats.deleted += extras.len();
        } else {
            match dest {
                SyncEndpoint::S3 { bucket, prefix } => {
                    let keys: Vec<String> = extras.iter().map(|rel| join_key(prefix, rel)).collect();
                    let targets = keys.into_iter().map(s3jet_s3::DeleteTarget::new).collect();
                    let ds = delete_objects_pipelined(engine.client.clone(), bucket, targets, engine.opts.numworkers, None).await?;
                    stats.deleted += ds.deleted;
                    if !ds.errors.is_empty() {
                        return Err(S3JetError::Aborted(format!("delete errors: {}", ds.errors.join("; "))));
                    }
                }
                SyncEndpoint::Local { root } => {
                    for rel in extras {
                        let p = safe_destination(root, &rel)?;
                        if p.exists() {
                            std::fs::remove_file(p)?;
                            stats.deleted += 1;
                        }
                    }
                }
            }
        }
    }
    stats.skipped = dst_map.len().saturating_sub(stats.transferred);
    save_md5_cache(opts.cache_file.as_ref(), &md5_cache);
    Ok(stats)
}

pub fn join_key(prefix: &str, rel: &str) -> String {
    if prefix.is_empty() {
        rel.to_string()
    } else if prefix.ends_with('/') {
        format!("{prefix}{rel}")
    } else {
        format!("{prefix}/{rel}")
    }
}

pub fn system_time_unix(t: SystemTime) -> Option<i64> {
    t.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs() as i64)
}

pub fn now_unix() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_modes() {
        let a = SyncEntry { relative: "x".into(), size: 1, mtime: Some(1), etag: Some("a".into()) };
        let b = SyncEntry { relative: "x".into(), size: 1, mtime: Some(2), etag: Some("a".into()) };
        assert!(!changed(&a, Some(&b), SyncMode::Default));
        assert!(changed(&b, Some(&a), SyncMode::Default));
        assert!(!changed(&a, Some(&b), SyncMode::SizeOnly));
        assert!(!changed(&a, Some(&b), SyncMode::SkipExisting));
    }

    #[test]
    fn key_join() {
        assert_eq!(join_key("a/", "b"), "a/b");
        assert_eq!(join_key("", "b"), "b");
    }
}
