use crate::disk::{DiskWriterPool, WriteData};
use crate::fs::{AtomicDownload, DirCache, open_local_file_fused, read_open_file_range_pooled};
use crate::pool::BufferPool;
use crate::rate::RateLimiter;
use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use http_body_util::BodyExt;
use s3jet_core::{Result, S3JetError, md5_hex};
use s3jet_s3::{ObjectOptions, S3Client};
use smallvec::SmallVec;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Semaphore;

pub const MIB: u64 = 1024 * 1024;
pub const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct TransferOptions {
    pub part_size: Option<u64>,
    pub concurrency: Option<usize>,
    pub numworkers: usize,
    pub dry_run: bool,
    pub checksum_verify: bool,
    pub fsync: bool,
    pub continue_download: bool,
    pub continue_put: bool,
    pub upload_id: Option<String>,
    pub rate_limit: Option<u64>,
    pub object_options: ObjectOptions,
    pub disable_multipart: bool,
}

impl Default for TransferOptions {
    fn default() -> Self {
        Self {
            part_size: None,
            concurrency: None,
            numworkers: 256,
            dry_run: false,
            checksum_verify: true,
            fsync: false,
            continue_download: false,
            continue_put: false,
            upload_id: None,
            rate_limit: None,
            object_options: ObjectOptions::default(),
            disable_multipart: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferPlan {
    pub part_size: u64,
    pub parts: u32,
    pub concurrency: usize,
    pub multipart: bool,
}

pub fn plan_transfer(size: u64, opts: &TransferOptions, min_part: u64, max_part: u64, max_parts: u32) -> TransferPlan {
    let mut part_size = opts.part_size.unwrap_or_else(|| {
        if size <= 512 * MIB {
            8 * MIB
        } else if size <= 64 * GIB {
            16 * MIB
        } else {
            size.div_ceil(max_parts as u64).div_ceil(MIB) * MIB
        }
    });
    part_size = part_size.clamp(min_part, max_part);
    let mut parts = if size == 0 { 0 } else { size.div_ceil(part_size) as u32 };
    if parts > max_parts {
        part_size = size.div_ceil(max_parts as u64).div_ceil(MIB) * MIB;
        part_size = part_size.clamp(min_part, max_part);
        parts = size.div_ceil(part_size) as u32;
    }
    let cpu_based = (num_cpus::get() * 4).clamp(4, 16);
    let concurrency = opts.concurrency.unwrap_or_else(|| cpu_based.min(opts.numworkers));
    TransferPlan {
        part_size,
        parts,
        concurrency: concurrency.max(1),
        multipart: !opts.disable_multipart && size > part_size && parts > 1,
    }
}

#[derive(Debug, Clone, Default)]
pub struct TransferStats {
    pub bytes: u64,
    pub files: u64,
    pub parts: u64,
}

#[derive(Clone)]
pub struct TransferEngine {
    pub client: Arc<S3Client>,
    pub pool: BufferPool,
    pub opts: TransferOptions,
    requests: Arc<Semaphore>,
    disk_io: Arc<Semaphore>,
    disk_writers: Arc<OnceLock<DiskWriterPool>>,
    disk_writer_threads: usize,
    pub dir_cache: Arc<DirCache>,
    rate_limiter: Option<RateLimiter>,
}

impl TransferEngine {
    pub fn new(client: Arc<S3Client>, pool: BufferPool, opts: TransferOptions) -> Self {
        let requests = Arc::new(Semaphore::new(opts.numworkers.max(1)));
        let disk_io = Arc::new(Semaphore::new(64));
        let rate_limiter = opts.rate_limit.and_then(RateLimiter::new);
        let disk_writer_threads = std::env::var("S3JET_DISK_WRITERS").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(16);
        Self { client, pool, opts, requests, disk_io, disk_writers: Arc::new(OnceLock::new()), disk_writer_threads, dir_cache: Arc::new(DirCache::new()), rate_limiter }
    }

    fn plan(&self, size: u64) -> TransferPlan {
        let caps = &self.client.config.provider;
        plan_transfer(size, &self.opts, caps.min_part_size, caps.max_part_size, caps.max_parts)
    }

    async fn throttle(&self, bytes: usize) {
        if let Some(limit) = &self.rate_limiter {
            limit.acquire(bytes).await;
        }
    }

    fn disk_writers(&self) -> &DiskWriterPool {
        self.disk_writers.get_or_init(|| DiskWriterPool::new(self.disk_writer_threads))
    }

    pub async fn upload_file(&self, local: PathBuf, bucket: &str, key: &str) -> Result<TransferStats> {
        self.upload_file_with_size(local, bucket, key, None).await
    }

    pub async fn upload_file_with_size(&self, local: PathBuf, bucket: &str, key: &str, known_size: Option<u64>) -> Result<TransferStats> {
        let caps = &self.client.config.provider;
        let small_threshold = self.opts.part_size.unwrap_or(8 * MIB).clamp(caps.min_part_size, caps.max_part_size);
        if let Some(expected_size) = known_size.filter(|size| *size <= small_threshold) {
            if self.opts.dry_run {
                return Ok(TransferStats { bytes: expected_size, files: 1, parts: 0 });
            }
            let mut pooled = self.pool.acquire((expected_size.max(1)) as usize).await?;
            let disk_permit = self.disk_io.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("disk scheduler closed".into()))?;
            let read_path = local.clone();
            let (size, pooled) = tokio::task::spawn_blocking(move || -> Result<(u64, crate::pool::PooledBuffer)> {
                let file = std::fs::File::open(&read_path)?;
                let size = file.metadata()?.len();
                if size != expected_size {
                    return Err(S3JetError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, format!("file size changed while uploading: expected {expected_size}, got {size}"))));
                }
                pooled.buf.clear();
                std::io::Read::read_to_end(&mut &file, &mut pooled.buf)?;
                if pooled.buf.len() as u64 != size {
                    return Err(S3JetError::Io(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "file changed while reading")));
                }
                Ok((size, pooled))
            })
            .await
            .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
            drop(disk_permit);
            let _permit = self.requests.acquire().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
            self.throttle(size as usize).await;
            self.client.put_object_with_options(bucket, key, Bytes::from_owner(pooled), &self.opts.object_options).await?;
            return Ok(TransferStats { bytes: size, files: 1, parts: 1 });
        }

        let disk_permit = self.disk_io.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("disk scheduler closed".into()))?;
        let opened = open_local_file_fused(local, small_threshold).await?;
        drop(disk_permit);
        let size = opened.size;
        if self.opts.dry_run {
            return Ok(TransferStats { bytes: size, files: 1, parts: 0 });
        }
        let plan = self.plan(size);
        if !plan.multipart {
            let data = if let Some(data) = opened.small_data {
                Bytes::from(data)
            } else {
                let len = usize::try_from(size).map_err(|_| S3JetError::Config(format!("file size {size} exceeds addressable memory")))?;
                let pooled = self.pool.acquire(len.max(1)).await?;
                let pooled = read_open_file_range_pooled(opened.file.clone(), 0, pooled, len).await?;
                Bytes::from_owner(pooled)
            };
            let _permit = self.requests.acquire().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
            self.throttle(data.len()).await;
            self.client.put_object_with_options(bucket, key, data, &self.opts.object_options).await?;
            return Ok(TransferStats { bytes: size, files: 1, parts: 1 });
        }

        let file = opened.file;
        let resume = if self.opts.continue_put {
            match self.opts.upload_id.clone() {
                Some(id) => Some(id),
                None => self.client.list_multipart_uploads(bucket).await.ok().and_then(|uploads| uploads.into_iter().find(|u| u.key == key).map(|u| u.upload_id)),
            }
        } else {
            None
        };
        let (upload_id, resumed) = if let Some(id) = resume {
            (id, true)
        } else {
            (self.client.create_multipart_upload_with_options(bucket, key, &self.opts.object_options).await?, false)
        };
        let existing = if resumed {
            self.client.list_parts(bucket, key, &upload_id).await.unwrap_or_default().parts
        } else {
            Vec::new()
        };
        let existing_sizes: BTreeMap<u32, (u64, String)> = existing.into_iter().map(|p| (p.part_number, (p.size, p.etag))).collect();
        let parts_count = plan.parts;
        let stream = futures::stream::iter(1..=parts_count).map(|part_number| {
            let start = (part_number as u64 - 1) * plan.part_size;
            let len = (size - start).min(plan.part_size) as usize;
            let client = self.client.clone();
            let bucket_s = bucket.to_string();
            let key_s = key.to_string();
            let upload_s = upload_id.clone();
            let sem = self.requests.clone();
            let pool = self.pool.clone();
            let file = file.clone();
            let existing = existing_sizes.get(&part_number).cloned();
            let limiter = self.rate_limiter.clone();
            async move {
                let pooled = pool.acquire(len).await?;
                let pooled = read_open_file_range_pooled(file, start, pooled, len).await?;
                if let Some((existing_size, existing_etag)) = existing {
                    if existing_size == len as u64 && existing_etag == md5_hex(&pooled.buf[..len]) {
                        return Ok::<(u32, String), S3JetError>((part_number, existing_etag));
                    }
                }
                let _permit = sem.acquire_owned().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
                if let Some(limit) = limiter {
                    limit.acquire(len).await;
                }
                let etag = client.upload_part(&bucket_s, &key_s, &upload_s, part_number, Bytes::from_owner(pooled)).await?;
                Ok::<(u32, String), S3JetError>((part_number, etag))
            }
        });
        let mut stream = stream.buffer_unordered(plan.concurrency);
        let mut parts = BTreeMap::new();
        let mut failure = None;
        while let Some(result) = stream.next().await {
            match result {
                Ok((n, etag)) => {
                    parts.insert(n, etag);
                }
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            }
        }
        if let Some(e) = failure {
            if !resumed {
                let _ = self.client.abort_multipart_upload(bucket, key, &upload_id).await;
            }
            return Err(e);
        }
        if parts.len() != parts_count as usize {
            if !resumed {
                let _ = self.client.abort_multipart_upload(bucket, key, &upload_id).await;
            }
            return Err(S3JetError::Aborted("multipart upload incomplete".into()));
        }
        let vec: Vec<(u32, String)> = parts.into_iter().collect();
        if let Err(e) = self.client.complete_multipart_upload(bucket, key, &upload_id, &vec).await {
            if !resumed {
                let _ = self.client.abort_multipart_upload(bucket, key, &upload_id).await;
            }
            return Err(e);
        }
        Ok(TransferStats { bytes: size, files: 1, parts: parts_count as u64 })
    }

    pub async fn download_object(&self, bucket: &str, key: &str, destination: PathBuf, known_size: Option<u64>, known_etag: Option<&str>) -> Result<TransferStats> {
        if self.opts.dry_run {
            let size = known_size.unwrap_or(0);
            return Ok(TransferStats { bytes: size, files: 1, parts: 0 });
        }
        let (size, etag) = if let (Some(s), Some(e)) = (known_size, known_etag) {
            (s, Some(e.to_string()))
        } else {
            let head = self.client.head_object(bucket, key, None).await?;
            (head.size, head.etag)
        };
        let plan = self.plan(size);
        if !plan.multipart {
            let resume_len = if self.opts.continue_download && destination.is_file() {
                std::fs::metadata(&destination)?.len().min(size)
            } else {
                0
            };
            let permit = self.requests.acquire().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
            let resuming = resume_len > 0 && resume_len < size;
            if resume_len == size && size != 0 {
                return Ok(TransferStats { bytes: 0, files: 1, parts: 0 });
            }
            if !resuming && size <= 256 * 1024 {
                let mut response = self.client.get_object_stream(bucket, key, None).await?;
                let mut chunks: SmallVec<[Bytes; 4]> = SmallVec::new();
                let mut received = 0usize;
                while let Some(frame) = response.body.frame().await {
                    let frame = frame.map_err(|e| S3JetError::Http(e.to_string()))?;
                    if let Ok(data) = frame.into_data() {
                        self.throttle(data.len()).await;
                        received += data.len();
                        if received as u64 > size {
                            return Err(S3JetError::Http(format!("download exceeded expected length: expected {size}, got more than {received}")));
                        }
                        chunks.push(data);
                    }
                }
                drop(permit);
                if received as u64 != size {
                    return Err(S3JetError::Http(format!("truncated download: expected {size} bytes, got {received}")));
                }
                let disk_permit = self.disk_io.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("disk scheduler closed".into()))?;
                self.disk_writers().write(destination, WriteData::Chunks(chunks), false, self.opts.fsync, self.dir_cache.clone(), disk_permit).await?;
                return Ok(TransferStats { bytes: size, files: 1, parts: 1 });
            }
            let mut response = if resuming {
                self.client.get_object_range_stream(bucket, key, resume_len, size.saturating_sub(1), etag.as_deref()).await?
            } else {
                self.client.get_object_stream(bucket, key, None).await?
            };
            let expected = (size - resume_len) as usize;
            let mut pooled = if expected == 0 { None } else { Some(self.pool.acquire(expected).await?) };
            let mut written = 0usize;
            while let Some(frame) = response.body.frame().await {
                let frame = frame.map_err(|e| S3JetError::Http(e.to_string()))?;
                if let Ok(data) = frame.into_data() {
                    self.throttle(data.len()).await;
                    if written + data.len() > expected {
                        return Err(S3JetError::Http(format!("download exceeded expected length: expected {expected}, got more than {written}")));
                    }
                    if let Some(buf) = pooled.as_mut() {
                        buf.buf.extend_from_slice(&data);
                    }
                    written += data.len();
                }
            }
            if written != expected {
                return Err(S3JetError::Http(format!("truncated download: expected {expected} bytes, got {written}")));
            }
            drop(permit);

            let disk_permit = self.disk_io.clone().acquire_owned().await.map_err(|_| S3JetError::Aborted("disk scheduler closed".into()))?;
            let data = if let Some(buf) = pooled { WriteData::Pooled(buf) } else { WriteData::Bytes(Bytes::new()) };
            self.disk_writers().write(destination, data, resuming, self.opts.fsync, self.dir_cache.clone(), disk_permit).await?;
            return Ok(TransferStats { bytes: written as u64, files: 1, parts: 1 });
        }

        if let Some(parent) = destination.parent() {
            self.dir_cache.create_dir_all(parent)?;
        }
        let resume_len = if self.opts.continue_download && destination.is_file() {
            std::fs::metadata(&destination)?.len().min(size)
        } else {
            0
        };
        let resume_source = (resume_len > 0).then(|| destination.clone());
        let create_destination = destination.clone();
        let mut atomic = tokio::task::spawn_blocking(move || AtomicDownload::create_with_source(create_destination, size, resume_source))
            .await
            .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
        atomic.set_sync_on_close(self.opts.fsync);
        let dl = Arc::new(atomic);
        let part_numbers: Vec<u32> = (1..=plan.parts).filter(|part_number| {
            let start = (*part_number as u64 - 1) * plan.part_size;
            let end = (start + plan.part_size - 1).min(size.saturating_sub(1));
            end >= resume_len
        }).collect();
        let dl_outer = dl.clone();
        let stream = futures::stream::iter(part_numbers).map(move |part_number| {
            let start = (part_number as u64 - 1) * plan.part_size;
            let end = (start + plan.part_size - 1).min(size.saturating_sub(1));
            let start = start.max(resume_len);
            let client = self.client.clone();
            let bucket_s = bucket.to_string();
            let key_s = key.to_string();
            let etag_s = etag.clone();
            let dl2 = dl_outer.clone();
            let sem = self.requests.clone();
            let limiter = self.rate_limiter.clone();
            let pool = self.pool.clone();
            async move {
                let permit = sem.acquire_owned().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
                let mut response = client.get_object_range_stream(&bucket_s, &key_s, start, end, etag_s.as_deref()).await?;
                let expected = (end - start + 1) as usize;
                let flush_size = (1024 * 1024).min(expected.max(1));
                let mut buffered = pool.acquire(flush_size).await?;
                buffered.buf.clear();
                let mut offset = start;
                let mut received = 0usize;
                while let Some(frame) = response.body.frame().await {
                    let frame = frame.map_err(|e| S3JetError::Http(e.to_string()))?;
                    let Ok(mut data) = frame.into_data() else { continue };
                    if let Some(limit) = &limiter {
                        limit.acquire(data.len()).await;
                    }
                    if received + data.len() > expected {
                        return Err(S3JetError::Http(format!("download exceeded expected length: expected {expected}, got more than {received}")));
                    }
                    received += data.len();
                    while !data.is_empty() {
                        let space = flush_size - buffered.buf.len();
                        let take = space.min(data.len());
                        let piece = data.split_to(take);
                        buffered.buf.extend_from_slice(&piece);
                        if buffered.buf.len() == flush_size {
                            let len = buffered.buf.len() as u64;
                            buffered = dl2.write_range_and_recycle(offset, buffered).await?;
                            offset += len;
                        }
                    }
                }
                if received != expected {
                    return Err(S3JetError::Http(format!("truncated download: expected {expected} bytes, got {received}")));
                }
                drop(permit);
                if !buffered.buf.is_empty() {
                    dl2.write_range(offset, Bytes::from_owner(buffered)).await?;
                }
                Ok::<(), S3JetError>(())
            }
        });
        let mut stream = stream.buffer_unordered(plan.concurrency);
        let mut failed = None;
        while let Some(result) = stream.next().await {
            if let Err(e) = result {
                failed = Some(e);
                break;
            }
        }
        drop(stream);
        if let Some(e) = failed {
            if let Ok(x) = Arc::try_unwrap(dl) {
                x.abort();
            }
            return Err(e);
        }
        match Arc::try_unwrap(dl) {
            Ok(x) => {
                tokio::task::spawn_blocking(move || x.publish())
                    .await
                    .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
            }
            Err(_) => return Err(S3JetError::Aborted("download file still in use".into())),
        }
        Ok(TransferStats { bytes: size.saturating_sub(resume_len), files: 1, parts: plan.parts as u64 })
    }

    pub async fn copy_object(&self, src_bucket: &str, src_key: &str, dst_bucket: &str, dst_key: &str) -> Result<TransferStats> {
        if self.opts.dry_run {
            return Ok(TransferStats { bytes: 0, files: 1, parts: 0 });
        }
        let head = self.client.head_object(src_bucket, src_key, None).await?;
        if head.size <= 5 * GIB {
            self.client.copy_object_with_options(src_bucket, src_key, dst_bucket, dst_key, &self.opts.object_options).await?;
            return Ok(TransferStats { bytes: head.size, files: 1, parts: 1 });
        }
        let plan = self.plan(head.size);
        let upload_id = self.client.create_multipart_upload_with_options(dst_bucket, dst_key, &self.opts.object_options).await?;
        let stream = futures::stream::iter(1..=plan.parts).map(|part_number| {
            let start = (part_number as u64 - 1) * plan.part_size;
            let end = (start + plan.part_size - 1).min(head.size - 1);
            let client = self.client.clone();
            let sb = src_bucket.to_string();
            let sk = src_key.to_string();
            let db = dst_bucket.to_string();
            let dk = dst_key.to_string();
            let up = upload_id.clone();
            let sem = self.requests.clone();
            async move {
                let _permit = sem.acquire_owned().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
                let etag = client.upload_part_copy(&sb, &sk, &db, &dk, &up, part_number, start, end).await?;
                Ok::<(u32, String), S3JetError>((part_number, etag))
            }
        });
        let mut stream = stream.buffer_unordered(plan.concurrency);
        let mut parts = BTreeMap::new();
        while let Some(result) = stream.next().await {
            match result {
                Ok((n, e)) => { parts.insert(n, e); }
                Err(e) => {
                    let _ = self.client.abort_multipart_upload(dst_bucket, dst_key, &upload_id).await;
                    return Err(e);
                }
            }
        }
        let vec: Vec<_> = parts.into_iter().collect();
        if let Err(e) = self.client.complete_multipart_upload(dst_bucket, dst_key, &upload_id, &vec).await {
            let _ = self.client.abort_multipart_upload(dst_bucket, dst_key, &upload_id).await;
            return Err(e);
        }
        Ok(TransferStats { bytes: head.size, files: 1, parts: plan.parts as u64 })
    }

    pub async fn pipe_upload(&self, data: Bytes, bucket: &str, key: &str) -> Result<TransferStats> {
        let mut slice = data.as_ref();
        self.pipe_upload_stream(&mut slice, bucket, key).await
    }

    pub async fn pipe_upload_stream<R: AsyncRead + Unpin + Send>(&self, mut reader: R, bucket: &str, key: &str) -> Result<TransferStats> {
        if self.opts.dry_run {
            return Ok(TransferStats::default());
        }
        let mut part_size = self.opts.part_size.unwrap_or(8 * MIB).max(self.client.config.provider.min_part_size) as usize;
        let max_parts = self.client.config.provider.max_parts;
        let concurrency = self.opts.concurrency.unwrap_or_else(|| (num_cpus::get() * 4).max(16).min(self.opts.numworkers)).max(1);
        let mut first = self.pool.acquire(part_size).await?;
        let first_len = fill_pooled(&mut reader, &mut first.buf, part_size).await?;
        if first_len < part_size {
            let data = Bytes::from_owner(first);
            self.throttle(first_len).await;
            self.client.put_object_with_options(bucket, key, data, &self.opts.object_options).await?;
            return Ok(TransferStats { bytes: first_len as u64, files: 1, parts: 1 });
        }
        let upload_id = self.client.create_multipart_upload_with_options(bucket, key, &self.opts.object_options).await?;
        let mut inflight = FuturesUnordered::new();
        let mut part_number = 1u32;
        let mut pending = Some((part_number, first_len, first));
        let mut eof = false;
        let mut total = 0u64;
        let mut uploaded_parts = Vec::new();
        let mut failure: Option<S3JetError> = None;
        while pending.is_some() || !inflight.is_empty() {
            while pending.is_some() && inflight.len() < concurrency {
                let (n, len, buf) = pending.take().expect("pending part");
                total += len as u64;
                let client = self.client.clone();
                let bucket_s = bucket.to_string();
                let key_s = key.to_string();
                let upload_s = upload_id.clone();
                let sem = self.requests.clone();
                let limiter = self.rate_limiter.clone();
                inflight.push(tokio::spawn(async move {
                    let _permit = sem.acquire_owned().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
                    if let Some(limit) = limiter {
                        limit.acquire(len).await;
                    }
                    let etag = client.upload_part(&bucket_s, &key_s, &upload_s, n, Bytes::from_owner(buf)).await?;
                    Ok::<(u32, String), S3JetError>((n, etag))
                }));
                if eof {
                    continue;
                }
                if part_number + 1 > max_parts.saturating_sub(100) && part_size < self.client.config.provider.max_part_size as usize {
                    part_size = (part_size * 2).min(self.client.config.provider.max_part_size as usize);
                }
                part_number += 1;
                let mut next = match self.pool.acquire(part_size).await {
                    Ok(next) => next,
                    Err(e) => {
                        let _ = self.client.abort_multipart_upload(bucket, key, &upload_id).await;
                        return Err(e);
                    }
                };
                let len = match fill_pooled(&mut reader, &mut next.buf, part_size).await {
                    Ok(len) => len,
                    Err(e) => {
                        let _ = self.client.abort_multipart_upload(bucket, key, &upload_id).await;
                        return Err(e);
                    }
                };
                if len == 0 {
                    eof = true;
                } else {
                    eof = len < part_size;
                    pending = Some((part_number, len, next));
                }
            }
            if inflight.is_empty() {
                break;
            }
            match inflight.next().await {
                Some(Ok(Ok(part))) => uploaded_parts.push(part),
                Some(Ok(Err(e))) => {
                    failure = Some(e);
                    break;
                }
                Some(Err(e)) => {
                    failure = Some(S3JetError::Io(std::io::Error::other(e.to_string())));
                    break;
                }
                None => break,
            }
        }
        if failure.is_none() {
            while let Some(joined) = inflight.next().await {
                match joined.map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string()))).and_then(|x| x) {
                    Ok(part) => uploaded_parts.push(part),
                    Err(e) => {
                        failure = Some(e);
                        break;
                    }
                }
            }
        }
        if let Some(error) = failure {
            let _ = self.client.abort_multipart_upload(bucket, key, &upload_id).await;
            return Err(error);
        }
        drop(inflight);
        let mut uploaded = uploaded_parts;
        uploaded.sort_by_key(|p| p.0);
        if let Err(e) = self.client.complete_multipart_upload(bucket, key, &upload_id, &uploaded).await {
            let _ = self.client.abort_multipart_upload(bucket, key, &upload_id).await;
            return Err(e);
        }
        Ok(TransferStats { bytes: total, files: 1, parts: uploaded.len() as u64 })
    }

    pub async fn cat_object(&self, bucket: &str, key: &str) -> Result<Bytes> {
        let writer = VecWriter::default();
        self.cat_object_to_writer(bucket, key, writer.clone()).await?;
        let data = std::mem::take(&mut *writer.data.lock().expect("vector writer lock"));
        Ok(Bytes::from(data))
    }

    pub async fn cat_object_to_writer<W: Write + Send + 'static>(&self, bucket: &str, key: &str, writer: W) -> Result<u64> {
        let head = self.client.head_object(bucket, key, None).await?;
        let writer = Arc::new(std::sync::Mutex::new(writer));
        if head.size == 0 {
            return Ok(0);
        }
        let plan = self.plan(head.size);
        if !plan.multipart {
            let _permit = self.requests.acquire().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
            let data = self.client.get_object(bucket, key, None).await?.data;
            drop(_permit);
            write_chunk(writer, data).await?;
            return Ok(head.size);
        }
        let stream = futures::stream::iter(1..=plan.parts).map(|part| {
            let start = (part as u64 - 1) * plan.part_size;
            let end = (start + plan.part_size - 1).min(head.size - 1);
            let client = self.client.clone();
            let bucket_s = bucket.to_string();
            let key_s = key.to_string();
            let sem = self.requests.clone();
            let etag_for_part = head.etag.clone();
            let limiter = self.rate_limiter.clone();
            async move {
                let _permit = sem.acquire_owned().await.map_err(|_| S3JetError::Aborted("scheduler closed".into()))?;
                let out = client.get_object_range(&bucket_s, &key_s, start, end, etag_for_part.as_deref()).await?;
                if let Some(limit) = limiter {
                    limit.acquire(out.data.len()).await;
                }
                Ok::<(u32, Bytes), S3JetError>((part, out.data))
            }
        });
        let mut stream = stream.buffered(plan.concurrency.max(1));
        let mut map = BTreeMap::new();
        let mut next_part = 1u32;
        let mut written = 0u64;
        while let Some(result) = stream.next().await {
            let (n, data) = result?;
            map.insert(n, data);
            while let Some(data) = map.remove(&next_part) {
                written += data.len() as u64;
                if let Err(e) = write_chunk(writer.clone(), data).await {
                    if e.kind() == std::io::ErrorKind::BrokenPipe {
                        return Ok(written);
                    }
                    return Err(e.into());
                }
                next_part += 1;
            }
        }
        Ok(written)
    }
}

#[derive(Clone, Default)]
struct VecWriter {
    data: Arc<std::sync::Mutex<Vec<u8>>>,
}

impl Write for VecWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.data.lock().map_err(|_| std::io::Error::other("vector writer lock poisoned"))?.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn fill_pooled<R: AsyncRead + Unpin>(reader: &mut R, buf: &mut Vec<u8>, len: usize) -> Result<usize> {
    buf.resize(len, 0);
    let mut used = 0usize;
    while used < len {
        let n = reader.read(&mut buf[used..len]).await?;
        if n == 0 {
            break;
        }
        used += n;
    }
    buf.truncate(used);
    Ok(used)
}

async fn write_chunk<W: Write + Send + 'static>(writer: Arc<std::sync::Mutex<W>>, data: Bytes) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || {
        let mut w = writer.lock().map_err(|_| std::io::Error::other("writer lock poisoned"))?;
        w.write_all(&data)?;
        w.flush()
    })
    .await
    .map_err(|e| std::io::Error::other(e.to_string()))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_plans() {
        let opts = TransferOptions::default();
        let p = plan_transfer(100 * MIB, &opts, 5 * MIB, 5 * GIB, 10_000);
        assert_eq!(p.part_size, 8 * MIB);
        assert!(p.multipart);
        let p = plan_transfer(600 * MIB, &opts, 5 * MIB, 5 * GIB, 10_000);
        assert_eq!(p.part_size, 16 * MIB);
        assert!(p.multipart);
    }
}
