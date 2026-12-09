use dashmap::DashSet;
use s3jet_core::{Result, S3JetError, sanitize_relative_path};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use walkdir::WalkDir;

#[cfg(unix)]
pub fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
pub fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let n = file.seek_read(&mut buf[done..], offset + done as u64)?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "short positional read"));
        }
        done += n;
    }
    Ok(())
}

#[cfg(unix)]
pub fn write_all_at(file: &File, offset: u64, buf: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
pub fn write_all_at(file: &File, offset: u64, buf: &[u8]) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let n = file.seek_write(&buf[done..], offset + done as u64)?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "short positional write"));
        }
        done += n;
    }
    Ok(())
}

pub struct OpenedLocalFile {
    pub file: Arc<File>,
    pub size: u64,
    pub small_data: Option<Vec<u8>>,
}

pub async fn open_local_file_fused(path: PathBuf, small_threshold: u64) -> Result<OpenedLocalFile> {
    tokio::task::spawn_blocking(move || -> Result<OpenedLocalFile> {
        let file = File::open(path)?;
        let size = file.metadata()?.len();
        let small_data = if size <= small_threshold {
            let mut data = Vec::with_capacity(size as usize);
            std::io::Read::read_to_end(&mut &file, &mut data)?;
            Some(data)
        } else {
            None
        };
        Ok(OpenedLocalFile { file: Arc::new(file), size, small_data })
    })
    .await
    .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))?
}

pub async fn write_local_file_fused_create_dirs(path: PathBuf, data: bytes::Bytes, fsync: bool, dir_cache: Arc<DirCache>) -> Result<()> {
    tokio::task::spawn_blocking(move || -> Result<()> {
        use std::io::Write as _;
        if let Some(parent) = path.parent() {
            dir_cache.create_dir_all(parent)?;
        }
        let mut file = File::create(path)?;
        file.write_all(&data)?;
        if fsync { file.sync_all()?; }
        Ok(())
    })
    .await
    .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))?
}

pub async fn read_file_range(path: PathBuf, offset: u64, len: usize) -> Result<Vec<u8>> {
    tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
        let file = File::open(path)?;
        let mut buf = vec![0u8; len];
        read_exact_at(&file, offset, &mut buf)?;
        Ok(buf)
    })
    .await
    .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))?
}

pub async fn read_file_range_pooled(path: PathBuf, offset: u64, buf: crate::pool::PooledBuffer, len: usize) -> Result<crate::pool::PooledBuffer> {
    let file = tokio::task::spawn_blocking(move || File::open(path)).await
        .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
    read_open_file_range_pooled(Arc::new(file), offset, buf, len).await
}

pub async fn read_open_file_range_pooled(file: Arc<File>, offset: u64, mut buf: crate::pool::PooledBuffer, len: usize) -> Result<crate::pool::PooledBuffer> {
    tokio::task::spawn_blocking(move || -> Result<crate::pool::PooledBuffer> {
        buf.buf.resize(len, 0);
        read_exact_at(&file, offset, &mut buf.buf[..len])?;
        Ok(buf)
    })
    .await
    .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))?
}

pub async fn write_file_range(file: Arc<File>, offset: u64, data: bytes::Bytes) -> Result<()> {
    tokio::task::spawn_blocking(move || write_all_at(&file, offset, &data))
        .await
        .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
    Ok(())
}

pub async fn write_file_range_and_recycle(file: Arc<File>, offset: u64, mut buf: crate::pool::PooledBuffer) -> Result<crate::pool::PooledBuffer> {
    tokio::task::spawn_blocking(move || -> Result<crate::pool::PooledBuffer> {
        write_all_at(&file, offset, &buf.buf)?;
        buf.buf.clear();
        Ok(buf)
    })
    .await
    .map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))?
}

pub fn unique_temp_path(destination: &Path) -> PathBuf {
    let parent = destination.parent().unwrap_or_else(|| Path::new("."));
    let name = destination.file_name().and_then(|s| s.to_str()).unwrap_or("download");
    let rand: u64 = rand::random();
    parent.join(format!(".{name}.s3jet.tmp.{}.{rand:016x}", std::process::id()))
}

pub struct AtomicDownload {
    pub destination: PathBuf,
    pub temp_path: PathBuf,
    file: Mutex<Option<Arc<File>>>,
    sync_on_close: bool,
    pub total_size: u64,
}

impl AtomicDownload {
    pub fn create(destination: PathBuf, total_size: u64) -> Result<Self> {
        Self::create_with_source(destination, total_size, None)
    }

    pub fn create_with_source(destination: PathBuf, total_size: u64, resume_source: Option<PathBuf>) -> Result<Self> {
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let temp_path = unique_temp_path(&destination);
        let file = if let Some(source) = resume_source {
            std::fs::copy(source, &temp_path)?;
            OpenOptions::new().read(true).write(true).open(&temp_path)?
        } else {
            OpenOptions::new().read(true).write(true).create_new(true).open(&temp_path)?
        };
        file.set_len(total_size)?;
        Ok(Self { destination, temp_path, file: Mutex::new(Some(Arc::new(file))), sync_on_close: true, total_size })
    }

    fn close_file(&self) -> Result<()> {
        let Some(file) = self.file.lock().expect("atomic file lock").take() else { return Ok(()) };
        match Arc::try_unwrap(file) {
            Ok(file) => {
                if self.sync_on_close {
                    file.sync_all()?;
                }
                drop(file);
                Ok(())
            }
            Err(_) => Err(S3JetError::Aborted("download file is still in use".into())),
        }
    }

    pub fn set_sync_on_close(&mut self, enabled: bool) {
        self.sync_on_close = enabled;
    }

    pub async fn write_range(&self, offset: u64, data: bytes::Bytes) -> Result<()> {
        let file = self.file.lock().expect("atomic file lock").clone().ok_or_else(|| S3JetError::Aborted("download already closed".into()))?;
        write_file_range(file, offset, data).await
    }

    pub async fn write_range_and_recycle(&self, offset: u64, buf: crate::pool::PooledBuffer) -> Result<crate::pool::PooledBuffer> {
        let file = self.file.lock().expect("atomic file lock").clone().ok_or_else(|| S3JetError::Aborted("download already closed".into()))?;
        write_file_range_and_recycle(file, offset, buf).await
    }

    pub fn publish(self) -> Result<()> {
        self.close_file()?;
        match std::fs::rename(&self.temp_path, &self.destination) {
            Ok(()) => Ok(()),
            Err(e) => {
                let _ = std::fs::remove_file(&self.temp_path);
                Err(e.into())
            }
        }
    }

    pub fn abort(self) {
        let _ = self.close_file();
        let _ = std::fs::remove_file(&self.temp_path);
    }
}

impl Drop for AtomicDownload {
    fn drop(&mut self) {
        if self.temp_path.exists() {
            let _ = std::fs::remove_file(&self.temp_path);
        }
    }
}

#[derive(Default)]
pub struct DirCache {
    entries: DashSet<PathBuf>,
}

impl DirCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create_dir_all(&self, path: &Path) -> Result<()> {
        if self.entries.contains(path) {
            return Ok(());
        }
        match std::fs::create_dir_all(path) {
            Ok(()) => {
                if self.entries.len() < 16_384 {
                    self.entries.insert(path.to_path_buf());
                }
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LocalObject {
    pub path: PathBuf,
    pub relative: PathBuf,
    pub size: u64,
    pub modified: Option<std::time::SystemTime>,
}

pub fn walk_local(root: &Path, follow_symlinks: bool) -> Result<Vec<LocalObject>> {
    let mut out = Vec::new();
    let walker = WalkDir::new(root).follow_links(follow_symlinks);
    for entry in walker {
        let entry = entry.map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))?;
        if !entry.file_type().is_file() {
            continue;
        }
        let meta = entry.metadata().map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))?;
        let relative = entry.path().strip_prefix(root).unwrap_or(entry.path()).to_path_buf();
        out.push(LocalObject {
            path: entry.path().to_path_buf(),
            relative,
            size: meta.len(),
            modified: meta.modified().ok(),
        });
    }
    Ok(out)
}

pub fn walk_local_dirs(root: &Path, follow_symlinks: bool) -> Result<Vec<PathBuf>> {
    fn visit(dir: &Path, root: &Path, follow: bool, out: &mut Vec<PathBuf>) -> Result<()> {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let ty = entry.file_type()?;
            let is_dir = ty.is_dir() || (follow && ty.is_symlink() && path.is_dir());
            if is_dir {
                out.push(path.strip_prefix(root).unwrap_or(&path).to_path_buf());
                visit(&path, root, follow, out)?;
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    if root.is_dir() {
        visit(root, root, follow_symlinks, &mut out)?;
    }
    Ok(out)
}

pub fn safe_destination(root: &Path, rel_key: &str) -> Result<PathBuf> {
    Ok(root.join(sanitize_relative_path(rel_key)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_write_and_read() {
        let dir = std::env::temp_dir().join(format!("s3jet-fs-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("x.bin");
        let f = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&path).unwrap();
        write_all_at(&f, 5, b"abc").unwrap();
        let mut buf = [0u8; 3];
        read_exact_at(&f, 5, &mut buf).unwrap();
        assert_eq!(&buf, b"abc");
        let _ = std::fs::remove_dir_all(dir);
    }
}
