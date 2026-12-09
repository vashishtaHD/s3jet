use s3jet_core::{Result, S3JetError};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub fn default_memory_budget() -> usize {
    96 * 1024 * 1024
}

#[derive(Clone)]
pub struct BufferPool {
    budget: Arc<Semaphore>,
    budget_size: usize,
    free: Arc<Mutex<BTreeMap<usize, Vec<Vec<u8>>>>>,
    cached_bytes: Arc<Mutex<usize>>,
}

pub struct PooledBuffer {
    pub buf: Vec<u8>,
    class: usize,
    pool: BufferPool,
    _permit: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for PooledBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        let mut buf = std::mem::take(&mut self.buf);
        buf.clear();
        if buf.capacity() == self.class {
            let cache_cap = (self.pool.budget_size / 2).min(64 * 1024 * 1024);
            let mut cached = match self.pool.cached_bytes.lock() {
                Ok(cached) => cached,
                Err(_) => return,
            };
            if self.class <= cache_cap.saturating_sub(*cached) {
                if let Ok(mut free) = self.pool.free.lock() {
                    let list = free.entry(self.class).or_default();
                    if list.len() < 256 {
                        *cached += self.class;
                        list.push(buf);
                    }
                }
            }
        }
    }
}

impl BufferPool {
    pub fn new(byte_budget: usize) -> Self {
        Self {
            budget: Arc::new(Semaphore::new(byte_budget)),
            budget_size: byte_budget,
            free: Arc::new(Mutex::new(BTreeMap::new())),
            cached_bytes: Arc::new(Mutex::new(0)),
        }
    }

    pub fn budget_bytes(&self) -> usize {
        self.budget.available_permits()
    }

    pub async fn acquire(&self, size: usize) -> Result<PooledBuffer> {
        if size == 0 {
            return Err(S3JetError::Config("cannot acquire zero-sized buffer".into()));
        }
        let class = size.next_power_of_two();
        if class > self.budget_size {
            return Err(S3JetError::Config(format!("buffer size {class} exceeds memory budget {}", self.budget_size)));
        }
        let permit = self.budget.clone().acquire_many_owned(class.try_into().map_err(|_| S3JetError::Config("buffer size exceeds semaphore capacity units".into()))?).await
            .map_err(|_| S3JetError::Aborted("memory budget semaphore closed".into()))?;
        let cached_buf = self.free.lock().ok()
            .and_then(|mut free| free.get_mut(&class).and_then(|v| v.pop()));
        let was_cached = cached_buf.is_some();
        let mut buf = cached_buf.unwrap_or_else(|| Vec::with_capacity(class));
        if was_cached {
            if let Ok(mut cached) = self.cached_bytes.lock() {
                *cached = (*cached).saturating_sub(class);
            }
        }
        buf.clear();
        Ok(PooledBuffer { buf, class, pool: self.clone(), _permit: permit })
    }
}

pub fn parse_memory_limit(s: &str) -> Result<usize> {
    let lower = s.trim().to_ascii_lowercase();
    let (num, mult) = if let Some(x) = lower.strip_suffix("gib") { (x, 1024usize.pow(3)) }
    else if let Some(x) = lower.strip_suffix("gb") { (x, 1_000_000_000) }
    else if let Some(x) = lower.strip_suffix("mib") { (x, 1024usize.pow(2)) }
    else if let Some(x) = lower.strip_suffix("mb") { (x, 1_000_000) }
    else if let Some(x) = lower.strip_suffix('g') { (x, 1024usize.pow(3)) }
    else if let Some(x) = lower.strip_suffix('m') { (x, 1024usize.pow(2)) }
    else { (lower.as_str(), 1) };
    let n = num.parse::<usize>().map_err(|e| S3JetError::Config(format!("invalid memory limit {s}: {e}")))?;
    n.checked_mul(mult).ok_or_else(|| S3JetError::Config(format!("memory limit {s} overflows usize")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn buffers_are_budgeted_and_reused() {
        let pool = BufferPool::new(1024);
        let mut a = pool.acquire(100).await.unwrap();
        a.buf.extend_from_slice(b"abc");
        let ptr = a.buf.as_ptr() as usize;
        drop(a);
        let b = pool.acquire(100).await.unwrap();
        assert_eq!(b.buf.as_ptr() as usize, ptr);
    }

    #[test]
    fn memory_limit_parse() {
        assert_eq!(parse_memory_limit("64MiB").unwrap(), 64 * 1024 * 1024);
    }
}
