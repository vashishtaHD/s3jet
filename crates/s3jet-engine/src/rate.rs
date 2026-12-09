use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct RateLimiter {
    inner: Arc<Inner>,
}

struct Inner {
    bytes_per_second: u64,
    next_slot_nanos: AtomicU64,
    start: Instant,
}

impl RateLimiter {
    pub fn new(bytes_per_second: u64) -> Option<Self> {
        if bytes_per_second == 0 {
            return None;
        }
        Some(Self {
            inner: Arc::new(Inner {
                bytes_per_second,
                next_slot_nanos: AtomicU64::new(0),
                start: Instant::now(),
            }),
        })
    }

    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let cost = (bytes as u128 * 1_000_000_000u128 / u128::from(self.inner.bytes_per_second)).min(u128::from(u64::MAX / 2)) as u64;
        let now = self.inner.start.elapsed().as_nanos().min(u128::from(u64::MAX / 2)) as u64;
        let target = loop {
            let current = self.inner.next_slot_nanos.load(Ordering::Relaxed);
            let base = current.max(now);
            let next = base.saturating_add(cost);
            if self.inner.next_slot_nanos.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
                break base;
            }
        };
        let elapsed = self.inner.start.elapsed().as_nanos().min(u128::from(u64::MAX / 2)) as u64;
        if target > elapsed {
            tokio::time::sleep(Duration::from_nanos(target - elapsed)).await;
        }
    }
}

pub fn parse_rate_limit(value: &str) -> Option<u64> {
    let s = value.trim().to_ascii_lowercase();
    let (num, multiplier) = if let Some(x) = s.strip_suffix('g') {
        (x, 1024u64.pow(3))
    } else if let Some(x) = s.strip_suffix('m') {
        (x, 1024u64.pow(2))
    } else if let Some(x) = s.strip_suffix('k') {
        (x, 1024)
    } else {
        (s.as_str(), 1)
    };
    num.parse::<u64>().ok()?.checked_mul(multiplier)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_suffixes() {
        assert_eq!(parse_rate_limit("2k"), Some(2048));
        assert_eq!(parse_rate_limit("3m"), Some(3 * 1024 * 1024));
        assert_eq!(parse_rate_limit("1g"), Some(1024 * 1024 * 1024));
    }
}
