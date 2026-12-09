use futures::stream::{FuturesUnordered, StreamExt};
use s3jet_core::{ProviderKind, Result, S3JetError};
use s3jet_s3::{DeleteTarget, S3Client};
use std::sync::Arc;

#[derive(Debug, Clone, Default)]
pub struct DeleteStats {
    pub requested: usize,
    pub deleted: usize,
    pub errors: Vec<String>,
}

fn max_delete_inflight(numworkers: usize) -> usize {
    numworkers.clamp(1, 64)
}

pub async fn delete_objects_pipelined(
    client: Arc<S3Client>,
    bucket: &str,
    keys: Vec<DeleteTarget>,
    numworkers: usize,
    max_delete: Option<usize>,
) -> Result<DeleteStats> {
    let mut keys = keys;
    if let Some(max) = max_delete {
        keys.truncate(max);
    }
    let requested = keys.len();
    let max_inflight = max_delete_inflight(numworkers);
    let mut stats = DeleteStats { requested, deleted: 0, errors: Vec::new() };
    if client.config.provider.kind == ProviderKind::Gcs || !client.config.provider.supports_multi_delete {
        let mut pending = keys.into_iter().rev().collect::<Vec<_>>();
        let mut inflight = FuturesUnordered::new();
        while !pending.is_empty() || !inflight.is_empty() {
            while inflight.len() < max_inflight && !pending.is_empty() {
                let target = pending.pop().expect("pending delete target");
                let client = client.clone();
                let bucket_s = bucket.to_string();
                inflight.push(tokio::spawn(async move {
                    let key = target.key.clone();
                    client.delete_object(&bucket_s, &target.key, target.version_id.as_deref()).await.map(|_| key)
                }));
            }
            let Some(joined) = inflight.next().await else { break };
            match joined {
                Ok(Ok(_)) => stats.deleted += 1,
                Ok(Err(e)) => stats.errors.push(e.to_string()),
                Err(e) => return Err(S3JetError::Io(std::io::Error::other(e.to_string()))),
            }
        }
        return Ok(stats);
    }
    let mut batches = Vec::new();
    for chunk in keys.chunks(1000) {
        batches.push(chunk.to_vec());
    }
    batches.reverse();
    let mut inflight = FuturesUnordered::new();
    while !batches.is_empty() || !inflight.is_empty() {
        while inflight.len() < max_inflight && !batches.is_empty() {
            let batch = batches.pop().unwrap_or_default();
            let client = client.clone();
            let bucket_s = bucket.to_string();
            inflight.push(tokio::spawn(async move {
                client.delete_objects(&bucket_s, &batch).await
            }));
        }
        let Some(joined) = inflight.next().await else { break };
        match joined {
            Ok(Ok(result)) => {
                stats.deleted += result.deleted.len();
                for e in result.errors {
                    stats.errors.push(format!("{}: {}: {}", e.key, e.code, e.message));
                }
            }
            Ok(Err(e)) => return Err(e),
            Err(e) => return Err(S3JetError::Io(std::io::Error::other(e.to_string()))),
        }
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_worker_cap_is_64() {
        assert_eq!(max_delete_inflight(256), 64);
        assert_eq!(max_delete_inflight(0), 1);
    }
}
