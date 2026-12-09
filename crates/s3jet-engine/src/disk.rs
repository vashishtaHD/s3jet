use crate::fs::DirCache;
use crate::pool::PooledBuffer;
use bytes::Bytes;
use s3jet_core::{Result, S3JetError};
use std::collections::VecDeque;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use tokio::sync::{OwnedSemaphorePermit, oneshot};

pub enum WriteData {
    Bytes(Bytes),
    Pooled(PooledBuffer),
}

impl WriteData {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Pooled(buffer) => &buffer.buf,
        }
    }
}

struct WriteJob {
    destination: PathBuf,
    data: WriteData,
    append: bool,
    fsync: bool,
    dir_cache: Arc<DirCache>,
    completion: oneshot::Sender<Result<()>>,
    _permit: OwnedSemaphorePermit,
}

struct QueueState {
    shutdown: bool,
    jobs: VecDeque<WriteJob>,
}

struct SharedQueue {
    state: Mutex<QueueState>,
    available: Condvar,
}

pub struct DiskWriterPool {
    queue: Arc<SharedQueue>,
}

impl DiskWriterPool {
    pub fn new(workers: usize) -> Self {
        let queue = Arc::new(SharedQueue {
            state: Mutex::new(QueueState { shutdown: false, jobs: VecDeque::new() }),
            available: Condvar::new(),
        });
        for _ in 0..workers.max(1) {
            let queue = queue.clone();
            std::thread::spawn(move || loop {
                let job = {
                    let mut state = match queue.state.lock() {
                        Ok(state) => state,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    loop {
                        if let Some(job) = state.jobs.pop_front() {
                            break Some(job);
                        }
                        if state.shutdown {
                            break None;
                        }
                        state = match queue.available.wait(state) {
                            Ok(state) => state,
                            Err(poisoned) => poisoned.into_inner(),
                        };
                    }
                };
                let Some(job) = job else { break };
                let result = write_job(&job);
                let _ = job.completion.send(result);
            });
        }
        Self { queue }
    }

    pub async fn write(
        &self,
        destination: PathBuf,
        data: WriteData,
        append: bool,
        fsync: bool,
        dir_cache: Arc<DirCache>,
        permit: OwnedSemaphorePermit,
    ) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.queue.state.lock().map_err(|_| S3JetError::Io(std::io::Error::other("disk writer queue poisoned")))?;
            if state.shutdown {
                return Err(S3JetError::Io(std::io::Error::other("disk writer queue shut down")));
            }
            state.jobs.push_back(WriteJob {
                destination,
                data,
                append,
                fsync,
                dir_cache,
                completion: tx,
                _permit: permit,
            });
        }
        self.queue.available.notify_one();
        rx.await.map_err(|_| S3JetError::Io(std::io::Error::other("disk writer task disappeared")))?
    }
}

impl Drop for DiskWriterPool {
    fn drop(&mut self) {
        if let Ok(mut state) = self.queue.state.lock() {
            state.shutdown = true;
        }
        self.queue.available.notify_all();
    }
}

fn write_job(job: &WriteJob) -> Result<()> {
    if let Some(parent) = job.destination.parent() {
        job.dir_cache.create_dir_all(parent)?;
    }
    let mut file = if job.append {
        std::fs::OpenOptions::new().append(true).open(&job.destination)?
    } else {
        std::fs::File::create(&job.destination)?
    };
    file.write_all(job.data.as_slice())?;
    if job.fsync {
        file.sync_all()?;
    }
    Ok(())
}
