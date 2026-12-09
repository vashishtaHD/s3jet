use bytes::Bytes;
use s3jet_core::{Result, S3JetError};
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct GpgAdapter {
    pub command: String,
    pub passphrase: Option<String>,
}

impl GpgAdapter {
    pub fn new(command: Option<String>, passphrase: Option<String>) -> Self {
        Self { command: command.unwrap_or_else(|| "gpg".into()), passphrase }
    }

    pub async fn encrypt(&self, data: Bytes) -> Result<Bytes> {
        self.run(&["--batch", "--yes", "--symmetric", "--cipher-algo", "AES256", "--output", "-"], data).await
    }

    pub async fn decrypt(&self, data: Bytes) -> Result<Bytes> {
        self.run(&["--batch", "--yes", "--decrypt", "--output", "-"], data).await
    }

    async fn run(&self, args: &[&str], data: Bytes) -> Result<Bytes> {
        let mut command = Command::new(&self.command);
        command.args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        if let Some(passphrase) = &self.passphrase {
            command.arg("--passphrase").arg(passphrase).arg("--pinentry-mode").arg("loopback");
        }
        let mut child = command.spawn().map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                S3JetError::Config(format!("GPG executable '{}' is not installed or is not on PATH", self.command))
            } else {
                S3JetError::Io(e)
            }
        })?;
        let mut stdin = child.stdin.take().ok_or_else(|| S3JetError::Aborted("failed opening gpg stdin".into()))?;
        let writer = tokio::spawn(async move {
            stdin.write_all(&data).await?;
            stdin.shutdown().await
        });
        let output = child.wait_with_output().await?;
        writer.await.map_err(|e| S3JetError::Io(std::io::Error::other(e.to_string())))??;
        if !output.status.success() {
            return Err(S3JetError::Aborted(format!("gpg failed: {}", String::from_utf8_lossy(&output.stderr).trim())));
        }
        Ok(Bytes::from(output.stdout))
    }
}
