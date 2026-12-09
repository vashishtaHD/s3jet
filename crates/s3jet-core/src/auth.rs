use crate::error::Result;
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub expires_at: Option<SystemTime>,
    #[serde(default)]
    pub secret_fingerprint: u64,
}

pub fn secret_fingerprint(secret: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for &b in secret.as_bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

impl Credentials {
    pub fn new(access_key_id: impl Into<String>, secret_access_key: impl Into<String>) -> Self {
        let secret_access_key = secret_access_key.into();
        let secret_fingerprint = secret_fingerprint(&secret_access_key);
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key,
            session_token: None,
            expires_at: None,
            secret_fingerprint,
        }
    }

    pub fn fingerprint(&self) -> u64 {
        if self.secret_fingerprint == 0 { secret_fingerprint(&self.secret_access_key) } else { self.secret_fingerprint }
    }

    pub fn is_expired(&self) -> bool {
        self.expires_at
            .and_then(|t| t.duration_since(SystemTime::now()).ok())
            .is_some_and(|d| d < Duration::from_secs(30))
    }

    pub fn from_env() -> Option<Self> {
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID").ok()?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY").ok()?;
        if access_key_id.is_empty() || secret_access_key.is_empty() {
            return None;
        }
        let mut credentials = Self::new(access_key_id, secret_access_key);
        credentials.session_token = std::env::var("AWS_SESSION_TOKEN").ok().filter(|s| !s.is_empty());
        Some(credentials)
    }

    /// Fetches temporary credentials using EC2 instance metadata. Both network operations use a
    /// one-second cap so offline and non-EC2 runs fail quickly.
    pub async fn from_imdsv2() -> Result<Option<Self>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;
        use tokio::time::timeout;

        async fn request(path: &str, token: Option<&str>, method: &str) -> Option<String> {
            let fut = async {
                let mut s = TcpStream::connect(("169.254.169.254", 80)).await.ok()?;
                let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 169.254.169.254\r\nConnection: close\r\n");
                if method == "PUT" {
                    req.push_str("X-aws-ec2-metadata-token-ttl-seconds: 21600\r\nContent-Length: 0\r\n");
                }
                if let Some(t) = token {
                    req.push_str(&format!("X-aws-ec2-metadata-token: {t}\r\n"));
                }
                req.push_str("\r\n");
                s.write_all(req.as_bytes()).await.ok()?;
                let mut buf = Vec::new();
                s.read_to_end(&mut buf).await.ok()?;
                let text = String::from_utf8_lossy(&buf);
                let (head, body) = text.split_once("\r\n\r\n")?;
                if !head.contains(" 200") {
                    return None;
                }
                Some(body.to_string())
            };
            timeout(Duration::from_secs(1), fut).await.ok().flatten()
        }

        let Some(token) = request("/latest/api/token", None, "PUT").await else {
            return Ok(None);
        };
        let Some(role) = request("/latest/meta-data/iam/security-credentials/", Some(token.trim()), "GET").await else {
            return Ok(None);
        };
        let role = role.lines().next().unwrap_or_default().trim().to_string();
        if role.is_empty() {
            return Ok(None);
        }
        let path = format!("/latest/meta-data/iam/security-credentials/{role}");
        let Some(body) = request(&path, Some(token.trim()), "GET").await else {
            return Ok(None);
        };
        let v: serde_json::Value = serde_json::from_str(&body).map_err(|e| crate::S3JetError::Auth(e.to_string()))?;
        let access = v.get("AccessKeyId").and_then(|x| x.as_str()).unwrap_or_default();
        let secret = v.get("SecretAccessKey").and_then(|x| x.as_str()).unwrap_or_default();
        if access.is_empty() || secret.is_empty() {
            return Ok(None);
        }
        let mut credentials = Self::new(access, secret);
        credentials.session_token = v.get("Token").and_then(|x| x.as_str()).map(str::to_string);
        Ok(Some(credentials))
    }
}
