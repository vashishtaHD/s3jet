use crate::auth::Credentials;
use crate::error::{Result, S3JetError};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default)]
pub struct S3Config {
    pub credentials: Option<Credentials>,
    pub region: Option<String>,
    pub endpoint_url: Option<String>,
    pub addressing_style: Option<String>,
    pub profile: Option<String>,
    pub no_sign_request: bool,
    pub use_https: bool,
    pub signature_v2: bool,
    pub multipart_chunk_size_mb: Option<u64>,
    pub max_retries: Option<u32>,
    pub check_ssl_certificate: bool,
    pub check_ssl_hostname: bool,
    pub ca_certs_file: Option<PathBuf>,
    pub preserve_attrs: bool,
    pub gpg_command: Option<String>,
    pub gpg_passphrase: Option<String>,
    pub limitrate: Option<u64>,
    pub requester_pays: bool,
    pub verbosity: Option<String>,
    pub host_base: Option<String>,
    pub host_bucket: Option<String>,
}

impl S3Config {
    pub fn new() -> Self {
        Self {
            use_https: true,
            check_ssl_certificate: true,
            check_ssl_hostname: true,
            ..Self::default()
        }
    }

    pub fn load(profile: Option<&str>, credentials_file: Option<&Path>, config_file: Option<&Path>, no_sign_request: bool) -> Result<Self> {
        let mut cfg = Self::new();
        cfg.no_sign_request = no_sign_request;
        if no_sign_request {
            apply_env_non_credentials(&mut cfg);
            return Ok(cfg);
        }

        let profile = profile
            .map(str::to_string)
            .or_else(|| std::env::var("AWS_PROFILE").ok())
            .unwrap_or_else(|| "default".into());
        cfg.profile = Some(profile.clone());

        let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
        let cred_path = credentials_file
            .map(PathBuf::from)
            .or_else(|| std::env::var("AWS_SHARED_CREDENTIALS_FILE").ok().map(PathBuf::from))
            .unwrap_or_else(|| home.join(".aws").join("credentials"));
        let conf_path = config_file
            .map(PathBuf::from)
            .or_else(|| std::env::var("AWS_CONFIG_FILE").ok().map(PathBuf::from))
            .unwrap_or_else(|| home.join(".aws").join("config"));

        if let Ok(text) = std::fs::read_to_string(&conf_path) {
            let ini = parse_ini(&text);
            let section = if profile == "default" { "default".into() } else { format!("profile {profile}") };
            if let Some(map) = ini.get(&section).or_else(|| ini.get(&profile)) {
                cfg.region = map.get("region").cloned().or_else(|| cfg.region.clone());
                cfg.endpoint_url = map.get("endpoint_url").cloned().or_else(|| cfg.endpoint_url.clone());
                cfg.addressing_style = map.get("s3.addressing_style").cloned().or_else(|| map.get("addressing_style").cloned()).or_else(|| cfg.addressing_style.clone());
                if let Some(cmd) = map.get("credential_process") {
                    if let Some(c) = run_credential_process(cmd) {
                        cfg.credentials = Some(c);
                    }
                }
            }
        }

        if let Ok(text) = std::fs::read_to_string(&cred_path) {
            let ini = parse_ini(&text);
            if let Some(map) = ini.get(&profile) {
                let access = map.get("aws_access_key_id").or_else(|| map.get("access_key_id"));
                let secret = map.get("aws_secret_access_key").or_else(|| map.get("secret_access_key"));
                if let (Some(a), Some(s)) = (access, secret) {
                    let mut credentials = Credentials::new(a, s);
                    credentials.session_token = map.get("aws_session_token").or_else(|| map.get("session_token")).cloned();
                    cfg.credentials = Some(credentials);
                }
            }
        }

        load_s3cfg(&mut cfg, &home.join(".s3cfg"))?;

        if let Some(envc) = Credentials::from_env() {
            cfg.credentials = Some(envc);
        }
        apply_env_non_credentials(&mut cfg);
        Ok(cfg)
    }

    pub fn expanded_host_bucket(&self, bucket: &str) -> Option<String> {
        self.host_bucket.as_ref().map(|h| h.replace("%(bucket)s", bucket))
    }
}

fn apply_env_non_credentials(cfg: &mut S3Config) {
    if let Ok(v) = std::env::var("AWS_REGION").or_else(|_| std::env::var("AWS_DEFAULT_REGION")) {
        cfg.region = Some(v);
    }
    if let Ok(v) = std::env::var("AWS_ENDPOINT_URL").or_else(|_| std::env::var("S3_ENDPOINT_URL")) {
        cfg.endpoint_url = Some(v);
    }
}

fn load_s3cfg(cfg: &mut S3Config, path: &Path) -> Result<()> {
    let Ok(text) = std::fs::read_to_string(path) else { return Ok(()) };
    let ini = parse_ini(&text);
    let Some(map) = ini.get("default") else { return Ok(()) };
    if cfg.credentials.is_none() {
        if let (Some(a), Some(s)) = (map.get("access_key"), map.get("secret_key")) {
            let mut credentials = Credentials::new(a, s);
            credentials.session_token = map.get("access_token").cloned();
            cfg.credentials = Some(credentials);
        }
    }
    cfg.host_base = map.get("host_base").cloned().or_else(|| cfg.host_base.clone());
    cfg.host_bucket = map.get("host_bucket").cloned().or_else(|| cfg.host_bucket.clone());
    if cfg.endpoint_url.is_none() {
        if let Some(host) = map.get("host_base") {
            let https = parse_bool(map.get("use_https"), true);
            cfg.endpoint_url = Some(format!("{}://{host}", if https { "https" } else { "http" }));
        }
    }
    cfg.region = map.get("bucket_location").cloned().or_else(|| cfg.region.clone());
    cfg.use_https = parse_bool(map.get("use_https"), cfg.use_https);
    cfg.signature_v2 = parse_bool(map.get("signature_v2"), cfg.signature_v2);
    cfg.multipart_chunk_size_mb = map.get("multipart_chunk_size_mb").and_then(|v| v.parse().ok()).or(cfg.multipart_chunk_size_mb);
    cfg.max_retries = map.get("max_retries").and_then(|v| v.parse().ok()).or(cfg.max_retries);
    cfg.check_ssl_certificate = parse_bool(map.get("check_ssl_certificate"), cfg.check_ssl_certificate);
    cfg.check_ssl_hostname = parse_bool(map.get("check_ssl_hostname"), cfg.check_ssl_hostname);
    cfg.ca_certs_file = map.get("ca_certs_file").map(PathBuf::from).or_else(|| cfg.ca_certs_file.clone());
    cfg.preserve_attrs = parse_bool(map.get("preserve_attrs"), cfg.preserve_attrs);
    cfg.gpg_command = map.get("gpg_command").cloned().or_else(|| cfg.gpg_command.clone());
    cfg.gpg_passphrase = map.get("gpg_passphrase").cloned().or_else(|| cfg.gpg_passphrase.clone());
    cfg.limitrate = map.get("limitrate").and_then(|v| parse_rate(v)).or(cfg.limitrate);
    cfg.requester_pays = parse_bool(map.get("requester_pays"), cfg.requester_pays);
    cfg.verbosity = map.get("verbosity").cloned().or_else(|| cfg.verbosity.clone());
    Ok(())
}

fn parse_bool(v: Option<&String>, default: bool) -> bool {
    v.map(|s| matches!(s.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")).unwrap_or(default)
}

fn parse_rate(v: &str) -> Option<u64> {
    let s = v.trim().to_ascii_lowercase();
    let (num, mult) = if let Some(x) = s.strip_suffix('k') { (x, 1024) } else if let Some(x) = s.strip_suffix('m') { (x, 1024 * 1024) } else { (s.as_str(), 1) };
    num.parse::<u64>().ok().map(|n| n * mult)
}

pub fn parse_ini(text: &str) -> HashMap<String, HashMap<String, String>> {
    let mut out: HashMap<String, HashMap<String, String>> = HashMap::new();
    let mut section = "default".to_string();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line[1..line.len() - 1].trim().to_string();
            out.entry(section.clone()).or_default();
            continue;
        }
        if let Some((k, v)) = line.split_once('=').or_else(|| line.split_once(':')) {
            out.entry(section.clone()).or_default().insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    out
}

fn run_credential_process(cmd: &str) -> Option<Credentials> {
    let mut parts = cmd.split_whitespace();
    let program = parts.next()?;
    let output = std::process::Command::new(program).args(parts).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let v: serde_json::Value = serde_json::from_slice(&output.stdout).ok()?;
    let mut credentials = Credentials::new(v.get("AccessKeyId")?.as_str()?, v.get("SecretAccessKey")?.as_str()?);
    credentials.session_token = v.get("SessionToken").and_then(|x| x.as_str()).map(str::to_string);
    Some(credentials)
}

pub fn validate_endpoint(endpoint: &str) -> Result<()> {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        Ok(())
    } else {
        Err(S3JetError::Config(format!("endpoint must include http:// or https://: {endpoint}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ini_sections() {
        let x = parse_ini("[default]\na=b\n[profile dev]\nregion=x\n");
        assert_eq!(x["default"]["a"], "b");
        assert_eq!(x["profile dev"]["region"], "x");
    }

    #[test]
    fn bucket_expansion() {
        let c = S3Config { host_bucket: Some("%(bucket)s.example.com".into()), ..S3Config::new() };
        assert_eq!(c.expanded_host_bucket("abc").as_deref(), Some("abc.example.com"));
    }
}
