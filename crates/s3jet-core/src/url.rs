use crate::error::{Result, S3JetError};
use globset::GlobMatcher;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct S3Uri {
    pub bucket: String,
    pub key: String,
    pub version_id: Option<String>,
    pub all_versions: bool,
    pub raw: bool,
}

impl S3Uri {
    pub fn parse(input: &str) -> Result<Self> {
        Self::parse_with_raw(input, false)
    }

    pub fn parse_with_raw(input: &str, raw: bool) -> Result<Self> {
        let rest = input
            .strip_prefix("s3://")
            .ok_or_else(|| S3JetError::InvalidUri(input.to_string()))?;
        if rest.is_empty() {
            return Err(S3JetError::InvalidUri(input.to_string()));
        }
        let (path, query) = match rest.split_once('?') {
            Some((p, q))
                if q.starts_with("versionId=")
                    || q.starts_with("version_id=")
                    || q.starts_with("allVersions=")
                    || q.starts_with("all-versions=") =>
            {
                (p, q)
            }
            _ => (rest, ""),
        };
        let mut parts = path.splitn(2, '/');
        let bucket = parts.next().unwrap_or_default();
        if bucket.is_empty() {
            return Err(S3JetError::InvalidUri(input.to_string()));
        }
        let key = parts.next().unwrap_or_default().to_string();
        let mut version_id = None;
        let mut all_versions = false;
        for pair in query.split('&').filter(|s| !s.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            if k.eq_ignore_ascii_case("versionid") || k.eq_ignore_ascii_case("version_id") {
                version_id = Some(percent_decode(v));
            }
            if k.eq_ignore_ascii_case("allversions") || k.eq_ignore_ascii_case("all-versions") {
                all_versions = matches!(v, "1" | "true" | "yes");
            }
        }
        Ok(Self {
            bucket: bucket.to_string(),
            key,
            version_id,
            all_versions,
            raw,
        })
    }

    pub fn is_bucket_only(&self) -> bool {
        self.key.is_empty()
    }

    pub fn has_wildcard(&self) -> bool {
        !self.raw && self.key.bytes().any(|b| matches!(b, b'*' | b'?' | b'['))
    }

    pub fn wildcard(&self) -> Option<WildcardKey> {
        if !self.has_wildcard() {
            return None;
        }
        let pos = self
            .key
            .bytes()
            .position(|b| matches!(b, b'*' | b'?' | b'['))
            .unwrap_or(0);
        let static_part = &self.key[..pos];
        let prefix_end = static_part.rfind('/').map(|i| i + 1).unwrap_or(0);
        let prefix = static_part[..prefix_end].to_string();
        let glob = globset::GlobBuilder::new(&self.key).literal_separator(false).build().ok()?.compile_matcher();
        Some(WildcardKey {
            prefix,
            matcher: glob,
            pattern: self.key.clone(),
        })
    }
}

impl std::fmt::Display for S3Uri {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "s3://{}/{}", self.bucket, self.key)?;
        if let Some(v) = &self.version_id {
            write!(f, "?versionId={v}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct WildcardKey {
    pub prefix: String,
    pub matcher: GlobMatcher,
    pub pattern: String,
}

impl WildcardKey {
    pub fn is_match(&self, key: &str) -> bool {
        self.matcher.is_match(key)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LocalPath(pub PathBuf);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StorageUrl {
    S3(S3Uri),
    Local(LocalPath),
}

impl StorageUrl {
    pub fn parse(input: &str) -> Result<Self> {
        if input.starts_with("s3://") {
            Ok(Self::S3(S3Uri::parse(input)?))
        } else {
            Ok(Self::Local(LocalPath(PathBuf::from(input))))
        }
    }

    pub fn is_s3(&self) -> bool {
        matches!(self, Self::S3(_))
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn sanitize_relative_path(rel_key: &str) -> Result<PathBuf> {
    if rel_key.is_empty() {
        return Err(S3JetError::UnsafePath("empty path".into()));
    }
    if rel_key.bytes().any(|b| b == 0) {
        return Err(S3JetError::UnsafePath("NUL byte".into()));
    }
    let normalized = rel_key.replace('\\', "/");
    if normalized.starts_with('/') || normalized.starts_with("//") {
        return Err(S3JetError::UnsafePath(format!(
            "absolute or UNC path: {rel_key}"
        )));
    }
    let mut out = PathBuf::new();
    for raw_seg in normalized.split('/') {
        if raw_seg.is_empty() || raw_seg == "." {
            continue;
        }
        if raw_seg == ".." {
            return Err(S3JetError::UnsafePath(format!(
                "parent traversal: {rel_key}"
            )));
        }
        let bytes = raw_seg.as_bytes();
        if bytes.len() >= 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic() {
            return Err(S3JetError::UnsafePath(format!(
                "drive prefix: {rel_key}"
            )));
        }
        if raw_seg.ends_with(['.', ' ']) {
            return Err(S3JetError::UnsafePath(format!(
                "reserved trailing dot/space segment: {raw_seg}"
            )));
        }
        let stem = raw_seg.split('.').next().unwrap_or(raw_seg);
        let upper = stem.to_ascii_uppercase();
        let reserved = matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL")
            || (upper.starts_with("COM")
                && upper.len() == 4
                && upper.as_bytes()[3].is_ascii_digit()
                && upper.as_bytes()[3] != b'0')
            || (upper.starts_with("LPT")
                && upper.len() == 4
                && upper.as_bytes()[3].is_ascii_digit()
                && upper.as_bytes()[3] != b'0');
        if reserved {
            return Err(S3JetError::UnsafePath(format!(
                "reserved device name: {raw_seg}"
            )));
        }
        let p = Path::new(raw_seg);
        for c in p.components() {
            if !matches!(c, Component::Normal(_)) {
                return Err(S3JetError::UnsafePath(format!(
                    "non-normal component in {rel_key}"
                )));
            }
        }
        out.push(raw_seg);
    }
    if out.as_os_str().is_empty() {
        Err(S3JetError::UnsafePath(format!(
            "no usable path in {rel_key}"
        )))
    } else {
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_s3_uri() {
        let u = S3Uri::parse("s3://bucket/a/b.txt?versionId=abc").unwrap();
        assert_eq!(u.bucket, "bucket");
        assert_eq!(u.key, "a/b.txt");
        assert_eq!(u.version_id.as_deref(), Some("abc"));
    }

    #[test]
    fn wildcard_prefix() {
        let u = S3Uri::parse("s3://b/logs/2024/*/x?.txt").unwrap();
        let w = u.wildcard().unwrap();
        assert_eq!(w.prefix, "logs/2024/");
        assert!(w.is_match("logs/2024/a/x1.txt"));
        assert!(!w.is_match("logs/2024/a/y1.txt"));
    }

    #[test]
    fn traversal_rejected() {
        for s in ["../x", "a/../../x", "/etc/passwd", "C:/x", "CON", "a/NUL.txt", "x "] {
            assert!(sanitize_relative_path(s).is_err(), "{s}");
        }
        assert_eq!(
            sanitize_relative_path("a/b/c.txt")
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/"),
            "a/b/c.txt"
        );
    }
}
