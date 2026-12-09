use base64::Engine;
use md5::{Digest as Md5Digest, Md5};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChecksumAlgorithm {
    #[default]
    Crc32c,
    Crc32,
    Crc64Nvme,
    Sha256,
    Md5,
    None,
}

impl ChecksumAlgorithm {
    pub fn as_s3_name(self) -> Option<&'static str> {
        match self {
            Self::Crc32c => Some("CRC32C"),
            Self::Crc32 => Some("CRC32"),
            Self::Crc64Nvme => Some("CRC64NVME"),
            Self::Sha256 => Some("SHA256"),
            Self::Md5 => Some("MD5"),
            Self::None => None,
        }
    }
}

impl std::str::FromStr for ChecksumAlgorithm {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "crc32c" => Ok(Self::Crc32c),
            "crc32" => Ok(Self::Crc32),
            "crc64nvme" | "crc64-nvme" => Ok(Self::Crc64Nvme),
            "sha256" => Ok(Self::Sha256),
            "md5" => Ok(Self::Md5),
            "none" | "off" | "disabled" => Ok(Self::None),
            _ => Err(format!("unknown checksum algorithm {s}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChecksumPolicy {
    #[default]
    Auto,
    Required,
    Disabled,
}

pub enum ChecksumHasher {
    Crc32c(u32),
    Crc32(crc32fast::Hasher),
    Crc64Nvme(Crc64Nvme),
    Sha256(Sha256),
    Md5(Md5),
    None,
}

impl ChecksumHasher {
    pub fn new(alg: ChecksumAlgorithm) -> Self {
        match alg {
            ChecksumAlgorithm::Crc32c => Self::Crc32c(0),
            ChecksumAlgorithm::Crc32 => Self::Crc32(crc32fast::Hasher::new()),
            ChecksumAlgorithm::Crc64Nvme => Self::Crc64Nvme(Crc64Nvme::new()),
            ChecksumAlgorithm::Sha256 => Self::Sha256(Sha256::new()),
            ChecksumAlgorithm::Md5 => Self::Md5(Md5::new()),
            ChecksumAlgorithm::None => Self::None,
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        match self {
            Self::Crc32c(h) => *h = crc32c::crc32c_append(*h, data),
            Self::Crc32(h) => h.update(data),
            Self::Crc64Nvme(h) => h.update(data),
            Self::Sha256(h) => sha2::Digest::update(h, data),
            Self::Md5(h) => Md5Digest::update(h, data),
            Self::None => {}
        }
    }

    pub fn finish_bytes(self) -> Vec<u8> {
        match self {
            Self::Crc32c(h) => h.to_be_bytes().to_vec(),
            Self::Crc32(h) => h.finalize().to_be_bytes().to_vec(),
            Self::Crc64Nvme(h) => h.finalize().to_be_bytes().to_vec(),
            Self::Sha256(h) => sha2::Digest::finalize(h).to_vec(),
            Self::Md5(h) => Md5Digest::finalize(h).to_vec(),
            Self::None => Vec::new(),
        }
    }

    pub fn finish_base64(self) -> String {
        base64::engine::general_purpose::STANDARD.encode(self.finish_bytes())
    }
}

pub fn checksum_base64(alg: ChecksumAlgorithm, data: &[u8]) -> String {
    let mut h = ChecksumHasher::new(alg);
    h.update(data);
    h.finish_base64()
}

pub fn md5_hex(data: &[u8]) -> String {
    hex::encode(Md5Digest::finalize(Md5::new_with_prefix(data)))
}

pub fn md5_base64(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(Md5Digest::finalize(Md5::new_with_prefix(data)))
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(sha2::Digest::finalize(Sha256::new_with_prefix(data)))
}

pub struct Crc64Nvme {
    state: u64,
}

impl Crc64Nvme {
    const POLY: u64 = 0x9a6c_9329_ac4b_c9b5;
    pub fn new() -> Self {
        Self { state: u64::MAX }
    }
    pub fn update(&mut self, data: &[u8]) {
        let table = crc64_table();
        for &b in data {
            self.state = table[((self.state as u8) ^ b) as usize] ^ (self.state >> 8);
        }
    }
    pub fn finalize(&self) -> u64 {
        !self.state
    }
}

impl Default for Crc64Nvme {
    fn default() -> Self {
        Self::new()
    }
}

fn crc64_table() -> &'static [u64; 256] {
    static TABLE: OnceLock<[u64; 256]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut table = [0u64; 256];
        for (i, item) in table.iter_mut().enumerate() {
            let mut crc = i as u64;
            for _ in 0..8 {
                crc = if crc & 1 != 0 { (crc >> 1) ^ Crc64Nvme::POLY } else { crc >> 1 };
            }
            *item = crc;
        }
        table
    })
}

pub fn multipart_etag(part_md5s: &[Vec<u8>]) -> String {
    let mut concat = Vec::with_capacity(part_md5s.len() * 16);
    for p in part_md5s {
        concat.extend_from_slice(p);
    }
    format!("{}-{}", hex::encode(Md5Digest::finalize(Md5::new_with_prefix(&concat))), part_md5s.len())
}

pub fn is_multipart_etag(etag: &str) -> bool {
    let e = etag.trim_matches('"');
    e.len() > 32 && e.rsplit_once('-').is_some_and(|(_, n)| n.parse::<u32>().is_ok())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3cmdAttrs {
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub mode: Option<u32>,
    pub atime: Option<i64>,
    pub mtime: Option<i64>,
    pub md5: Option<String>,
    pub extra: BTreeMap<String, String>,
}

pub fn parse_s3cmd_attrs(value: &str) -> S3cmdAttrs {
    let mut attrs = S3cmdAttrs { uid: None, gid: None, mode: None, atime: None, mtime: None, md5: None, extra: BTreeMap::new() };
    for part in value.split('/') {
        let Some((k, v)) = part.split_once(':') else { continue };
        match k {
            "uid" => attrs.uid = v.parse().ok(),
            "gid" => attrs.gid = v.parse().ok(),
            "mode" => attrs.mode = u32::from_str_radix(v, 8).ok().or_else(|| v.parse().ok()),
            "atime" => attrs.atime = v.parse().ok(),
            "mtime" => attrs.mtime = v.parse().ok(),
            "md5" => attrs.md5 = Some(v.to_string()),
            _ => {
                attrs.extra.insert(k.into(), v.into());
            }
        }
    }
    attrs
}

pub fn serialize_s3cmd_attrs(attrs: &S3cmdAttrs) -> String {
    let mut parts = Vec::new();
    if let Some(v) = attrs.uid { parts.push(format!("uid:{v}")); }
    if let Some(v) = attrs.gid { parts.push(format!("gid:{v}")); }
    if let Some(v) = attrs.mode { parts.push(format!("mode:{v:o}")); }
    if let Some(v) = attrs.atime { parts.push(format!("atime:{v}")); }
    if let Some(v) = attrs.mtime { parts.push(format!("mtime:{v}")); }
    if let Some(v) = &attrs.md5 { parts.push(format!("md5:{v}")); }
    for (k, v) in &attrs.extra { parts.push(format!("{k}:{v}")); }
    parts.join("/")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_known_vector() {
        assert_eq!(crc32c::crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32fast::hash(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn crc64_nvme_zero_vector() {
        assert_eq!(Crc64Nvme::new().finalize(), 0);
        let mut h = Crc64Nvme::new();
        h.update(b"123456789");
        assert_eq!(h.finalize(), 0xae8b_1486_0a79_9888);
    }

    #[test]
    fn multipart_etag_shape() {
        let e = multipart_etag(&[vec![0; 16], vec![1; 16]]);
        assert!(is_multipart_etag(&e));
        assert!(e.ends_with("-2"));
    }

    #[test]
    fn attrs_roundtrip() {
        let a = parse_s3cmd_attrs("uid:1000/gid:100/mode:644/atime:1/mtime:2/md5:abc");
        assert_eq!(a.uid, Some(1000));
        assert_eq!(a.mode, Some(420));
        let s = serialize_s3cmd_attrs(&a);
        assert!(s.contains("md5:abc"));
    }
}
