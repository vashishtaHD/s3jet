use crate::checksum::ChecksumAlgorithm;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProviderKind {
    #[default]
    AwsS3,
    AwsS3Express,
    CloudflareR2,
    Gcs,
    Minio,
    Generic,
}

#[derive(Debug, Clone)]
pub struct ProviderCapabilities {
    pub kind: ProviderKind,
    pub virtual_host_style: bool,
    pub supports_multi_delete: bool,
    pub supports_list_v2: bool,
    pub max_parts: u32,
    pub min_part_size: u64,
    pub max_part_size: u64,
    pub default_checksum: ChecksumAlgorithm,
}

impl ProviderCapabilities {
    pub fn for_endpoint(endpoint: Option<&str>) -> Self {
        let kind = ProviderKind::detect(endpoint);
        Self::for_kind(kind)
    }

    pub fn for_kind(kind: ProviderKind) -> Self {
        let (virtual_host_style, multi_delete, checksum) = match kind {
            ProviderKind::AwsS3 | ProviderKind::AwsS3Express => (true, true, ChecksumAlgorithm::Crc32c),
            ProviderKind::CloudflareR2 => (true, true, ChecksumAlgorithm::None),
            ProviderKind::Gcs => (true, false, ChecksumAlgorithm::None),
            ProviderKind::Minio | ProviderKind::Generic => (false, true, ChecksumAlgorithm::Crc32c),
        };
        Self {
            kind,
            virtual_host_style,
            supports_multi_delete: multi_delete,
            supports_list_v2: true,
            max_parts: 10_000,
            min_part_size: 5 * 1024 * 1024,
            max_part_size: 5 * 1024 * 1024 * 1024,
            default_checksum: checksum,
        }
    }
}

impl ProviderKind {
    pub fn detect(endpoint: Option<&str>) -> Self {
        let Some(e) = endpoint else { return Self::AwsS3 };
        let e = e.to_ascii_lowercase();
        if e.contains(".r2.cloudflarestorage.com") || e.contains("cloudflare") {
            Self::CloudflareR2
        } else if e.contains("storage.googleapis.com") || e.contains("googleapis") {
            Self::Gcs
        } else if e.contains("s3express") {
            Self::AwsS3Express
        } else if e.contains("amazonaws.com") {
            Self::AwsS3
        } else if e.contains("minio") {
            Self::Minio
        } else {
            Self::Generic
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_providers() {
        assert_eq!(ProviderKind::detect(Some("https://x.r2.cloudflarestorage.com")), ProviderKind::CloudflareR2);
        assert_eq!(ProviderKind::detect(Some("https://storage.googleapis.com")), ProviderKind::Gcs);
        assert!(!ProviderCapabilities::for_kind(ProviderKind::Gcs).supports_multi_delete);
    }
}
