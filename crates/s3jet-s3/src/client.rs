use crate::eventstream::{EventStreamDecoder, SelectEvent, frame_to_select_event};
use crate::signer::{canonical_query, canonical_resource_v2, encode_query_component, presign_v2, presign_v4, sign_v2_authorization, sign_v4, sign_v4_with_payload_hash, uri_encode};
use crate::transport::{HttpsClient, TransportConfig, build_client};
use crate::xml;
use bytes::Bytes;
use http::header::{HeaderName, HeaderValue};
use http::{Method, Uri};
use http_body_util::BodyExt;
use s3jet_core::{ChecksumAlgorithm, Credentials, ProviderCapabilities, Result, S3JetError, checksum_base64, md5_base64, sha256_hex};
use std::time::Duration;
use time::OffsetDateTime;

#[derive(Debug, Clone)]
pub struct S3ClientConfig {
    pub endpoint_url: Option<String>,
    pub region: String,
    pub credentials: Option<Credentials>,
    pub no_sign_request: bool,
    pub signature_v2: bool,
    pub max_retries: u32,
    pub use_list_objects_v1: bool,
    pub requester_pays: bool,
    pub checksum: ChecksumAlgorithm,
    pub sign_payload: bool,
    pub provider: ProviderCapabilities,
    pub transport: TransportConfig,
}

impl Default for S3ClientConfig {
    fn default() -> Self {
        Self {
            endpoint_url: None,
            region: "us-east-1".into(),
            credentials: None,
            no_sign_request: false,
            signature_v2: false,
            max_retries: 10,
            use_list_objects_v1: false,
            requester_pays: false,
            checksum: ChecksumAlgorithm::None,
            sign_payload: false,
            provider: ProviderCapabilities::for_endpoint(None),
            transport: TransportConfig::default(),
        }
    }
}

#[derive(Clone)]
pub struct S3Client {
    http: HttpsClient,
    pub config: S3ClientConfig,
    endpoint: Uri,
    endpoint_authority: String,
}

#[derive(Debug, Clone, Default)]
pub struct HeadObjectInfo {
    pub size: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub metadata: Vec<(String, String)>,
    pub version_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct GetObjectOutput {
    pub data: Bytes,
    pub etag: Option<String>,
    pub content_range: Option<String>,
    pub content_length: u64,
    pub metadata: Vec<(String, String)>,
}

pub struct GetObjectStreamOutput {
    pub body: hyper::body::Incoming,
    pub etag: Option<String>,
    pub content_range: Option<String>,
    pub content_length: u64,
    pub metadata: Vec<(String, String)>,
}

#[derive(Debug, Clone, Default)]
pub struct PutObjectOutput {
    pub etag: Option<String>,
    pub version_id: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CopyObjectOutput {
    pub etag: String,
    pub version_id: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SelectOptions {
    pub delimiter: Option<String>,
    pub compression: Option<String>,
    pub use_header: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SelectOutput {
    pub records: Vec<u8>,
    pub events: Vec<SelectEvent>,
}

#[derive(Debug, Clone, Default)]
pub struct ObjectOptions {
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub content_disposition: Option<String>,
    pub cache_control: Option<String>,
    pub expires: Option<String>,
    pub acl: Option<String>,
    pub storage_class: Option<String>,
    pub sse: Option<String>,
    pub sse_kms_key_id: Option<String>,
    pub metadata: Vec<(String, String)>,
    pub metadata_directive: Option<String>,
    pub extra_headers: Vec<(String, String)>,
    pub version_id: Option<String>,
}

impl ObjectOptions {
    pub fn headers(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (name, value) in [
            ("content-type", self.content_type.as_ref()),
            ("content-encoding", self.content_encoding.as_ref()),
            ("content-disposition", self.content_disposition.as_ref()),
            ("cache-control", self.cache_control.as_ref()),
            ("expires", self.expires.as_ref()),
            ("x-amz-acl", self.acl.as_ref()),
            ("x-amz-storage-class", self.storage_class.as_ref()),
            ("x-amz-server-side-encryption", self.sse.as_ref()),
            ("x-amz-server-side-encryption-aws-kms-key-id", self.sse_kms_key_id.as_ref()),
            ("x-amz-metadata-directive", self.metadata_directive.as_ref()),
        ] {
            if let Some(value) = value {
                out.push((name.into(), value.clone()));
            }
        }
        for (key, value) in &self.metadata {
            let header = if key.starts_with("x-amz-meta-") { key.clone() } else { format!("x-amz-meta-{key}") };
            out.push((header, value.clone()));
        }
        out.extend(self.extra_headers.clone());
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTarget {
    pub key: String,
    pub version_id: Option<String>,
}

impl DeleteTarget {
    pub fn new(key: impl Into<String>) -> Self {
        Self { key: key.into(), version_id: None }
    }
}

impl From<&str> for DeleteTarget {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for DeleteTarget {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

fn endpoint_authority(endpoint: &Uri) -> String {
    let mut host = endpoint.host().unwrap_or("localhost").to_string();
    if let Some(port) = endpoint.port_u16() {
        let default = if endpoint.scheme_str() == Some("https") { 443 } else { 80 };
        if port != default {
            host.push_str(&format!(":{port}"));
        }
    }
    host
}

impl S3Client {
    pub fn new(config: S3ClientConfig) -> Result<Self> {
        let endpoint_text = config.endpoint_url.clone().unwrap_or_else(|| {
            if config.region == "us-east-1" {
                "https://s3.amazonaws.com".into()
            } else {
                format!("https://s3.{}.amazonaws.com", config.region)
            }
        });
        let endpoint: Uri = endpoint_text.parse().map_err(|e| S3JetError::Config(format!("invalid endpoint URL {endpoint_text}: {e}")))?;
        let endpoint_authority = endpoint_authority(&endpoint);
        let mut transport = config.transport.clone();
        if endpoint.scheme_str() == Some("http") {
            transport.no_verify_ssl = true;
        }
        let http = build_client(&transport)?;
        Ok(Self { http, config, endpoint, endpoint_authority })
    }

    fn virtual_hosted(&self) -> bool {
        self.config.provider.virtual_host_style && self.config.endpoint_url.is_none()
    }

    fn object_path(&self, bucket: &str, key: &str) -> String {
        if self.virtual_hosted() {
            format!("/{key}")
        } else if key.is_empty() {
            format!("/{bucket}")
        } else {
            format!("/{bucket}/{key}")
        }
    }

    fn root_path(&self) -> &'static str {
        "/"
    }

    fn authority_for(&self, bucket: Option<&str>) -> String {
        if self.virtual_hosted() {
            if let Some(bucket) = bucket.filter(|b| !b.is_empty()) {
                return format!("{bucket}.{}", self.endpoint_authority);
            }
        }
        self.endpoint_authority.clone()
    }

    fn build_url(&self, authority: &str, path: &str, query: &[(String, String)]) -> Result<Uri> {
        let scheme = self.endpoint.scheme_str().unwrap_or("http");
        let mut url = format!("{scheme}://{authority}{}", uri_encode(path, false));
        if !query.is_empty() {
            url.push('?');
            url.push_str(&canonical_query(query));
        }
        url.parse().map_err(|e| S3JetError::Http(format!("invalid request URI {url}: {e}")))
    }

    #[allow(clippy::too_many_arguments)]
    async fn raw_response(
        &self,
        method: Method,
        path: &str,
        query: Vec<(String, String)>,
        headers: Vec<(String, String)>,
        body: Bytes,
        bucket: Option<&str>,
    ) -> Result<(http::StatusCode, http::HeaderMap, hyper::body::Incoming)> {
        let authority = self.authority_for(bucket);
        let unsigned_payload = !(self.config.checksum == ChecksumAlgorithm::Sha256 || self.config.sign_payload);
        let payload_hash = (!unsigned_payload).then(|| sha256_hex(&body));
        let mut last_err = None;
        for attempt in 0..=self.config.max_retries {
            let mut req_headers = Vec::with_capacity(headers.len() + 8);
            req_headers.push(("host".to_string(), authority.clone()));
            req_headers.extend(headers.clone());
            if self.config.requester_pays {
                req_headers.push(("x-amz-request-payer".into(), "requester".into()));
            }
            let mut authorization = None;
            let mut extra_headers = Vec::new();
            if !self.config.no_sign_request {
                let creds = self.config.credentials.as_ref().ok_or_else(|| S3JetError::Auth("no credentials available".into()))?;
                let now = OffsetDateTime::now_utc();
                if self.config.signature_v2 {
                    let date_fmt = time::macros::format_description!("[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT");
                    let date = now.format(&date_fmt).unwrap_or_else(|_| "Thu, 01 Jan 1970 00:00:00 GMT".into());
                    let content_md5 = req_headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-md5")).map(|(_, v)| v.as_str()).unwrap_or_default();
                    let content_type = req_headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-type")).map(|(_, v)| v.as_str()).unwrap_or_default();
                    let mut amz_headers: Vec<(String, String)> = req_headers.iter().filter(|(k, _)| k.to_ascii_lowercase().starts_with("x-amz-")).cloned().collect();
                    if let Some(token) = &creds.session_token {
                        amz_headers.push(("x-amz-security-token".into(), token.clone()));
                        extra_headers.push(("x-amz-security-token".into(), token.clone()));
                    }
                    let signing_path;
                    let resource_path = if self.virtual_hosted() {
                        if let Some(bucket) = bucket.filter(|b| !b.is_empty()) {
                            signing_path = format!("/{bucket}{path}");
                            signing_path.as_str()
                        } else {
                            path
                        }
                    } else {
                        path
                    };
                    let resource = canonical_resource_v2(resource_path, &query);
                    authorization = Some(sign_v2_authorization(method.as_str(), content_md5, content_type, &date, &amz_headers, &resource, creds));
                    extra_headers.push(("date".into(), date));
                } else {
                    let signed = if let Some(hash) = &payload_hash {
                        sign_v4_with_payload_hash(
                            method.as_str(),
                            path,
                            &query,
                            &req_headers,
                            hash,
                            &self.config.region,
                            "s3",
                            creds,
                            now,
                        )
                    } else {
                        sign_v4(
                            method.as_str(),
                            path,
                            &query,
                            &req_headers,
                            &body,
                            &self.config.region,
                            "s3",
                            creds,
                            now,
                            true,
                        )
                    };
                    authorization = signed.authorization;
                    extra_headers.push(("x-amz-date".into(), signed.amz_date));
                    extra_headers.push(("x-amz-content-sha256".into(), signed.payload_hash));
                    if let Some(token) = &creds.session_token {
                        extra_headers.push(("x-amz-security-token".into(), token.clone()));
                    }
                }
            }
            for h in extra_headers {
                req_headers.push(h);
            }
            if let Some(auth) = authorization {
                req_headers.push(("authorization".into(), auth));
            }

            let url = self.build_url(&authority, path, &query)?;
            let mut builder = http::Request::builder().method(method.clone()).uri(url);
            for (k, v) in req_headers {
                if k.eq_ignore_ascii_case("host") && !headers.iter().any(|(hk, _)| hk.eq_ignore_ascii_case("host")) {
                    builder = builder.header("host", v);
                } else if !k.eq_ignore_ascii_case("host") {
                    builder = builder.header(k, v);
                }
            }
            let request = builder.body(http_body_util::Full::new(body.clone())).map_err(|e| S3JetError::Http(e.to_string()))?;
            match self.http.request(request).await {
                Ok(response) => {
                    let status = response.status();
                    let headers_out = response.headers().clone();
                    let retry_after = headers_out
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok());
                    if status.is_success() {
                        return Ok((status, headers_out, response.into_body()));
                    }
                    let bytes = match response.into_body().collect().await {
                        Ok(c) => c.to_bytes(),
                        Err(e) => {
                            last_err = Some(S3JetError::Http(e.to_string()));
                            if attempt < self.config.max_retries {
                                backoff(attempt, None).await;
                                continue;
                            }
                            return Err(last_err.unwrap());
                        }
                    };
                    let text = String::from_utf8_lossy(&bytes);
                    let err = if let Some(x) = xml::parse_error(&text) {
                        S3JetError::s3(x.code, x.message, status.as_u16())
                    } else {
                        S3JetError::s3(status.canonical_reason().unwrap_or("HttpError"), text.trim(), status.as_u16())
                    };
                    let retryable = err.is_retryable();
                    last_err = Some(err);
                    if retryable && attempt < self.config.max_retries {
                        backoff(attempt, retry_after).await;
                        continue;
                    }
                    return Err(last_err.unwrap());
                }
                Err(e) => {
                    last_err = Some(S3JetError::Http(e.to_string()));
                    if attempt < self.config.max_retries {
                        backoff(attempt, None).await;
                        continue;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| S3JetError::Http("request failed".into())))
    }

    async fn raw_request(
        &self,
        method: Method,
        path: &str,
        query: Vec<(String, String)>,
        headers: Vec<(String, String)>,
        body: Bytes,
        bucket: Option<&str>,
    ) -> Result<(http::StatusCode, http::HeaderMap, Bytes)> {
        let (status, headers, body) = self.raw_response(method, path, query, headers, body, bucket).await?;
        let bytes = body.collect().await.map_err(|e| S3JetError::Http(e.to_string()))?.to_bytes();
        Ok((status, headers, bytes))
    }

    async fn object_request(&self, method: Method, bucket: &str, key: &str, query: Vec<(String, String)>, headers: Vec<(String, String)>, body: Bytes) -> Result<(http::StatusCode, http::HeaderMap, Bytes)> {
        let path = self.object_path(bucket, key);
        self.raw_request(method, &path, query, headers, body, Some(bucket)).await
    }

    pub async fn head_bucket(&self, bucket: &str) -> Result<Option<String>> {
        let path = self.object_path(bucket, "");
        let (_, h, _) = self.raw_request(Method::HEAD, &path, vec![], vec![], Bytes::new(), Some(bucket)).await?;
        Ok(h.get("x-amz-bucket-region").and_then(|v| v.to_str().ok()).map(str::to_string))
    }

    pub async fn detect_bucket_region(&self, bucket: &str) -> Result<Option<String>> {
        self.head_bucket(bucket).await
    }

    pub async fn create_bucket(&self, bucket: &str) -> Result<()> {
        let path = self.object_path(bucket, "");
        let body = if self.config.region == "us-east-1" {
            Bytes::new()
        } else {
            Bytes::from(format!("<CreateBucketConfiguration><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>", self.config.region))
        };
        self.raw_request(Method::PUT, &path, vec![], vec![], body, Some(bucket)).await?;
        Ok(())
    }

    pub async fn delete_bucket(&self, bucket: &str) -> Result<()> {
        let path = self.object_path(bucket, "");
        self.raw_request(Method::DELETE, &path, vec![], vec![], Bytes::new(), Some(bucket)).await?;
        Ok(())
    }

    pub async fn list_buckets(&self) -> Result<Vec<xml::BucketInfo>> {
        let (_, _, b) = self.raw_request(Method::GET, self.root_path(), vec![], vec![], Bytes::new(), None).await?;
        xml::parse_list_buckets(&String::from_utf8_lossy(&b))
    }

    pub async fn head_object(&self, bucket: &str, key: &str, version_id: Option<&str>) -> Result<HeadObjectInfo> {
        let mut q = Vec::new();
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        let (_, h, _) = self.object_request(Method::HEAD, bucket, key, q, vec![], Bytes::new()).await?;
        Ok(HeadObjectInfo {
            size: h.get("content-length").and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok()).unwrap_or(0),
            etag: h.get("etag").and_then(|v| v.to_str().ok()).map(|s| s.trim_matches('"').into()),
            last_modified: h.get("last-modified").and_then(|v| v.to_str().ok()).map(str::to_string),
            content_type: h.get("content-type").and_then(|v| v.to_str().ok()).map(str::to_string),
            metadata: h.iter().filter_map(|(k, v)| {
                let ks = k.as_str();
                ks.strip_prefix("x-amz-meta-").and_then(|m| v.to_str().ok().map(|vv| (m.to_string(), vv.to_string())))
            }).collect(),
            version_id: h.get("x-amz-version-id").and_then(|v| v.to_str().ok()).map(str::to_string),
        })
    }

    pub async fn get_object(&self, bucket: &str, key: &str, version_id: Option<&str>) -> Result<GetObjectOutput> {
        let mut q = Vec::new();
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        let (_, h, b) = self.object_request(Method::GET, bucket, key, q, vec![], Bytes::new()).await?;
        Ok(get_output(h, b))
    }

    pub async fn get_object_range(&self, bucket: &str, key: &str, start: u64, end_inclusive: u64, if_match: Option<&str>) -> Result<GetObjectOutput> {
        let mut headers = vec![("range".into(), format!("bytes={start}-{end_inclusive}"))];
        if let Some(e) = if_match { headers.push(("if-match".into(), format!("\"{}\"", e.trim_matches('"')))); }
        let (status, h, b) = self.object_request(Method::GET, bucket, key, vec![], headers, Bytes::new()).await?;
        if status.as_u16() != 206 {
            return Err(S3JetError::Http(format!("range GET returned {status}, expected 206")));
        }
        let cr = h.get("content-range").and_then(|v| v.to_str().ok()).map(str::to_string);
        let expected = format!("bytes {start}-{end_inclusive}/");
        if cr.as_ref().is_none_or(|v| !v.starts_with(&expected)) {
            return Err(S3JetError::Http(format!("invalid Content-Range: {cr:?}")));
        }
        Ok(get_output(h, b))
    }

    pub async fn get_object_stream(&self, bucket: &str, key: &str, version_id: Option<&str>) -> Result<GetObjectStreamOutput> {
        let mut q = Vec::new();
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        let path = self.object_path(bucket, key);
        let (_, h, body) = self.raw_response(Method::GET, &path, q, vec![], Bytes::new(), Some(bucket)).await?;
        Ok(get_stream_output(h, body))
    }

    pub async fn get_object_range_stream(&self, bucket: &str, key: &str, start: u64, end_inclusive: u64, if_match: Option<&str>) -> Result<GetObjectStreamOutput> {
        let mut headers = vec![("range".into(), format!("bytes={start}-{end_inclusive}"))];
        if let Some(e) = if_match { headers.push(("if-match".into(), format!("\"{}\"", e.trim_matches('"')))); }
        let path = self.object_path(bucket, key);
        let (status, h, body) = self.raw_response(Method::GET, &path, vec![], headers, Bytes::new(), Some(bucket)).await?;
        if status.as_u16() != 206 {
            return Err(S3JetError::Http(format!("range GET returned {status}, expected 206")));
        }
        let cr = h.get("content-range").and_then(|v| v.to_str().ok()).map(str::to_string);
        let expected = format!("bytes {start}-{end_inclusive}/");
        if cr.as_ref().is_none_or(|v| !v.starts_with(&expected)) {
            return Err(S3JetError::Http(format!("invalid Content-Range: {cr:?}")));
        }
        Ok(get_stream_output(h, body))
    }

    pub async fn put_object(&self, bucket: &str, key: &str, data: Bytes, content_type: Option<&str>, metadata: &[(String, String)]) -> Result<PutObjectOutput> {
        let options = ObjectOptions {
            content_type: content_type.map(str::to_string),
            metadata: metadata.to_vec(),
            ..ObjectOptions::default()
        };
        self.put_object_with_options(bucket, key, data, &options).await
    }

    pub async fn put_object_with_options(&self, bucket: &str, key: &str, data: Bytes, options: &ObjectOptions) -> Result<PutObjectOutput> {
        let mut headers = options.headers();
        if let Some(name) = self.config.checksum.as_s3_name() {
            if name == "MD5" {
                headers.push(("content-md5".into(), checksum_base64(self.config.checksum, &data)));
            } else {
                headers.push((format!("x-amz-checksum-{}", name.to_ascii_lowercase()), checksum_base64(self.config.checksum, &data)));
            }
        }
        let mut query = Vec::new();
        if let Some(version) = &options.version_id { query.push(("versionId".into(), version.clone())); }
        let (_, h, _) = self.object_request(Method::PUT, bucket, key, query, headers, data).await?;
        Ok(PutObjectOutput {
            etag: h.get("etag").and_then(|v| v.to_str().ok()).map(|s| s.trim_matches('"').into()),
            version_id: h.get("x-amz-version-id").and_then(|v| v.to_str().ok()).map(str::to_string),
        })
    }

    pub async fn copy_object(&self, src_bucket: &str, src_key: &str, dst_bucket: &str, dst_key: &str) -> Result<CopyObjectOutput> {
        self.copy_object_with_options(src_bucket, src_key, dst_bucket, dst_key, &ObjectOptions::default()).await
    }

    pub async fn copy_object_with_options(&self, src_bucket: &str, src_key: &str, dst_bucket: &str, dst_key: &str, options: &ObjectOptions) -> Result<CopyObjectOutput> {
        let mut source = format!("/{src_bucket}/{}", uri_encode(src_key, false));
        if let Some(version) = &options.version_id {
            source.push_str(&format!("?versionId={}", encode_query_component(version)));
        }
        let mut headers = vec![("x-amz-copy-source".into(), source)];
        headers.extend(options.headers());
        let (_, h, b) = self.object_request(Method::PUT, dst_bucket, dst_key, vec![], headers, Bytes::new()).await?;
        let parsed = xml::parse_copy_object(&String::from_utf8_lossy(&b))?;
        Ok(CopyObjectOutput {
            etag: parsed.etag,
            version_id: h.get("x-amz-version-id").and_then(|v| v.to_str().ok()).map(str::to_string),
        })
    }

    pub async fn create_multipart_upload(&self, bucket: &str, key: &str) -> Result<String> {
        self.create_multipart_upload_with_options(bucket, key, &ObjectOptions::default()).await
    }

    pub async fn create_multipart_upload_with_options(&self, bucket: &str, key: &str, options: &ObjectOptions) -> Result<String> {
        let (_, _, b) = self.object_request(Method::POST, bucket, key, vec![("uploads".into(), String::new())], options.headers(), Bytes::new()).await?;
        xml::parse_initiate_multipart(&String::from_utf8_lossy(&b))
    }

    pub async fn upload_part(&self, bucket: &str, key: &str, upload_id: &str, part_number: u32, data: Bytes) -> Result<String> {
        let q = vec![("partNumber".into(), part_number.to_string()), ("uploadId".into(), upload_id.into())];
        let mut headers = Vec::new();
        if let Some(name) = self.config.checksum.as_s3_name() {
            if name == "MD5" {
                headers.push(("content-md5".into(), checksum_base64(self.config.checksum, &data)));
            } else {
                headers.push((format!("x-amz-checksum-{}", name.to_ascii_lowercase()), checksum_base64(self.config.checksum, &data)));
            }
        }
        let (_, h, _) = self.object_request(Method::PUT, bucket, key, q, headers, data).await?;
        h.get("etag").and_then(|v| v.to_str().ok()).map(|s| s.trim_matches('"').to_string())
            .ok_or_else(|| S3JetError::Http("UploadPart response missing ETag".into()))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upload_part_copy(&self, src_bucket: &str, src_key: &str, dst_bucket: &str, dst_key: &str, upload_id: &str, part_number: u32, start: u64, end_inclusive: u64) -> Result<String> {
        self.upload_part_copy_with_options(src_bucket, src_key, dst_bucket, dst_key, upload_id, part_number, start, end_inclusive, &ObjectOptions::default()).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upload_part_copy_with_options(&self, src_bucket: &str, src_key: &str, dst_bucket: &str, dst_key: &str, upload_id: &str, part_number: u32, start: u64, end_inclusive: u64, options: &ObjectOptions) -> Result<String> {
        let mut source = format!("/{src_bucket}/{}", uri_encode(src_key, false));
        if let Some(version) = &options.version_id {
            source.push_str(&format!("?versionId={}", encode_query_component(version)));
        }
        let mut headers = vec![
            ("x-amz-copy-source".into(), source),
            ("x-amz-copy-source-range".into(), format!("bytes={start}-{end_inclusive}")),
        ];
        headers.extend(options.headers());
        let q = vec![("partNumber".into(), part_number.to_string()), ("uploadId".into(), upload_id.into())];
        let (_, _, b) = self.object_request(Method::PUT, dst_bucket, dst_key, q, headers, Bytes::new()).await?;
        Ok(xml::parse_copy_object(&String::from_utf8_lossy(&b))?.etag)
    }

    pub async fn complete_multipart_upload(&self, bucket: &str, key: &str, upload_id: &str, parts: &[(u32, String)]) -> Result<CopyObjectOutput> {
        let body = Bytes::from(xml::complete_multipart_xml(parts));
        let q = vec![("uploadId".into(), upload_id.into())];
        let (_, h, b) = self.object_request(Method::POST, bucket, key, q, vec![], body).await?;
        let parsed = xml::parse_complete_multipart(&String::from_utf8_lossy(&b))?;
        Ok(CopyObjectOutput {
            etag: parsed.etag,
            version_id: h.get("x-amz-version-id").and_then(|v| v.to_str().ok()).map(str::to_string),
        })
    }

    pub async fn abort_multipart_upload(&self, bucket: &str, key: &str, upload_id: &str) -> Result<()> {
        let q = vec![("uploadId".into(), upload_id.into())];
        self.object_request(Method::DELETE, bucket, key, q, vec![], Bytes::new()).await?;
        Ok(())
    }

    pub async fn list_parts(&self, bucket: &str, key: &str, upload_id: &str) -> Result<xml::ListPartsResult> {
        let q = vec![("uploadId".into(), upload_id.into())];
        let (_, _, b) = self.object_request(Method::GET, bucket, key, q, vec![], Bytes::new()).await?;
        xml::parse_list_parts(&String::from_utf8_lossy(&b))
    }

    pub async fn list_multipart_uploads(&self, bucket: &str) -> Result<Vec<xml::MultipartUploadInfo>> {
        let (_, _, b) = self.object_request(Method::GET, bucket, "", vec![("uploads".into(), String::new())], vec![], Bytes::new()).await?;
        xml::parse_list_multipart_uploads(&String::from_utf8_lossy(&b))
    }

    pub async fn delete_object(&self, bucket: &str, key: &str, version_id: Option<&str>) -> Result<()> {
        let mut q = Vec::new();
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        self.object_request(Method::DELETE, bucket, key, q, vec![], Bytes::new()).await?;
        Ok(())
    }

    pub async fn delete_objects(&self, bucket: &str, targets: &[DeleteTarget]) -> Result<xml::DeleteObjectsResult> {
        let body_targets: Vec<(String, Option<String>)> = targets.iter().map(|t| (t.key.clone(), t.version_id.clone())).collect();
        let body_text = xml::delete_targets_xml(&body_targets);
        let md5 = md5_base64(body_text.as_bytes());
        let headers = vec![("content-md5".into(), md5), ("content-type".into(), "application/xml".into())];
        let q = vec![("delete".into(), String::new())];
        let (_, _, b) = self.object_request(Method::POST, bucket, "", q, headers, Bytes::from(body_text)).await?;
        xml::parse_delete_objects(&String::from_utf8_lossy(&b))
    }

    pub async fn list_objects_v2(&self, bucket: &str, prefix: &str, delimiter: Option<&str>, max_keys: Option<u32>, continuation_token: Option<&str>, start_after: Option<&str>) -> Result<xml::ListObjectsResult> {
        let mut q = vec![("list-type".into(), "2".into())];
        if !prefix.is_empty() { q.push(("prefix".into(), prefix.into())); }
        if let Some(d) = delimiter { q.push(("delimiter".into(), d.into())); }
        if let Some(m) = max_keys { q.push(("max-keys".into(), m.to_string())); }
        if let Some(t) = continuation_token { q.push(("continuation-token".into(), t.into())); }
        if let Some(s) = start_after { q.push(("start-after".into(), s.into())); }
        let (_, _, b) = self.object_request(Method::GET, bucket, "", q, vec![], Bytes::new()).await?;
        xml::parse_list_objects(&String::from_utf8_lossy(&b))
    }

    pub async fn list_objects_v1(&self, bucket: &str, prefix: &str, delimiter: Option<&str>, max_keys: Option<u32>, marker: Option<&str>) -> Result<xml::ListObjectsResult> {
        let mut q = Vec::new();
        if !prefix.is_empty() { q.push(("prefix".into(), prefix.into())); }
        if let Some(d) = delimiter { q.push(("delimiter".into(), d.into())); }
        if let Some(m) = max_keys { q.push(("max-keys".into(), m.to_string())); }
        if let Some(t) = marker { q.push(("marker".into(), t.into())); }
        let (_, _, b) = self.object_request(Method::GET, bucket, "", q, vec![], Bytes::new()).await?;
        xml::parse_list_objects(&String::from_utf8_lossy(&b))
    }

    pub async fn list_object_versions(&self, bucket: &str, prefix: &str) -> Result<xml::ListObjectsResult> {
        let mut q = vec![("versions".into(), String::new())];
        if !prefix.is_empty() { q.push(("prefix".into(), prefix.into())); }
        let (_, _, b) = self.object_request(Method::GET, bucket, "", q, vec![], Bytes::new()).await?;
        xml::parse_list_object_versions(&String::from_utf8_lossy(&b))
    }

    pub async fn get_bucket_versioning(&self, bucket: &str) -> Result<String> {
        let (_, _, b) = self.object_request(Method::GET, bucket, "", vec![("versioning".into(), String::new())], vec![], Bytes::new()).await?;
        xml::parse_versioning(&String::from_utf8_lossy(&b))
    }

    pub async fn put_bucket_versioning(&self, bucket: &str, enabled: bool) -> Result<()> {
        let status = if enabled { "Enabled" } else { "Suspended" };
        let body = Bytes::from(format!("<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>"));
        self.object_request(Method::PUT, bucket, "", vec![("versioning".into(), String::new())], vec![], body).await?;
        Ok(())
    }

    pub async fn get_bucket_subresource(&self, bucket: &str, subresource: &str) -> Result<Bytes> {
        let (_, _, b) = self.object_request(Method::GET, bucket, "", vec![(subresource.into(), String::new())], vec![], Bytes::new()).await?;
        Ok(b)
    }

    pub async fn put_bucket_subresource(&self, bucket: &str, subresource: &str, body: Bytes) -> Result<()> {
        self.object_request(Method::PUT, bucket, "", vec![(subresource.into(), String::new())], vec![("content-type".into(), "application/xml".into())], body).await?;
        Ok(())
    }

    pub async fn delete_bucket_subresource(&self, bucket: &str, subresource: &str) -> Result<()> {
        self.object_request(Method::DELETE, bucket, "", vec![(subresource.into(), String::new())], vec![], Bytes::new()).await?;
        Ok(())
    }

    pub async fn get_object_subresource(&self, bucket: &str, key: &str, subresource: &str, version_id: Option<&str>) -> Result<Bytes> {
        let mut q = vec![(subresource.into(), String::new())];
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        let (_, _, b) = self.object_request(Method::GET, bucket, key, q, vec![], Bytes::new()).await?;
        Ok(b)
    }

    pub async fn put_object_subresource(&self, bucket: &str, key: &str, subresource: &str, body: Bytes, version_id: Option<&str>, extra_headers: Vec<(String, String)>) -> Result<()> {
        let mut q = vec![(subresource.into(), String::new())];
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        let mut headers = vec![("content-type".into(), "application/xml".into())];
        headers.extend(extra_headers);
        self.object_request(Method::PUT, bucket, key, q, headers, body).await?;
        Ok(())
    }

    pub async fn post_object_subresource(&self, bucket: &str, key: &str, subresource: &str, body: Bytes, version_id: Option<&str>) -> Result<Bytes> {
        let mut q = vec![(subresource.into(), String::new())];
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        let (_, _, b) = self.object_request(Method::POST, bucket, key, q, vec![("content-type".into(), "application/xml".into())], body).await?;
        Ok(b)
    }

    pub async fn delete_object_subresource(&self, bucket: &str, key: &str, subresource: &str, version_id: Option<&str>) -> Result<()> {
        let mut q = vec![(subresource.into(), String::new())];
        if let Some(v) = version_id { q.push(("versionId".into(), v.into())); }
        self.object_request(Method::DELETE, bucket, key, q, vec![], Bytes::new()).await?;
        Ok(())
    }

    pub async fn put_bucket_acl(&self, bucket: &str, acl: Option<&str>, body: Option<Bytes>) -> Result<()> {
        let headers = acl.map(|v| vec![("x-amz-acl".into(), v.into())]).unwrap_or_default();
        self.object_request(Method::PUT, bucket, "", vec![("acl".into(), String::new())], headers, body.unwrap_or_default()).await?;
        Ok(())
    }

    pub async fn put_object_acl(&self, bucket: &str, key: &str, acl: Option<&str>, body: Option<Bytes>) -> Result<()> {
        let headers = acl.map(|v| vec![("x-amz-acl".into(), v.into())]).unwrap_or_default();
        self.object_request(Method::PUT, bucket, key, vec![("acl".into(), String::new())], headers, body.unwrap_or_default()).await?;
        Ok(())
    }

    pub async fn select_object_content(&self, bucket: &str, key: &str, query: &str, input_type: &str, output_type: &str) -> Result<SelectOutput> {
        self.select_object_content_with_options(bucket, key, query, input_type, output_type, &SelectOptions::default()).await
    }

    pub async fn select_object_content_with_options(&self, bucket: &str, key: &str, query: &str, input_type: &str, output_type: &str, options: &SelectOptions) -> Result<SelectOutput> {
        let compression_xml = options.compression.as_deref().filter(|v| !v.eq_ignore_ascii_case("none")).map(|v| format!("<CompressionType>{}</CompressionType>", xml::xml_escape(v))).unwrap_or_default();
        let input_ser = match input_type {
            "csv" => {
                let header = options.use_header.as_deref().unwrap_or("USE");
                let field_delimiter = options.delimiter.as_deref().map(|d| format!("<FieldDelimiter>{}</FieldDelimiter>", xml::xml_escape(d))).unwrap_or_default();
                format!("<CSV><FileHeaderInfo>{}</FileHeaderInfo>{field_delimiter}</CSV>", xml::xml_escape(header))
            }
            "parquet" => "<Parquet/>".to_string(),
            "json" => "<JSON><Type>LINE</Type></JSON>".to_string(),
            _ => "<JSON><Type>LINE</Type></JSON>".to_string(),
        };
        let output_ser = if output_type == "csv" { "<CSV/>" } else { "<JSON/>" };
        let body = format!(
            "<SelectObjectContentRequest><Expression>{}</Expression><ExpressionType>SQL</ExpressionType><InputSerialization>{compression_xml}{input_ser}</InputSerialization><OutputSerialization>{output_ser}</OutputSerialization></SelectObjectContentRequest>",
            xml::xml_escape(query)
        );
        let q = vec![("select".into(), String::new()), ("select-type".into(), "2".into())];
        let (_, _, b) = self.object_request(Method::POST, bucket, key, q, vec![("content-type".into(), "application/xml".into())], Bytes::from(body)).await?;
        let mut dec = EventStreamDecoder::new();
        let frames = dec.push(&b)?;
        let rest = dec.finish()?;
        let mut events = Vec::new();
        let mut records = Vec::new();
        for f in frames.into_iter().chain(rest) {
            let ev = frame_to_select_event(f);
            if let SelectEvent::Records(payload) = &ev {
                records.extend_from_slice(payload);
            }
            events.push(ev);
        }
        Ok(SelectOutput { records, events })
    }

    pub fn presign(&self, method: &str, bucket: &str, key: &str, expires: u64) -> Result<String> {
        self.presign_with_query(method, bucket, key, expires, &[], false)
    }

    pub fn presign_with_query(&self, method: &str, bucket: &str, key: &str, expires: u64, query: &[(String, String)], expires_is_epoch: bool) -> Result<String> {
        let creds = self.config.credentials.as_ref().ok_or_else(|| S3JetError::Auth("no credentials available".into()))?;
        let path = self.object_path(bucket, key);
        let authority = self.authority_for(Some(bucket));
        let now = OffsetDateTime::now_utc();
        let q = if self.config.signature_v2 {
            let epoch = if expires_is_epoch { expires } else { now.unix_timestamp().max(0) as u64 + expires };
            let signing_path;
            let resource_path = if self.virtual_hosted() && !bucket.is_empty() {
                signing_path = format!("/{bucket}{path}");
                signing_path.as_str()
            } else {
                path.as_str()
            };
            presign_v2(method, resource_path, query, epoch, creds)
        } else {
            presign_v4(method, &path, query, &authority, expires, &self.config.region, "s3", creds, now)
        };
        let scheme = self.endpoint.scheme_str().unwrap_or("https");
        Ok(format!("{scheme}://{authority}{}?{}", uri_encode(&path, false), canonical_query(&q)))
    }
}

fn get_output(h: http::HeaderMap, b: Bytes) -> GetObjectOutput {
    GetObjectOutput {
        content_length: b.len() as u64,
        etag: h.get("etag").and_then(|v| v.to_str().ok()).map(|s| s.trim_matches('"').into()),
        content_range: h.get("content-range").and_then(|v| v.to_str().ok()).map(str::to_string),
        metadata: h.iter().filter_map(|(k, v)| {
            k.as_str().strip_prefix("x-amz-meta-").and_then(|m| v.to_str().ok().map(|vv| (m.to_string(), vv.to_string())))
        }).collect(),
        data: b,
    }
}

fn get_stream_output(h: http::HeaderMap, body: hyper::body::Incoming) -> GetObjectStreamOutput {
    GetObjectStreamOutput {
        content_length: h.get("content-length").and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok()).unwrap_or(0),
        etag: h.get("etag").and_then(|v| v.to_str().ok()).map(|s| s.trim_matches('"').into()),
        content_range: h.get("content-range").and_then(|v| v.to_str().ok()).map(str::to_string),
        metadata: h.iter().filter_map(|(k, v)| {
            k.as_str().strip_prefix("x-amz-meta-").and_then(|m| v.to_str().ok().map(|vv| (m.to_string(), vv.to_string())))
        }).collect(),
        body,
    }
}

async fn backoff(attempt: u32, retry_after: Option<u64>) {
    let base = retry_after.map(Duration::from_secs).unwrap_or_else(|| {
        let shift = attempt.min(6);
        let cap = 25u64 << shift;
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.subsec_nanos() as u64).unwrap_or(0);
        Duration::from_millis((nanos % cap).max(5))
    });
    tokio::time::sleep(base).await;
}

pub fn query_encode_pairs(query: &[(String, String)]) -> String {
    query.iter().map(|(k, v)| format!("{}={}", encode_query_component(k), encode_query_component(v))).collect::<Vec<_>>().join("&")
}

pub fn header_name(s: &str) -> Result<HeaderName> {
    s.parse().map_err(|e| S3JetError::Http(format!("invalid header name {s}: {e}")))
}

pub fn header_value(s: &str) -> Result<HeaderValue> {
    s.parse().map_err(|e| S3JetError::Http(format!("invalid header value: {e}")))
}
