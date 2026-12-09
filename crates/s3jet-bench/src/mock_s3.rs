use bytes::Bytes;
use dashmap::DashMap;
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use s3jet_core::md5_hex;
use s3jet_s3::eventstream::encode_select_event;
use s3jet_s3::xml::xml_escape;
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::net::TcpListener;

pub type BoxedResponse = Response<Full<Bytes>>;

#[derive(Debug, Clone)]
pub struct StoredObject {
    pub data: Bytes,
    pub etag: String,
    pub content_type: Option<String>,
    pub metadata: HashMap<String, String>,
    pub version_id: Option<String>,
    pub last_modified: String,
}

#[derive(Debug, Clone)]
pub struct UploadPart {
    pub data: Bytes,
    pub etag: String,
}

#[derive(Debug, Default)]
pub struct MultipartState {
    pub key: String,
    pub parts: DashMap<u32, UploadPart>,
}

#[derive(Default)]
pub struct BucketState {
    pub objects: DashMap<String, StoredObject>,
    pub uploads: DashMap<String, MultipartState>,
    pub versioning: std::sync::RwLock<String>,
    pub next_version: AtomicUsize,
    pub subresources: DashMap<String, Bytes>,
    pub object_subresources: DashMap<(String, String), Bytes>,
}

#[derive(Default)]
pub struct FaultInjection {
    pub slow_down_remaining: AtomicUsize,
    pub embedded_error_copy: AtomicBool,
    pub embedded_error_complete: AtomicBool,
    pub change_etag_mid_range: AtomicBool,
    pub partial_delete: AtomicBool,
}

#[derive(Debug, Clone)]
pub struct CloudFrontDistributionState {
    pub config: Bytes,
    pub enabled: bool,
    pub etag: String,
}

#[derive(Default)]
pub struct MockState {
    pub buckets: DashMap<String, BucketState>,
    pub faults: FaultInjection,
    pub cf_distributions: DashMap<String, CloudFrontDistributionState>,
    pub cf_invalidations: DashMap<(String, String), Vec<String>>,
}

pub struct MockS3Server {
    pub endpoint: String,
    pub addr: SocketAddr,
    pub state: Arc<MockState>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockS3Server {
    pub async fn start() -> std::io::Result<Self> {
        Self::start_addr("127.0.0.1:0").await
    }

    pub async fn start_addr(bind: &str) -> std::io::Result<Self> {
        let listener = TcpListener::bind(bind).await?;
        let addr = listener.local_addr()?;
        let state = Arc::new(MockState::default());
        let st = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { break };
                let svc_state = st.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req| {
                        let s = svc_state.clone();
                        async move { Ok::<_, Infallible>(handle_request(s, req).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(io, service)
                        .await;
                });
            }
        });
        Ok(Self { endpoint: format!("http://{addr}"), addr, state, _task: task })
    }

    pub fn faults(&self) -> &FaultInjection {
        &self.state.faults
    }

    pub fn create_bucket(&self, bucket: &str) {
        self.state.buckets.entry(bucket.to_string()).or_default();
    }

    pub fn put_object(&self, bucket: &str, key: &str, data: impl Into<Bytes>) {
        self.create_bucket(bucket);
        let data = data.into();
        let obj = StoredObject {
            etag: md5_hex(&data),
            data,
            content_type: None,
            metadata: HashMap::new(),
            version_id: None,
            last_modified: now_s3_time(),
        };
        self.state.buckets.get(bucket).unwrap().objects.insert(key.to_string(), obj);
    }
}

fn now_s3_time() -> String {
    // A fixed-width RFC3339-like timestamp. Nanosecond precision is irrelevant to the mock.
    let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (y, m, d) = civil_from_days(days as i64);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", rem / 3600, (rem / 60) % 60, rem % 60)
}

fn now_http_time() -> String {
    let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (y, m, d) = civil_from_days(days as i64);
    const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let weekday = WEEKDAYS[((days as i64 + 4).rem_euclid(7)) as usize];
    format!("{weekday}, {d:02} {} {y:04} {:02}:{:02}:{:02} GMT", MONTHS[(m - 1) as usize], rem / 3600, (rem / 60) % 60, rem % 60)
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn response(status: StatusCode, body: impl Into<Bytes>) -> BoxedResponse {
    let body = body.into();
    Response::builder()
        .status(status)
        .header("content-length", body.len().to_string())
        .body(Full::new(body))
        .unwrap()
}

fn xml_error(code: &str, message: &str, status: StatusCode) -> BoxedResponse {
    response(status, format!("<Error><Code>{code}</Code><Message>{}</Message></Error>", xml_escape(message)))
}

fn query_map(uri: &http::Uri) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for pair in uri.query().unwrap_or_default().split('&').filter(|x| !x.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.insert(percent_decode(k), percent_decode(v));
    }
    out
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(x) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(x);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn split_bucket_key(path: &str) -> (String, String) {
    let trimmed = path.trim_start_matches('/');
    let mut parts = trimmed.splitn(2, '/');
    let bucket = percent_decode(parts.next().unwrap_or_default());
    let key = percent_decode(parts.next().unwrap_or_default());
    (bucket, key)
}

async fn handle_request(state: Arc<MockState>, req: Request<Incoming>) -> BoxedResponse {
    let mut remaining = state.faults.slow_down_remaining.load(Ordering::Relaxed);
    let slow_down = loop {
        if remaining == 0 {
            break false;
        }
        match state.faults.slow_down_remaining.compare_exchange_weak(remaining, remaining - 1, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break true,
            Err(actual) => remaining = actual,
        }
    };
    if slow_down {
        return xml_error("SlowDown", "injected slowdown", StatusCode::SERVICE_UNAVAILABLE);
    }
    let method = req.method().clone();
    let uri = req.uri().clone();
    let headers = req.headers().clone();
    let body = match req.into_body().collect().await {
        Ok(x) => x.to_bytes(),
        Err(_) => return xml_error("BadRequest", "failed reading body", StatusCode::BAD_REQUEST),
    };
    let query = query_map(&uri);
    let (bucket, key) = split_bucket_key(uri.path());

    if uri.path().starts_with("/2020-05-31/") {
        return handle_cloudfront(&state, method, uri.path(), body.clone()).await;
    }

    if bucket.is_empty() {
        return match method {
            Method::GET => list_buckets(&state),
            _ => xml_error("MethodNotAllowed", "method not allowed", StatusCode::METHOD_NOT_ALLOWED),
        };
    }
    if !state.buckets.contains_key(&bucket) {
        if method == Method::PUT && key.is_empty() {
            state.buckets.insert(bucket.clone(), BucketState::default());
            return response(StatusCode::OK, "");
        }
        return xml_error("NoSuchBucket", "bucket does not exist", StatusCode::NOT_FOUND);
    }
    let bref = state.buckets.get(&bucket).unwrap();
    let bucket_state = bref.value();

    if key.is_empty() {
        if let Some(sub) = governance_subresource(&query) {
            let name = canonical_subresource(sub);
            return match method {
                Method::GET => {
                    if name == "location" && !bucket_state.subresources.contains_key(name) {
                        response(StatusCode::OK, "<LocationConstraint>us-east-1</LocationConstraint>")
                    } else if name == "acl" && !bucket_state.subresources.contains_key(name) {
                        response(StatusCode::OK, "<AccessControlPolicy><Owner><ID>mock-owner</ID><DisplayName>mock-owner</DisplayName></Owner><AccessControlList></AccessControlList></AccessControlPolicy>")
                    } else if let Some(x) = bucket_state.subresources.get(name) {
                        response(StatusCode::OK, x.value().clone())
                    } else {
                        xml_error("NoSuchConfiguration", "configuration does not exist", StatusCode::NOT_FOUND)
                    }
                }
                Method::PUT => {
                    bucket_state.subresources.insert(name.to_string(), body.clone());
                    response(StatusCode::OK, "")
                }
                Method::DELETE => {
                    bucket_state.subresources.remove(name);
                    response(StatusCode::NO_CONTENT, "")
                }
                _ => xml_error("MethodNotAllowed", "method not allowed", StatusCode::METHOD_NOT_ALLOWED),
            };
        }
        return match method {
            Method::HEAD => {
                let mut r = response(StatusCode::OK, "");
                r.headers_mut().insert("x-amz-bucket-region", "us-east-1".parse().unwrap());
                r
            }
            Method::DELETE => {
                drop(bref);
                state.buckets.remove(&bucket);
                response(StatusCode::NO_CONTENT, "")
            }
            Method::GET if query.contains_key("versioning") => {
                let status = bucket_state.versioning.read().unwrap().clone();
                response(StatusCode::OK, format!("<VersioningConfiguration>{}</VersioningConfiguration>", if status.is_empty() { status } else { format!("<Status>{status}</Status>") }))
            }
            Method::PUT if query.contains_key("versioning") => {
                let text = String::from_utf8_lossy(&body);
                let status = if text.contains("Enabled") { "Enabled" } else { "Suspended" };
                *bucket_state.versioning.write().unwrap() = status.into();
                response(StatusCode::OK, "")
            }
            Method::GET if query.contains_key("versions") => {
                let mut x = String::from("<ListVersionsResult>");
                for item in bucket_state.objects.iter() {
                    x.push_str(&format!("<Version><Key>{}</Key><VersionId>null</VersionId><IsLatest>true</IsLatest><LastModified>{}</LastModified><ETag>\"{}\"</ETag><Size>{}</Size></Version>", xml_escape(item.key()), item.value().last_modified, item.value().etag, item.value().data.len()));
                }
                x.push_str("</ListVersionsResult>");
                response(StatusCode::OK, x)
            }
            Method::GET if query.contains_key("uploads") => list_uploads(bucket_state),
            Method::POST if query.contains_key("delete") => delete_objects(&state, bucket_state, &body),
            Method::GET => list_objects(bucket_state, &query, uri.query().unwrap_or_default().contains("list-type=2")),
            _ => xml_error("MethodNotAllowed", "method not allowed", StatusCode::METHOD_NOT_ALLOWED),
        };
    }

    if let Some(sub) = governance_subresource(&query) {
        let name = canonical_subresource(sub);
        let object_key = (key.clone(), name.to_string());
        return match method {
            Method::GET => {
                if let Some(x) = bucket_state.object_subresources.get(&object_key) {
                    response(StatusCode::OK, x.value().clone())
                } else if name == "acl" {
                    response(StatusCode::OK, "<AccessControlPolicy><Owner><ID>mock-owner</ID><DisplayName>mock-owner</DisplayName></Owner><AccessControlList></AccessControlList></AccessControlPolicy>")
                } else {
                    xml_error("NoSuchConfiguration", "configuration does not exist", StatusCode::NOT_FOUND)
                }
            }
            Method::PUT | Method::POST => {
                bucket_state.object_subresources.insert(object_key, body.clone());
                response(StatusCode::OK, "")
            }
            Method::DELETE => {
                bucket_state.object_subresources.remove(&object_key);
                response(StatusCode::NO_CONTENT, "")
            }
            _ => xml_error("MethodNotAllowed", "method not allowed", StatusCode::METHOD_NOT_ALLOWED),
        };
    }

    match method {
        Method::HEAD => head_object(bucket_state, &key),
        Method::GET => {
            if query.contains_key("uploadId") {
                list_parts(bucket_state, &key, query.get("uploadId").map(String::as_str).unwrap_or_default())
            } else {
                get_object(bucket_state, &key, &headers, &state)
            }
        }
        Method::PUT => {
            if let (Some(part), Some(upload)) = (query.get("partNumber"), query.get("uploadId")) {
                upload_part(&state, bucket_state, &key, upload, part.parse().unwrap_or(0), body, &headers)
            } else if headers.contains_key("x-amz-copy-source") {
                copy_object(&state, bucket_state, &key, &headers)
            } else {
                put_object(bucket_state, &key, body, &headers)
            }
        }
        Method::POST => {
            if query.contains_key("uploads") {
                let id = format!("upload-{}", rand::random::<u64>());
                bucket_state.uploads.insert(id.clone(), MultipartState { key: key.clone(), ..MultipartState::default() });
                response(StatusCode::OK, format!("<InitiateMultipartUploadResult><Bucket></Bucket><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>", xml_escape(&key)))
            } else if let Some(upload) = query.get("uploadId") {
                complete_upload(&state, bucket_state, &key, upload, &body)
            } else if query.contains_key("select") {
                select_object(bucket_state, &key)
            } else {
                xml_error("MethodNotAllowed", "method not allowed", StatusCode::METHOD_NOT_ALLOWED)
            }
        }
        Method::DELETE => {
            if let Some(upload) = query.get("uploadId") {
                bucket_state.uploads.remove(upload);
                response(StatusCode::NO_CONTENT, "")
            } else {
                bucket_state.objects.remove(&key);
                response(StatusCode::NO_CONTENT, "")
            }
        }
        _ => xml_error("MethodNotAllowed", "method not allowed", StatusCode::METHOD_NOT_ALLOWED),
    }
}

fn governance_subresource(query: &HashMap<String, String>) -> Option<&str> {
    const SUBS: &[&str] = &[
        "acl", "cors", "lifecycle", "location", "logging", "notification", "ownershipcontrols", "ownershipControls",
        "policy", "publicaccessblock", "publicAccessBlock", "requestPayment", "restore", "retention", "legalhold",
        "tagging", "website",
    ];
    SUBS.iter().copied().find(|x| query.contains_key(*x))
}

fn canonical_subresource(value: &str) -> &str {
    match value {
        "requestPayment" => "requestpayment",
        "ownershipControls" => "ownershipcontrols",
        "publicAccessBlock" => "publicaccessblock",
        other => other,
    }
}

async fn handle_cloudfront(state: &MockState, method: Method, path: &str, body: Bytes) -> BoxedResponse {
    let rest = path.trim_start_matches("/2020-05-31/").trim_matches('/');
    let parts: Vec<&str> = rest.split('/').filter(|x| !x.is_empty()).collect();
    if parts == ["distribution"] && method == Method::GET {
        let mut x = String::from("<DistributionList><Items>");
        for d in state.cf_distributions.iter() {
            x.push_str(&format!("<DistributionSummary><Id>{}</Id><ARN>arn:aws:cloudfront::123456789012:distribution/{}</ARN><Status>Deployed</Status><Enabled>{}</Enabled><DomainName>{}.cloudfront.net</DomainName></DistributionSummary>", d.key(), d.key(), d.enabled, d.key()));
        }
        x.push_str("</Items></DistributionList>");
        return response(StatusCode::OK, x);
    }
    if parts == ["distribution"] && method == Method::POST {
        let id = format!("E{:010X}", rand::random::<u32>());
        let enabled = !String::from_utf8_lossy(&body).contains("<Enabled>false</Enabled>");
        let etag = format!("etag-{}", rand::random::<u32>());
        state.cf_distributions.insert(id.clone(), CloudFrontDistributionState { config: body.clone(), enabled, etag: etag.clone() });
        let x = format!("<Distribution><Id>{id}</Id><Status>Deployed</Status><DomainName>{id}.cloudfront.net</DomainName>{}</Distribution>", String::from_utf8_lossy(&body));
        return response(StatusCode::CREATED, x);
    }
    if parts.len() >= 2 && parts[0] == "distribution" {
        let id = parts[1];
        if parts.len() == 2 {
            return match method {
                Method::GET => {
                    let Some(d) = state.cf_distributions.get(id) else { return xml_error("NoSuchDistribution", "distribution missing", StatusCode::NOT_FOUND); };
                    let config = String::from_utf8_lossy(&d.config);
                    let inner = config.strip_prefix("<DistributionConfig>").and_then(|x| x.strip_suffix("</DistributionConfig>")).unwrap_or(config.as_ref());
                    let text = format!("<Distribution><Id>{id}</Id><Status>Deployed</Status><DomainName>{id}.cloudfront.net</DomainName><DistributionConfig>{inner}</DistributionConfig></Distribution>");
                    let mut r = response(StatusCode::OK, text);
                    r.headers_mut().insert("etag", format!("\"{}\"", d.etag).parse().unwrap());
                    r
                }
                Method::DELETE => {
                    state.cf_distributions.remove(id);
                    response(StatusCode::NO_CONTENT, "")
                }
                _ => xml_error("MethodNotAllowed", "method not allowed", StatusCode::METHOD_NOT_ALLOWED),
            };
        }
        if parts.len() == 3 && parts[2] == "config" && method == Method::PUT {
            if let Some(mut d) = state.cf_distributions.get_mut(id) {
                d.config = body.clone();
                d.enabled = !String::from_utf8_lossy(&body).contains("<Enabled>false</Enabled>");
                d.etag = format!("etag-{}", rand::random::<u32>());
                return response(StatusCode::OK, "");
            }
            return xml_error("NoSuchDistribution", "distribution missing", StatusCode::NOT_FOUND);
        }
        if parts.len() == 3 && parts[2] == "invalidation" && method == Method::POST {
            let inv = format!("I{:08X}", rand::random::<u32>());
            let text = String::from_utf8_lossy(&body);
            let paths = extract_tag_blocks(&text, "Path");
            state.cf_invalidations.insert((id.to_string(), inv.clone()), paths.clone());
            let rendered = paths.iter().map(|p| format!("<Path>{}</Path>", xml_escape(p))).collect::<String>();
            return response(StatusCode::CREATED, format!("<Invalidation><Id>{inv}</Id><Status>Completed</Status><InvalidationBatch><Paths><Items>{rendered}</Items></Paths></InvalidationBatch></Invalidation>"));
        }
        if parts.len() == 4 && parts[2] == "invalidation" && method == Method::GET {
            let inv = parts[3];
            let paths = state.cf_invalidations.get(&(id.to_string(), inv.to_string())).map(|x| x.clone()).unwrap_or_default();
            let rendered = paths.iter().map(|p| format!("<Path>{}</Path>", xml_escape(p))).collect::<String>();
            return response(StatusCode::OK, format!("<Invalidation><Id>{inv}</Id><Status>Completed</Status><InvalidationBatch><Paths><Items>{rendered}</Items></Paths></InvalidationBatch></Invalidation>"));
        }
    }
    xml_error("NotFound", "CloudFront mock route not found", StatusCode::NOT_FOUND)
}

fn list_buckets(state: &MockState) -> BoxedResponse {
    let mut s = String::from("<ListAllMyBucketsResult><Buckets>");
    for b in state.buckets.iter() {
        s.push_str(&format!("<Bucket><Name>{}</Name><CreationDate>2024-01-01T00:00:00Z</CreationDate></Bucket>", xml_escape(b.key())));
    }
    s.push_str("</Buckets></ListAllMyBucketsResult>");
    response(StatusCode::OK, s)
}

fn list_uploads(bucket: &BucketState) -> BoxedResponse {
    let mut s = String::from("<ListMultipartUploadsResult>");
    for u in bucket.uploads.iter() {
        s.push_str(&format!("<Upload><Key>{}</Key><UploadId>{}</UploadId><Initiated>2024-01-01T00:00:00Z</Initiated></Upload>", xml_escape(&u.key), xml_escape(u.key())));
    }
    s.push_str("</ListMultipartUploadsResult>");
    response(StatusCode::OK, s)
}

fn object_xml(key: &str, obj: &StoredObject) -> String {
    format!("<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>\"{}\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>", xml_escape(key), obj.last_modified, obj.etag, obj.data.len())
}

fn list_objects(bucket: &BucketState, query: &HashMap<String, String>, v2: bool) -> BoxedResponse {
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let delimiter = query.get("delimiter").cloned();
    let max_keys = query.get("max-keys").and_then(|v| v.parse::<usize>().ok()).unwrap_or(1000).max(1);
    let start_token = if v2 { query.get("continuation-token").cloned() } else { query.get("marker").cloned() };
    let start_after = query.get("start-after").cloned();
    let all_objects: BTreeMap<String, StoredObject> = bucket.objects.iter().map(|x| (x.key().clone(), x.value().clone())).collect();
    let mut keys: Vec<String> = all_objects.keys().filter(|k| k.starts_with(&prefix)).cloned().collect();
    keys.sort();
    if let Some(token) = &start_token {
        keys.retain(|k| k.as_str() > token.as_str());
    }
    if let Some(start) = &start_after {
        keys.retain(|k| k.as_str() > start.as_str());
    }
    let mut contents = Vec::new();
    let mut prefixes = Vec::new();
    let mut entries = 0usize;
    let mut last_returned: Option<String> = None;
    let mut truncated = false;
    for key in keys {
        if entries >= max_keys {
            truncated = true;
            break;
        }
        if let Some(d) = &delimiter {
            if let Some(rest) = key.strip_prefix(&prefix) {
                if let Some(pos) = rest.find(d) {
                    let cp = format!("{}{}", prefix, &rest[..pos + d.len()]);
                    if !prefixes.contains(&cp) {
                        prefixes.push(cp);
                        entries += 1;
                    }
                    last_returned = Some(key.clone());
                    continue;
                }
            }
        }
        if let Some(obj) = all_objects.get(&key) {
            contents.push(object_xml(&key, obj));
            entries += 1;
            last_returned = Some(key.clone());
        }
    }
    let mut s = String::from("<ListBucketResult>");
    s.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
    for c in contents { s.push_str(&c); }
    for p in prefixes { s.push_str(&format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", xml_escape(&p))); }
    if truncated {
        if let Some(last) = last_returned {
            if v2 {
                s.push_str(&format!("<NextContinuationToken>{}</NextContinuationToken>", xml_escape(&last)));
            } else {
                s.push_str(&format!("<NextMarker>{}</NextMarker>", xml_escape(&last)));
            }
        }
    }
    s.push_str("</ListBucketResult>");
    response(StatusCode::OK, s)
}

fn head_object(bucket: &BucketState, key: &str) -> BoxedResponse {
    let Some(obj) = bucket.objects.get(key) else {
        return xml_error("NoSuchKey", "key does not exist", StatusCode::NOT_FOUND);
    };
    let mut r = response(StatusCode::OK, "");
    let h = r.headers_mut();
    h.insert("content-length", obj.data.len().to_string().parse().unwrap());
    h.insert("accept-ranges", "bytes".parse().unwrap());
    h.insert("etag", format!("\"{}\"", obj.etag).parse().unwrap());
    h.insert("last-modified", now_http_time().parse().unwrap_or_else(|_| "Thu, 01 Jan 1970 00:00:00 GMT".parse().unwrap()));
    if let Some(ct) = &obj.content_type { h.insert("content-type", ct.parse().unwrap()); }
    for (k, v) in &obj.metadata { h.insert(format!("x-amz-meta-{k}").parse::<http::header::HeaderName>().unwrap(), v.parse().unwrap()); }
    r
}

fn get_object(bucket: &BucketState, key: &str, headers: &http::HeaderMap, state: &MockState) -> BoxedResponse {
    let Some(obj) = bucket.objects.get(key) else {
        return xml_error("NoSuchKey", "key does not exist", StatusCode::NOT_FOUND);
    };
    let etag = if state.faults.change_etag_mid_range.load(Ordering::Relaxed) { "changed".to_string() } else { obj.etag.clone() };
    if let Some(v) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
        if v.trim_matches('"') != etag {
            return xml_error("PreconditionFailed", "If-Match precondition failed", StatusCode::PRECONDITION_FAILED);
        }
    }
    let mut status = StatusCode::OK;
    let mut data = obj.data.clone();
    let mut content_range = None;
    if let Some(range) = headers.get("range").and_then(|v| v.to_str().ok()) {
        if let Some(spec) = range.strip_prefix("bytes=") {
            if let Some((a, b)) = spec.split_once('-') {
                let start = a.parse::<usize>().unwrap_or(0);
                let end = if b.is_empty() { data.len().saturating_sub(1) } else { b.parse::<usize>().unwrap_or(0) }.min(data.len().saturating_sub(1));
                if start >= data.len() || start > end {
                    return xml_error("InvalidRange", "invalid range", StatusCode::RANGE_NOT_SATISFIABLE);
                }
                data = data.slice(start..=end);
                content_range = Some(format!("bytes {start}-{end}/{}", obj.data.len()));
                status = StatusCode::PARTIAL_CONTENT;
            }
        }
    }
    let mut r = response(status, data);
    r.headers_mut().insert("etag", format!("\"{etag}\"").parse().unwrap());
    r.headers_mut().insert("accept-ranges", "bytes".parse().unwrap());
    r.headers_mut().insert("last-modified", now_http_time().parse().unwrap_or_else(|_| "Thu, 01 Jan 1970 00:00:00 GMT".parse().unwrap()));
    if let Some(cr) = content_range { r.headers_mut().insert("content-range", cr.parse().unwrap()); }
    r
}

fn put_object(bucket: &BucketState, key: &str, data: Bytes, headers: &http::HeaderMap) -> BoxedResponse {
    let mut metadata = HashMap::new();
    for (k, v) in headers {
        if let Some(name) = k.as_str().strip_prefix("x-amz-meta-") {
            metadata.insert(name.to_string(), v.to_str().unwrap_or_default().to_string());
        }
    }
    let obj = StoredObject {
        etag: md5_hex(&data),
        data,
        content_type: headers.get("content-type").and_then(|v| v.to_str().ok()).map(str::to_string),
        metadata,
        version_id: None,
        last_modified: now_s3_time(),
    };
    let etag = obj.etag.clone();
    bucket.objects.insert(key.to_string(), obj);
    let mut r = response(StatusCode::OK, "");
    r.headers_mut().insert("etag", format!("\"{etag}\"").parse().unwrap());
    r
}

fn parse_copy_source(v: &str) -> Option<(String, String)> {
    let trimmed = v.trim_start_matches('/');
    let (b, k) = trimmed.split_once('/')?;
    Some((percent_decode(b), percent_decode(k)))
}

fn copy_object(state: &MockState, bucket: &BucketState, dst_key: &str, headers: &http::HeaderMap) -> BoxedResponse {
    if state.faults.embedded_error_copy.load(Ordering::Relaxed) {
        return response(StatusCode::OK, "<Error><Code>InternalError</Code><Message>injected embedded copy error</Message></Error>");
    }
    let Some(v) = headers.get("x-amz-copy-source").and_then(|v| v.to_str().ok()) else {
        return xml_error("InvalidArgument", "missing copy source", StatusCode::BAD_REQUEST);
    };
    let Some((sb, sk)) = parse_copy_source(v) else {
        return xml_error("InvalidArgument", "invalid copy source", StatusCode::BAD_REQUEST);
    };
    let Some(src_bucket) = state.buckets.get(&sb) else {
        return xml_error("NoSuchBucket", "source bucket missing", StatusCode::NOT_FOUND);
    };
    let Some(mut obj) = src_bucket.objects.get(&sk).map(|x| x.clone()) else {
        return xml_error("NoSuchKey", "source key missing", StatusCode::NOT_FOUND);
    };
    if headers.get("x-amz-metadata-directive").and_then(|v| v.to_str().ok()).is_some_and(|v| v.eq_ignore_ascii_case("REPLACE")) {
        let mut metadata = HashMap::new();
        for (k, v) in headers {
            if let Some(name) = k.as_str().strip_prefix("x-amz-meta-") {
                metadata.insert(name.to_string(), v.to_str().unwrap_or_default().to_string());
            }
        }
        obj.metadata = metadata;
        if let Some(v) = headers.get("content-type").and_then(|v| v.to_str().ok()) { obj.content_type = Some(v.to_string()); }
    }
    obj.last_modified = now_s3_time();
    drop(src_bucket);
    bucket.objects.insert(dst_key.to_string(), obj.clone());
    response(StatusCode::OK, format!("<CopyObjectResult><LastModified>{}</LastModified><ETag>\"{}\"</ETag></CopyObjectResult>", now_s3_time(), obj.etag))
}

fn upload_part(state: &MockState, bucket: &BucketState, _key: &str, upload: &str, part: u32, body: Bytes, headers: &http::HeaderMap) -> BoxedResponse {
    if headers.contains_key("x-amz-copy-source") {
        if state.faults.embedded_error_copy.load(Ordering::Relaxed) {
            return response(StatusCode::OK, "<Error><Code>InternalError</Code><Message>injected embedded copy error</Message></Error>");
        }
        let Some((sb, sk)) = headers.get("x-amz-copy-source").and_then(|v| v.to_str().ok()).and_then(parse_copy_source) else {
            return xml_error("InvalidArgument", "invalid copy source", StatusCode::BAD_REQUEST);
        };
        let Some(src_obj) = state.buckets.get(&sb).and_then(|b| b.objects.get(&sk).map(|x| x.clone())) else {
            return xml_error("NoSuchKey", "source key missing", StatusCode::NOT_FOUND);
        };
        let mut data = src_obj.data.clone();
        if let Some(range) = headers.get("x-amz-copy-source-range").and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("bytes=")) {
            if let Some((a, b)) = range.split_once('-') {
                let start = a.parse::<usize>().unwrap_or(0);
                let end = b.parse::<usize>().unwrap_or(data.len() - 1).min(data.len() - 1);
                data = data.slice(start..=end);
            }
        }
        return store_part(bucket, upload, part, data);
    }
    store_part(bucket, upload, part, body)
}

fn store_part(bucket: &BucketState, upload: &str, part: u32, data: Bytes) -> BoxedResponse {
    let Some(up) = bucket.uploads.get(upload) else {
        return xml_error("NoSuchUpload", "upload does not exist", StatusCode::NOT_FOUND);
    };
    let etag = md5_hex(&data);
    up.parts.insert(part, UploadPart { data, etag: etag.clone() });
    let mut r = response(StatusCode::OK, "");
    r.headers_mut().insert("etag", format!("\"{etag}\"").parse().unwrap());
    r
}

fn extract_tag_blocks(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut pos = 0;
    while let Some(a) = xml[pos..].find(&open) {
        let start = pos + a + open.len();
        let Some(b) = xml[start..].find(&close) else { break };
        let raw = &xml[start..start + b];
        out.push(quick_xml::escape::unescape(raw).map(|text| text.into_owned()).unwrap_or_else(|_| raw.to_string()));
        pos = start + b + close.len();
    }
    out
}

fn extract_tag(xml: &str, tag: &str) -> Option<String> {
    extract_tag_blocks(xml, tag).into_iter().next()
}

fn complete_upload(state: &MockState, bucket: &BucketState, key: &str, upload: &str, body: &Bytes) -> BoxedResponse {
    if state.faults.embedded_error_complete.load(Ordering::Relaxed) {
        return response(StatusCode::OK, "<Error><Code>InternalError</Code><Message>injected embedded completion error</Message></Error>");
    }
    let Some(up_ref) = bucket.uploads.get(upload) else {
        return xml_error("NoSuchUpload", "upload does not exist", StatusCode::NOT_FOUND);
    };
    let xml = String::from_utf8_lossy(body);
    let mut requested = Vec::new();
    let mut previous_part = 0u32;
    for p in extract_tag_blocks(&xml, "Part") {
        let n = extract_tag(&p, "PartNumber").and_then(|x| x.parse::<u32>().ok()).unwrap_or(0);
        let e = extract_tag(&p, "ETag").unwrap_or_default().trim_matches('"').to_string();
        if n == 0 || n <= previous_part {
            return xml_error("InvalidPartOrder", "parts must be in ascending order without duplicates", StatusCode::BAD_REQUEST);
        }
        previous_part = n;
        requested.push((n, e));
    }
    if requested.is_empty() {
        return xml_error("InvalidRequest", "complete multipart request contains no parts", StatusCode::BAD_REQUEST);
    }
    let mut data = Vec::new();
    let mut md5s = Vec::new();
    for (n, requested_etag) in &requested {
        let Some(part) = up_ref.parts.get(n) else {
            return xml_error("InvalidPart", "missing part", StatusCode::BAD_REQUEST);
        };
        if &part.etag != requested_etag {
            return xml_error("InvalidPart", "part ETag does not match uploaded part", StatusCode::BAD_REQUEST);
        }
        data.extend_from_slice(&part.data);
        md5s.extend_from_slice(&hex::decode(&part.etag).unwrap_or_else(|_| vec![0; 16]));
    }
    let part_count = requested.len();
    drop(up_ref);
    let Some((_, up)) = bucket.uploads.remove(upload) else {
        return xml_error("NoSuchUpload", "upload does not exist", StatusCode::NOT_FOUND);
    };
    drop(up);
    let digest = md5_hex(&md5s);
    let etag = format!("{digest}-{part_count}");
    let bytes = Bytes::from(data);
    let obj = StoredObject { data: bytes, etag: etag.clone(), content_type: None, metadata: HashMap::new(), version_id: None, last_modified: now_s3_time() };
    bucket.objects.insert(key.to_string(), obj);
    response(StatusCode::OK, format!("<CompleteMultipartUploadResult><Location></Location><Key>{}</Key><ETag>\"{etag}\"</ETag></CompleteMultipartUploadResult>", xml_escape(key)))
}

fn list_parts(bucket: &BucketState, _key: &str, upload: &str) -> BoxedResponse {
    let Some(up) = bucket.uploads.get(upload) else {
        return xml_error("NoSuchUpload", "upload does not exist", StatusCode::NOT_FOUND);
    };
    let mut parts: Vec<_> = up.parts.iter().map(|x| (*x.key(), x.value().clone())).collect();
    parts.sort_by_key(|x| x.0);
    let mut s = String::from("<ListPartsResult><IsTruncated>false</IsTruncated>");
    for (n, p) in parts {
        s.push_str(&format!("<Part><PartNumber>{n}</PartNumber><ETag>\"{}\"</ETag><Size>{}</Size></Part>", p.etag, p.data.len()));
    }
    s.push_str("</ListPartsResult>");
    response(StatusCode::OK, s)
}

fn delete_objects(state: &MockState, bucket: &BucketState, body: &Bytes) -> BoxedResponse {
    let xml = String::from_utf8_lossy(body);
    let mut s = String::from("<DeleteResult>");
    let mut first = true;
    for obj in extract_tag_blocks(&xml, "Object") {
        let Some(key) = extract_tag(&obj, "Key") else { continue };
        if state.faults.partial_delete.load(Ordering::Relaxed) && first {
            first = false;
            s.push_str(&format!("<Error><Key>{}</Key><Code>AccessDenied</Code><Message>injected partial delete error</Message></Error>", xml_escape(&key)));
            continue;
        }
        first = false;
        bucket.objects.remove(&key);
        s.push_str(&format!("<Deleted><Key>{}</Key></Deleted>", xml_escape(&key)));
    }
    s.push_str("</DeleteResult>");
    response(StatusCode::OK, s)
}

fn select_object(bucket: &BucketState, key: &str) -> BoxedResponse {
    let Some(obj) = bucket.objects.get(key) else {
        return xml_error("NoSuchKey", "key does not exist", StatusCode::NOT_FOUND);
    };
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&encode_select_event("Cont", b""));
    bytes.extend_from_slice(&encode_select_event("Records", &obj.data));
    bytes.extend_from_slice(&encode_select_event("End", b""));
    let mut r = response(StatusCode::OK, bytes);
    r.headers_mut().insert("content-type", "application/octet-stream".parse().unwrap());
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_decoding() {
        let uri: http::Uri = "http://x/a?list-type=2&prefix=a%20b".parse().unwrap();
        let q = query_map(&uri);
        assert_eq!(q["prefix"], "a b");
    }

    #[test]
    fn multipart_xml_entities_are_decoded() {
        let part = "<Part><PartNumber>1</PartNumber><ETag>&#34;0123456789abcdef0123456789abcdef&#34;</ETag></Part>";
        assert_eq!(extract_tag(part, "ETag").as_deref(), Some("\"0123456789abcdef0123456789abcdef\""));
    }

    #[test]
    fn civil_date() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
    }
}
