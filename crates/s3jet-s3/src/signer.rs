use arc_swap::ArcSwap;
use hmac::{Hmac, Mac};
use s3jet_core::{Credentials, sha256_hex};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{LazyLock, Mutex};
use time::OffsetDateTime;
use time::macros::format_description;

type HmacSha256 = Hmac<Sha256>;
type HmacSha1 = Hmac<Sha1>;

#[derive(Debug, Clone)]
pub struct SignedRequest {
    pub authorization: Option<String>,
    pub amz_date: String,
    pub payload_hash: String,
}

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
struct SigningCacheKey {
    date: [u8; 8],
    region_len: u8,
    region: [u8; 32],
    service_len: u8,
    service: [u8; 16],
    access_len: u8,
    access: [u8; 128],
    secret_fingerprint: u64,
}

impl SigningCacheKey {
    fn new(date: &str, region: &str, service: &str, access_key_id: &str, secret_fingerprint: u64) -> Self {
        fn copy<const N: usize>(value: &str) -> (u8, [u8; N]) {
            let mut out = [0u8; N];
            let len = value.len().min(N);
            out[..len].copy_from_slice(&value.as_bytes()[..len]);
            (len as u8, out)
        }
        let mut date_key = [0u8; 8];
        let date_len = date.len().min(8);
        date_key[..date_len].copy_from_slice(&date.as_bytes()[..date_len]);
        let (region_len, region) = copy(region);
        let (service_len, service) = copy(service);
        let (access_len, access) = copy(access_key_id);
        Self { date: date_key, region_len, region, service_len, service, access_len, access, secret_fingerprint }
    }
}

static SIGNING_KEYS: LazyLock<ArcSwap<BTreeMap<SigningCacheKey, [u8; 32]>>> =
    LazyLock::new(|| ArcSwap::from_pointee(BTreeMap::new()));
static SIGNING_KEYS_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

pub fn uri_encode(s: &str, encode_slash: bool) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        let ok = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') || (!encode_slash && b == b'/');
        if ok {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

pub fn encode_query_component(s: &str) -> String {
    uri_encode(s, true)
}

pub fn canonical_uri(path: &str) -> String {
    if path.is_empty() {
        "/".into()
    } else {
        uri_encode(path, false)
    }
}

pub fn canonical_query(query: &[(String, String)]) -> String {
    let mut encoded: Vec<(String, String)> = query
        .iter()
        .map(|(k, v)| (encode_query_component(k), encode_query_component(v)))
        .collect();
    encoded.sort();
    let mut out = String::new();
    for (index, (key, value)) in encoded.iter().enumerate() {
        if index != 0 {
            out.push('&');
        }
        out.push_str(key);
        out.push('=');
        out.push_str(value);
    }
    out
}

fn normalize_header_value(v: &str) -> String {
    v.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn canonical_headers(headers: &[(String, String)]) -> (String, String) {
    let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (k, v) in headers {
        map.entry(k.to_ascii_lowercase())
            .or_default()
            .push(normalize_header_value(v));
    }
    let mut canonical = String::new();
    let mut signed = Vec::new();
    for (k, vals) in map {
        canonical.push_str(&k);
        canonical.push(':');
        canonical.push_str(&vals.join(","));
        canonical.push('\n');
        signed.push(k);
    }
    (canonical, signed.join(";"))
}

fn hmac_sha256(key: &[u8], data: &str) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts arbitrary keys");
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

fn signing_key(secret: &str, date: &str, region: &str, service: &str, access_key_id: &str, secret_fingerprint: u64) -> [u8; 32] {
    let cache_key = SigningCacheKey::new(date, region, service, access_key_id, secret_fingerprint);
    if let Some(k) = SIGNING_KEYS.load().get(&cache_key) {
        return *k;
    }
    let _guard = SIGNING_KEYS_LOCK.lock().expect("signing key cache mutex poisoned");
    if let Some(k) = SIGNING_KEYS.load().get(&cache_key) {
        return *k;
    }
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date);
    let k_region = hmac_sha256(&k_date, region);
    let k_service = hmac_sha256(&k_region, service);
    let k_signing_vec = hmac_sha256(&k_service, "aws4_request");
    let mut k_signing = [0u8; 32];
    k_signing.copy_from_slice(&k_signing_vec);
    let mut new_map = (**SIGNING_KEYS.load()).clone();
    if new_map.len() >= 64 {
        new_map.clear();
    }
    new_map.insert(cache_key, k_signing);
    SIGNING_KEYS.swap(std::sync::Arc::new(new_map));
    k_signing
}

pub fn format_amz_date(t: OffsetDateTime) -> (String, String) {
    let fmt = format_description!("[year][month][day]T[hour][minute][second]Z");
    let day = format_description!("[year][month][day]");
    (
        t.format(&fmt).unwrap_or_else(|_| "19700101T000000Z".into()),
        t.format(&day).unwrap_or_else(|_| "19700101".into()),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn sign_v4(
    method: &str,
    path: &str,
    query: &[(String, String)],
    headers: &[(String, String)],
    payload: &[u8],
    region: &str,
    service: &str,
    credentials: &Credentials,
    now: OffsetDateTime,
    unsigned_payload: bool,
) -> SignedRequest {
    let payload_hash = if unsigned_payload {
        "UNSIGNED-PAYLOAD".to_string()
    } else {
        sha256_hex(payload)
    };
    sign_v4_with_payload_hash(method, path, query, headers, &payload_hash, region, service, credentials, now)
}

#[allow(clippy::too_many_arguments)]
pub fn sign_v4_with_payload_hash(
    method: &str,
    path: &str,
    query: &[(String, String)],
    headers: &[(String, String)],
    payload_hash: &str,
    region: &str,
    service: &str,
    credentials: &Credentials,
    now: OffsetDateTime,
) -> SignedRequest {
    let (amz_date, date) = format_amz_date(now);
    let payload_hash = payload_hash.to_string();
    let mut all_headers = headers.to_vec();
    all_headers.push(("x-amz-date".into(), amz_date.clone()));
    if let Some(token) = &credentials.session_token {
        all_headers.push(("x-amz-security-token".into(), token.clone()));
    }
    if service == "s3" {
        all_headers.push(("x-amz-content-sha256".into(), payload_hash.clone()));
    }
    let (canonical_h, signed_h) = canonical_headers(&all_headers);
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        canonical_uri(path),
        canonical_query(query),
        canonical_h,
        signed_h,
        payload_hash
    );
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let key = signing_key(&credentials.secret_access_key, &date, region, service, &credentials.access_key_id, credentials.fingerprint());
    let signature = hex::encode(hmac_sha256(&key, &string_to_sign));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        credentials.access_key_id, scope, signed_h, signature
    );
    SignedRequest {
        authorization: Some(authorization),
        amz_date,
        payload_hash,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn presign_v4(
    method: &str,
    path: &str,
    query: &[(String, String)],
    host: &str,
    expires: u64,
    region: &str,
    service: &str,
    credentials: &Credentials,
    now: OffsetDateTime,
) -> Vec<(String, String)> {
    let (amz_date, date) = format_amz_date(now);
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let mut q = query.to_vec();
    q.push(("X-Amz-Algorithm".into(), "AWS4-HMAC-SHA256".into()));
    q.push(("X-Amz-Credential".into(), format!("{}/{scope}", credentials.access_key_id)));
    q.push(("X-Amz-Date".into(), amz_date));
    q.push(("X-Amz-Expires".into(), expires.to_string()));
    q.push(("X-Amz-SignedHeaders".into(), "host".into()));
    if let Some(token) = &credentials.session_token {
        q.push(("X-Amz-Security-Token".into(), token.clone()));
    }
    let canonical_request = format!(
        "{}\n{}\n{}\nhost:{}\n\nhost\nUNSIGNED-PAYLOAD",
        method.to_ascii_uppercase(),
        canonical_uri(path),
        canonical_query(&q),
        host
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        q.iter().find(|(k, _)| k == "X-Amz-Date").map(|(_, v)| v.as_str()).unwrap_or_default(),
        scope,
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let key = signing_key(&credentials.secret_access_key, &date, region, service, &credentials.access_key_id, credentials.fingerprint());
    q.push(("X-Amz-Signature".into(), hex::encode(hmac_sha256(&key, &string_to_sign))));
    q
}

pub fn canonical_resource_v2(path: &str, query: &[(String, String)]) -> String {
    const SUBRESOURCES: &[&str] = &[
        "acl", "cors", "delete", "legalhold", "lifecycle", "location", "logging", "notification",
        "ownershipControls", "partNumber", "policy", "publicAccessBlock", "requestPayment",
        "restore", "retention", "tagging", "uploadId", "uploads", "versionId", "versioning",
        "versions", "website",
    ];
    let mut resource = if path.is_empty() { "/".to_string() } else { path.to_string() };
    let mut selected: Vec<(&String, &String)> = query
        .iter()
        .filter(|(k, _)| SUBRESOURCES.iter().any(|s| s == k) || k.starts_with("response-"))
        .map(|(k, v)| (k, v))
        .collect();
    selected.sort_by(|a, b| a.0.cmp(b.0));
    if !selected.is_empty() {
        resource.push('?');
        for (i, (k, v)) in selected.iter().enumerate() {
            if i > 0 { resource.push('&'); }
            resource.push_str(k);
            if !v.is_empty() {
                resource.push('=');
                resource.push_str(v);
            }
        }
    }
    resource
}

pub fn sign_v2_string(secret: &str, string_to_sign: &str) -> String {
    let mut mac = HmacSha1::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary keys");
    mac.update(string_to_sign.as_bytes());
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, mac.finalize().into_bytes())
}

pub fn sign_v2_authorization(
    method: &str,
    content_md5: &str,
    content_type: &str,
    date: &str,
    amz_headers: &[(String, String)],
    resource: &str,
    credentials: &Credentials,
) -> String {
    let mut amz = BTreeMap::new();
    for (k, v) in amz_headers {
        if k.to_ascii_lowercase().starts_with("x-amz-") {
            amz.insert(k.to_ascii_lowercase(), normalize_header_value(v));
        }
    }
    let amz_string = amz
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect::<String>();
    let sts = format!(
        "{}\n{}\n{}\n{}\n{}{}",
        method.to_ascii_uppercase(),
        content_md5,
        content_type,
        date,
        amz_string,
        resource
    );
    format!(
        "AWS {}:{}",
        credentials.access_key_id,
        sign_v2_string(&credentials.secret_access_key, &sts)
    )
}

pub fn presign_v2(method: &str, path: &str, query: &[(String, String)], expires_epoch: u64, credentials: &Credentials) -> Vec<(String, String)> {
    let resource = canonical_resource_v2(path, query);
    let string_to_sign = format!("{}\n\n\n{}\n{}", method.to_ascii_uppercase(), expires_epoch, resource);
    let signature = sign_v2_string(&credentials.secret_access_key, &string_to_sign);
    let mut out = query.to_vec();
    out.push(("AWSAccessKeyId".into(), credentials.access_key_id.clone()));
    out.push(("Expires".into(), expires_epoch.to_string()));
    out.push(("Signature".into(), signature));
    if let Some(token) = &credentials.session_token {
        out.push(("x-amz-security-token".into(), token.clone()));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    fn creds() -> Credentials {
        Credentials::new("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY")
    }

    #[test]
    fn aws_sigv4_get_vector() {
        let signed = sign_v4(
            "GET",
            "/",
            &[("Action".into(), "ListUsers".into()), ("Version".into(), "2010-05-08".into())],
            &[("content-type".into(), "application/x-www-form-urlencoded; charset=utf-8".into()), ("host".into(), "iam.amazonaws.com".into())],
            b"",
            "us-east-1",
            "iam",
            &creds(),
            datetime!(2015-08-30 12:36:00 UTC),
            false,
        );
        assert!(signed.authorization.unwrap().contains("Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"));
    }

    #[test]
    fn repeated_slash_and_duplicate_query_preserved() {
        assert_eq!(canonical_uri("//a/./b"), "//a/./b");
        let q = canonical_query(&[("b".into(), "2".into()), ("a".into(), "z z".into()), ("a".into(), "a".into())]);
        assert_eq!(q, "a=a&a=z%20z&b=2");
    }

    #[test]
    fn sigv2_hmac() {
        use base64::Engine;
        let sig = sign_v2_string("Jefe", "what do ya want for nothing?");
        let raw = base64::engine::general_purpose::STANDARD.decode(sig).unwrap();
        assert_eq!(hex::encode(raw), "effcdf6ae5eb2fa2d27416d5f184df9c259a7c79");
    }
}
