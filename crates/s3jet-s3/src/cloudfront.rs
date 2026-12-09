use crate::signer::{canonical_query, sign_v4, uri_encode};
use crate::transport::{HttpsClient, TransportConfig, build_client};
use crate::xml;
use bytes::Bytes;
use http::{Method, Uri};
use http_body_util::BodyExt;
use s3jet_core::{Credentials, Result, S3JetError};
use time::OffsetDateTime;

pub const CLOUDFRONT_API_VERSION: &str = "2020-05-31";

#[derive(Clone)]
pub struct CloudFrontClient {
    http: HttpsClient,
    endpoint: Uri,
    credentials: Option<Credentials>,
    no_sign_request: bool,
}

impl CloudFrontClient {
    pub fn new(endpoint_url: Option<String>, credentials: Option<Credentials>, no_sign_request: bool, transport: &TransportConfig) -> Result<Self> {
        let endpoint_text = endpoint_url.unwrap_or_else(|| "https://cloudfront.amazonaws.com".into());
        let endpoint: Uri = endpoint_text.parse().map_err(|e| S3JetError::Config(format!("invalid CloudFront endpoint {endpoint_text}: {e}")))?;
        Ok(Self { http: build_client(transport)?, endpoint, credentials, no_sign_request })
    }

    fn authority(&self) -> String {
        let mut host = self.endpoint.host().unwrap_or("cloudfront.amazonaws.com").to_string();
        if let Some(port) = self.endpoint.port_u16() {
            let default = if self.endpoint.scheme_str() == Some("https") { 443 } else { 80 };
            if port != default {
                host.push_str(&format!(":{port}"));
            }
        }
        host
    }

    async fn raw(&self, method: Method, path: &str, query: Vec<(String, String)>, body: Bytes, extra_headers: Vec<(String, String)>) -> Result<(http::StatusCode, http::HeaderMap, Bytes)> {
        let authority = self.authority();
        let mut headers = vec![("host".to_string(), authority.clone())];
        headers.extend(extra_headers);
        if !self.no_sign_request {
            let creds = self.credentials.as_ref().ok_or_else(|| S3JetError::Auth("no credentials available".into()))?;
            let now = OffsetDateTime::now_utc();
            let signed = sign_v4(method.as_str(), path, &query, &headers, &body, "us-east-1", "cloudfront", creds, now, true);
            if let Some(auth) = signed.authorization {
                headers.push(("authorization".into(), auth));
            }
            headers.push(("x-amz-date".into(), signed.amz_date));
            headers.push(("x-amz-content-sha256".into(), signed.payload_hash));
            if let Some(token) = &creds.session_token {
                headers.push(("x-amz-security-token".into(), token.clone()));
            }
        }
        let scheme = self.endpoint.scheme_str().unwrap_or("https");
        let mut url = format!("{scheme}://{authority}{}", uri_encode(path, false));
        if !query.is_empty() {
            url.push('?');
            url.push_str(&canonical_query(&query));
        }
        let mut builder = http::Request::builder().method(method).uri(url);
        for (k, v) in headers {
            builder = builder.header(k, v);
        }
        let request = builder.body(http_body_util::Full::new(body)).map_err(|e| S3JetError::Http(e.to_string()))?;
        let response = self.http.request(request).await.map_err(|e| S3JetError::Http(e.to_string()))?;
        let status = response.status();
        let response_headers = response.headers().clone();
        let bytes = response.into_body().collect().await.map_err(|e| S3JetError::Http(e.to_string()))?.to_bytes();
        if !status.is_success() {
            let text = String::from_utf8_lossy(&bytes);
            if let Some(err) = xml::parse_error(&text) {
                return Err(S3JetError::s3(err.code, err.message, status.as_u16()));
            }
            return Err(S3JetError::s3(status.canonical_reason().unwrap_or("CloudFrontError"), text.trim(), status.as_u16()));
        }
        Ok((status, response_headers, bytes))
    }

    fn api_path(suffix: &str) -> String {
        format!("/{CLOUDFRONT_API_VERSION}/{suffix}")
    }

    pub async fn list_distributions(&self) -> Result<Vec<xml::CloudFrontDistributionSummary>> {
        let (_, _, body) = self.raw(Method::GET, &Self::api_path("distribution"), vec![], Bytes::new(), vec![]).await?;
        xml::parse_cloudfront_distributions(&String::from_utf8_lossy(&body))
    }

    pub async fn get_distribution(&self, id: &str) -> Result<xml::CloudFrontDistribution> {
        let (_, headers, body) = self.raw(Method::GET, &Self::api_path(&format!("distribution/{id}")), vec![], Bytes::new(), vec![]).await?;
        let mut out = xml::parse_cloudfront_distribution(&String::from_utf8_lossy(&body))?;
        out.etag = headers.get("etag").and_then(|v| v.to_str().ok()).map(|s| s.trim_matches('"').to_string());
        Ok(out)
    }

    pub async fn create_distribution(&self, config_xml: impl Into<Bytes>) -> Result<xml::CloudFrontDistribution> {
        let (_, _, body) = self.raw(Method::POST, &Self::api_path("distribution"), vec![], config_xml.into(), vec![("content-type".into(), "text/xml".into())]).await?;
        xml::parse_cloudfront_distribution(&String::from_utf8_lossy(&body))
    }

    pub async fn update_distribution(&self, id: &str, etag: Option<&str>, config_xml: impl Into<Bytes>) -> Result<()> {
        let headers = etag.map(|v| vec![("if-match".into(), format!("\"{}\"", v.trim_matches('"')))]).unwrap_or_default();
        self.raw(Method::PUT, &Self::api_path(&format!("distribution/{id}/config")), vec![], config_xml.into(), headers).await?;
        Ok(())
    }

    pub async fn delete_distribution(&self, id: &str, etag: Option<&str>) -> Result<()> {
        let headers = etag.map(|v| vec![("if-match".into(), format!("\"{}\"", v.trim_matches('"')))]).unwrap_or_default();
        self.raw(Method::DELETE, &Self::api_path(&format!("distribution/{id}")), vec![], Bytes::new(), headers).await?;
        Ok(())
    }

    pub async fn create_invalidation(&self, distribution_id: &str, paths: &[String]) -> Result<xml::CloudFrontInvalidation> {
        let caller = format!("s3jet-{}", OffsetDateTime::now_utc().unix_timestamp_nanos());
        let body = xml::cloudfront_invalidation_xml(paths, &caller);
        let (_, _, body) = self.raw(Method::POST, &Self::api_path(&format!("distribution/{distribution_id}/invalidation")), vec![], Bytes::from(body), vec![("content-type".into(), "text/xml".into())]).await?;
        xml::parse_cloudfront_invalidation(&String::from_utf8_lossy(&body))
    }

    pub async fn get_invalidation(&self, distribution_id: &str, invalidation_id: &str) -> Result<xml::CloudFrontInvalidation> {
        let (_, _, body) = self.raw(Method::GET, &Self::api_path(&format!("distribution/{distribution_id}/invalidation/{invalidation_id}")), vec![], Bytes::new(), vec![]).await?;
        xml::parse_cloudfront_invalidation(&String::from_utf8_lossy(&body))
    }
}
