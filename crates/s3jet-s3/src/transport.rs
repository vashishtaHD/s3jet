use dashmap::DashMap;
use http::Uri;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::client::WebPkiServerVerifier;
use rustls::{CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use s3jet_core::{Result, S3JetError};
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tower_service::Service;

const DNS_TTL: Duration = Duration::from_secs(60);

#[derive(Debug)]
struct DnsEntry {
    addrs: Vec<SocketAddr>,
    expires: Instant,
}

#[derive(Clone, Default)]
pub struct MultiIpConnector {
    cache: Arc<DashMap<String, DnsEntry>>,
    rotation: Arc<AtomicUsize>,
}

impl MultiIpConnector {
    pub fn new() -> Self {
        Self::default()
    }

    async fn resolve(&self, host: &str, port: u16) -> std::io::Result<Vec<SocketAddr>> {
        let cache_key = format!("{host}:{port}");
        if let Some(entry) = self.cache.get(&cache_key) {
            if entry.expires > Instant::now() && !entry.addrs.is_empty() {
                return Ok(entry.addrs.clone());
            }
        }
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
        if addrs.is_empty() {
            return Err(std::io::Error::new(std::io::ErrorKind::NotFound, format!("no addresses for {host}")));
        }
        self.cache.insert(cache_key, DnsEntry { addrs: addrs.clone(), expires: Instant::now() + DNS_TTL });
        Ok(addrs)
    }

    async fn connect_tcp(&self, host: &str, port: u16) -> std::io::Result<TcpStream> {
        let addrs = self.resolve(host, port).await?;
        let start = self.rotation.fetch_add(1, Ordering::Relaxed);
        let mut last_err = None;
        for i in 0..addrs.len() {
            let addr = addrs[(start + i) % addrs.len()];
            match tokio::time::timeout(Duration::from_secs(15), TcpStream::connect(addr)).await {
                Ok(Ok(s)) => {
                    let _ = s.set_nodelay(true);
                    return Ok(s);
                }
                Ok(Err(e)) => last_err = Some(e),
                Err(_) => last_err = Some(std::io::Error::new(std::io::ErrorKind::TimedOut, format!("connect to {addr} timed out"))),
            }
        }
        Err(last_err.unwrap_or_else(|| std::io::Error::other("no connectable address")))
    }
}

fn proxy_for(uri: &Uri) -> Option<Uri> {
    let host = uri.host()?.to_ascii_lowercase();
    if let Ok(no_proxy) = std::env::var("NO_PROXY").or_else(|_| std::env::var("no_proxy")) {
        for item in no_proxy.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let item = item.to_ascii_lowercase();
            if item == "*" || host == item || (item.starts_with('.') && host.ends_with(&item)) {
                return None;
            }
        }
    }
    let var = if uri.scheme_str() == Some("https") { "HTTPS_PROXY" } else { "HTTP_PROXY" };
    let raw = std::env::var(var).or_else(|_| std::env::var(var.to_ascii_lowercase())).ok()?;
    raw.parse().ok()
}

async fn connect_proxy_tunnel(mut stream: TcpStream, authority: &str) -> std::io::Result<TcpStream> {
    let req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut buf = vec![0u8; 4096];
    let mut used = 0usize;
    while used < buf.len() {
        let n = stream.read(&mut buf[used..]).await?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "proxy closed CONNECT response"));
        }
        used += n;
        if buf[..used].windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let text = String::from_utf8_lossy(&buf[..used]);
    if text.starts_with("HTTP/1.1 2") || text.starts_with("HTTP/1.0 2") {
        Ok(stream)
    } else {
        Err(std::io::Error::other(format!("proxy CONNECT failed: {}", text.lines().next().unwrap_or("unknown"))))
    }
}

impl Service<Uri> for MultiIpConnector {
    type Response = TokioIo<TcpStream>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            let host = uri.host().ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "URI missing host"))?.to_string();
            let port = uri.port_u16().unwrap_or(if uri.scheme_str() == Some("https") { 443 } else { 80 });
            let stream = if uri.scheme_str() == Some("https") {
                if let Some(proxy) = proxy_for(&uri) {
                    let phost = proxy.host().unwrap_or("").to_string();
                    let pport = proxy.port_u16().unwrap_or(8080);
                    let s = this.connect_tcp(&phost, pport).await?;
                    connect_proxy_tunnel(s, &format!("{host}:{port}")).await?
                } else {
                    this.connect_tcp(&host, port).await?
                }
            } else {
                this.connect_tcp(&host, port).await?
            };
            let _ = stream.set_nodelay(true);
            Ok(TokioIo::new(stream))
        })
    }
}

#[derive(Debug)]
struct NoVerify;

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ECDSA_NISTP521_SHA512,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

#[derive(Debug)]
struct NoHostnameVerifier {
    inner: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for NoHostnameVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self.inner.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now) {
            Ok(valid) => Ok(valid),
            Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. })) => Ok(ServerCertVerified::assertion()),
            Err(e) => Err(e),
        }
    }

    fn verify_tls12_signature(&self, message: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(&self, message: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

#[derive(Debug, Clone, Default)]
pub struct TransportConfig {
    pub concurrency: usize,
    pub ca_certs: Option<std::path::PathBuf>,
    pub client_cert: Option<std::path::PathBuf>,
    pub client_key: Option<std::path::PathBuf>,
    pub no_verify_ssl: bool,
    pub no_check_hostname: bool,
    pub no_connection_pooling: bool,
}

pub type HttpsClient = Client<hyper_rustls::HttpsConnector<MultiIpConnector>, http_body_util::Full<bytes::Bytes>>;

fn root_store(cfg: &TransportConfig) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = &cfg.ca_certs {
        let certs = load_pem_certs(path)?;
        let (added, rejected) = roots.add_parsable_certificates(certs);
        if added == 0 && rejected > 0 {
            return Err(S3JetError::Config(format!("no usable CA certificates in {}", path.display())));
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        for cert in native.certs {
            let _ = roots.add(cert);
        }
        if roots.is_empty() {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }
    }
    Ok(roots)
}

#[allow(deprecated)]
pub fn build_tls_config(cfg: &TransportConfig) -> Result<ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| S3JetError::Config(format!("TLS protocol setup failed: {e}")))?;
    let builder = if cfg.no_verify_ssl {
        builder.dangerous().with_custom_certificate_verifier(Arc::new(NoVerify))
    } else if cfg.no_check_hostname {
        let roots = Arc::new(root_store(cfg)?);
        let verifier = WebPkiServerVerifier::builder_with_provider(roots, provider)
            .build()
            .map_err(|e| S3JetError::Config(format!("certificate verifier setup failed: {e}")))?;
        builder.dangerous().with_custom_certificate_verifier(Arc::new(NoHostnameVerifier { inner: verifier }))
    } else {
        builder.with_root_certificates(root_store(cfg)?)
    };

    let tls = if let (Some(cert), Some(key)) = (&cfg.client_cert, &cfg.client_key) {
        let certs = load_pem_certs(cert)?;
        let key = load_private_key(key)?;
        builder.with_client_auth_cert(certs, key).map_err(|e| S3JetError::Config(format!("mTLS certificate setup failed: {e}")))?
    } else {
        builder.with_no_client_auth()
    };
    Ok(tls)
}

fn load_pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    use rustls::pki_types::pem::PemObject;
    CertificateDer::pem_file_iter(path)
        .map_err(|e| S3JetError::Config(format!("failed reading {}: {e}", path.display())))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| S3JetError::Config(format!("invalid PEM certificate in {}: {e}", path.display())))
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    use rustls::pki_types::pem::PemObject;
    PrivateKeyDer::from_pem_file(path)
        .map_err(|e| S3JetError::Config(format!("invalid private key in {}: {e}", path.display())))
}

pub fn build_client(cfg: &TransportConfig) -> Result<HttpsClient> {
    let tls = build_tls_config(cfg)?;
    let connector = HttpsConnectorBuilder::new()
        .with_tls_config(tls)
        .https_or_http()
        .enable_http1()
        .wrap_connector(MultiIpConnector::new());
    let mut builder = Client::builder(TokioExecutor::new());
    builder.pool_max_idle_per_host(cfg.concurrency.max(256));
    builder.pool_idle_timeout(Duration::from_secs(90));
    builder.http1_read_buf_exact_size(128 * 1024);
    if cfg.no_connection_pooling {
        builder.pool_max_idle_per_host(0);
    }
    Ok(builder.build(connector))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connector_defaults() {
        let _ = MultiIpConnector::new();
    }

    #[test]
    fn tls_config_builds() {
        let cfg = TransportConfig { no_verify_ssl: true, ..TransportConfig::default() };
        assert!(build_tls_config(&cfg).is_ok());
    }
}
