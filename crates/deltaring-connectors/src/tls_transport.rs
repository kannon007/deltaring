//! Unified Pure Safe-Rust Synchronous TCP / `rustls` TLS Transport (`tls_transport`).
//!
//! Shared across PostgreSQL (`SSLRequest`), MySQL (`CLIENT_SSL`), and Kafka (direct TLS):
//! `ring_crypto_provider()`, custom CA PEM (`rustls_pemfile`), OS + `webpki-roots` trust store,
//! `VerifyCa` via `rustls-webpki` (full CA/chain/expiry check skipping hostname), `Require`/
//! `VerifyFull`, `InsecureSkipVerify`, mTLS client cert+key, `server_name` SNI override, and
//! [`BufferedTransport`] (`BufReader::with_capacity(256 KiB)`) strictly post-TLS upgrade.

use std::fmt;
use std::fs::File;
use std::io::{self, BufReader, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::{Arc, Once};
use std::time::Duration;

use deltaring_connector::{ring_crypto_provider, TlsConfigSpec, TlsModeSpec};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms};
use rustls::{
    CertificateError, ClientConfig, ClientConnection, DigitallySignedStruct, OtherError,
    RootCertStore, SignatureScheme, StreamOwned,
};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};

/// Default read buffer size (`256 KiB`) attached strictly AFTER TLS upgrade.
pub const DEFAULT_READ_BUF_BYTES: usize = 256 * 1024;
static WARN_INSECURE_TCP_ONCE: Once = Once::new();

/// Synchronous byte stream supporting plaintext TCP or in-band / direct `rustls` TLS.
pub enum SyncTransport {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl fmt::Debug for SyncTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plain(_) => f.write_str("SyncTransport::Plain(..)"),
            Self::Tls(_) => f.write_str("SyncTransport::Tls(..)"),
        }
    }
}

impl SyncTransport {
    pub fn plain(stream: TcpStream) -> Self { Self::Plain(stream) }
    #[inline] pub fn is_tls(&self) -> bool { matches!(self, Self::Tls(_)) }

    pub fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        match self { Self::Plain(s) => s.set_read_timeout(dur), Self::Tls(s) => s.sock.set_read_timeout(dur) }
    }

    pub fn set_write_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        match self { Self::Plain(s) => s.set_write_timeout(dur), Self::Tls(s) => s.sock.set_write_timeout(dur) }
    }

    /// Upgrades a plaintext `TcpStream` in place to `rustls` TLS and completes the handshake.
    pub fn upgrade_tls(self, default_host: &str, tls: &TlsConfigSpec) -> io::Result<Self> {
        if !tls.mode.is_enabled() { return Ok(self); }
        let stream = match self {
            Self::Plain(s) => s,
            Self::Tls(_) => return Err(io::Error::new(ErrorKind::InvalidInput, "already upgraded to TLS")),
        };
        let cfg = build_rustls_client_config(tls)?;
        let raw_sni = tls.server_name.as_deref().unwrap_or(default_host).trim();
        let clean_sni = raw_sni.trim_start_matches('[').trim_end_matches(']');
        let server_name = ServerName::try_from(clean_sni.to_string())
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, format!("invalid TLS server_name '{clean_sni}'")))?;
        let conn = ClientConnection::new(cfg, server_name)
            .map_err(|e| io::Error::new(ErrorKind::InvalidInput, format!("TLS client init failed: {e}")))?;
        let mut tls_stream = Box::new(StreamOwned::new(conn, stream));
        while tls_stream.conn.is_handshaking() {
            tls_stream.conn.complete_io(&mut tls_stream.sock)?;
        }
        Ok(Self::Tls(tls_stream))
    }
}

impl Read for SyncTransport {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self { Self::Plain(s) => s.read(buf), Self::Tls(s) => s.read(buf) }
    }
}

impl Write for SyncTransport {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self { Self::Plain(s) => s.write(buf), Self::Tls(s) => s.write(buf) }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self { Self::Plain(s) => s.flush(), Self::Tls(s) => s.flush() }
    }
}

/// Post-TLS 256 KiB buffered reader + pass-through writer over [`SyncTransport`].
#[derive(Debug)]
pub struct BufferedTransport {
    inner: BufReader<SyncTransport>,
}

impl BufferedTransport {
    pub fn new(transport: SyncTransport) -> Self {
        Self { inner: BufReader::with_capacity(DEFAULT_READ_BUF_BYTES, transport) }
    }
    #[inline] pub fn is_tls(&self) -> bool { self.inner.get_ref().is_tls() }
    #[inline] pub fn buffer_len(&self) -> usize { self.inner.buffer().len() }
    pub fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> { self.inner.get_ref().set_read_timeout(dur) }
    pub fn set_write_timeout(&self, dur: Option<Duration>) -> io::Result<()> { self.inner.get_ref().set_write_timeout(dur) }
}

impl Read for BufferedTransport {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> { self.inner.read(buf) }
}

impl Write for BufferedTransport {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> { self.inner.get_mut().write(buf) }
    fn flush(&mut self) -> io::Result<()> { self.inner.get_mut().flush() }
}

fn load_pem_certs(path: &Path, label: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let f = File::open(path).map_err(|e| io::Error::new(e.kind(), format!("open {label} '{}': {e}", path.display())))?;
    let mut reader = BufReader::new(f);
    let mut certs = Vec::new();
    for item in rustls_pemfile::certs(&mut reader) {
        certs.push(item.map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("invalid PEM in {label} '{}': {e}", path.display())))?);
    }
    if certs.is_empty() {
        return Err(io::Error::new(ErrorKind::InvalidData, format!("no X.509 certs in {label} '{}'", path.display())));
    }
    Ok(certs)
}

fn load_pem_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    let f = File::open(path).map_err(|e| io::Error::new(e.kind(), format!("open client_key_path '{}': {e}", path.display())))?;
    let mut reader = BufReader::new(f);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("invalid key PEM '{}': {e}", path.display())))?
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, format!("no private key in '{}'", path.display())))
}

fn build_root_store(ca_cert_path: Option<&Path>) -> io::Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    if let Some(ca_path) = ca_cert_path {
        let (added, _) = roots.add_parsable_certificates(load_pem_certs(ca_path, "ca_cert_path")?);
        if added == 0 {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("no valid CA certs in '{}'", ca_path.display())));
        }
    } else {
        for cert in rustls_native_certs::load_native_certs().certs { let _ = roots.add(cert); }
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(roots)
}

pub(crate) fn build_rustls_client_config(tls: &TlsConfigSpec) -> io::Result<Arc<ClientConfig>> {
    if tls.client_cert_path.is_some() != tls.client_key_path.is_some() {
        return Err(io::Error::new(ErrorKind::InvalidInput, "mTLS requires both client_cert_path and client_key_path"));
    }
    let provider = ring_crypto_provider();
    let algs = provider.signature_verification_algorithms;
    let base = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(ErrorKind::InvalidInput, format!("TLS versions error: {e}")))?;
    let wants_auth = match tls.mode.normalized() {
        TlsModeSpec::VerifyFull | TlsModeSpec::Prefer | TlsModeSpec::Require => {
            base.with_root_certificates(build_root_store(tls.ca_cert_path.as_deref())?)
        }
        TlsModeSpec::VerifyCa => {
            let roots = Arc::new(build_root_store(tls.ca_cert_path.as_deref())?);
            base.dangerous().with_custom_certificate_verifier(Arc::new(VerifyCaVerifier { roots, algs }))
        }
        TlsModeSpec::InsecureSkipVerify => {
            WARN_INSECURE_TCP_ONCE.call_once(|| {
                eprintln!("[deltaring][WARN] TLS certificate verification disabled (insecure_skip_verify) for TCP transport");
            });
            base.dangerous().with_custom_certificate_verifier(Arc::new(InsecureSkipVerifier { algs }))
        }
        TlsModeSpec::Disable => return Err(io::Error::new(ErrorKind::InvalidInput, "TLS mode is disable")),
    };
    let cfg = match (&tls.client_cert_path, &tls.client_key_path) {
        (Some(cert_p), Some(key_p)) => wants_auth
            .with_client_auth_cert(load_pem_certs(cert_p, "client_cert_path")?, load_pem_key(key_p)?)
            .map_err(|e| io::Error::new(ErrorKind::InvalidInput, format!("invalid mTLS cert/key: {e}")))?,
        _ => wants_auth.with_no_client_auth(),
    };
    Ok(Arc::new(cfg))
}

#[derive(Debug)]
struct VerifyCaVerifier {
    roots: Arc<RootCertStore>,
    algs: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for VerifyCaVerifier {
    fn verify_server_cert(
        &self, end_entity: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>, _ocsp_response: &[u8], now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let cert = webpki::EndEntityCert::try_from(end_entity)
            .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
        cert.verify_for_usage(
            self.algs.all, &self.roots.roots, intermediates, now,
            webpki::KeyUsage::server_auth(), None, None,
        )
        .map_err(map_webpki_err)?;
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, msg: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(msg, cert, dss, &self.algs)
    }
    fn verify_tls13_signature(&self, msg: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(msg, cert, dss, &self.algs)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> { self.algs.supported_schemes() }
}

#[derive(Debug)]
struct InsecureSkipVerifier { algs: WebPkiSupportedAlgorithms }

impl ServerCertVerifier for InsecureSkipVerifier {
    fn verify_server_cert(
        &self, _ee: &CertificateDer<'_>, _inter: &[CertificateDer<'_>],
        _sn: &ServerName<'_>, _ocsp: &[u8], _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, msg: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(msg, cert, dss, &self.algs)
    }
    fn verify_tls13_signature(&self, msg: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(msg, cert, dss, &self.algs)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> { self.algs.supported_schemes() }
}

fn map_webpki_err(err: webpki::Error) -> rustls::Error {
    match err {
        webpki::Error::CertExpired { .. } => rustls::Error::InvalidCertificate(CertificateError::Expired),
        webpki::Error::CertNotValidYet { .. } => rustls::Error::InvalidCertificate(CertificateError::NotValidYet),
        webpki::Error::UnknownIssuer => rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer),
        other => rustls::Error::InvalidCertificate(CertificateError::Other(OtherError(Arc::new(other)))),
    }
}
