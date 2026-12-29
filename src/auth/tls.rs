//! TLS support for Kafka connections.
//!
//! This module provides TLS encryption using rustls. All public functions are
//! async and use `spawn_blocking` internally so that file I/O for certificates
//! and keys never blocks the Tokio runtime.
//!
//! The private implementation functions are synchronous — they are the single
//! source of truth for TLS configuration logic and are wrapped by the public
//! async API in a single `spawn_blocking` call per operation.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{WantsClientCert, WebPkiServerVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::UnixTime;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, CertificateRevocationListDer, PrivateKeyDer, ServerName};
use rustls::{CertificateError, DigitallySignedStruct, Error as RustlsError, SignatureScheme};
use rustls::{ClientConfig, ConfigBuilder, RootCertStore};
#[cfg(feature = "native-tls-roots")]
use rustls_native_certs::load_native_certs;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tracing::{debug, warn};

use crate::auth::{
    ClientIdentitySource, PemSource, TlsConfig, TlsIdentity, TlsIdentityProviderHandle,
};
use crate::error::{KrafkaError, Result};
use crate::util::AbortOnDrop;

// ---------------------------------------------------------------------------
// Public async API — each function wraps the sync implementation in a single
// `spawn_blocking` call so that file I/O never blocks the Tokio runtime.
// ---------------------------------------------------------------------------

/// Build a rustls [`ClientConfig`] from [`TlsConfig`].
///
/// A client identity provider is called first, in its own task and bounded
/// by `provider_timeout`. Then all file I/O (certificates, keys, native root
/// store), parsing and key decryption run inside `spawn_blocking` so they
/// never block the runtime.
///
/// When `verify_server_cert` is `false`, certificate verification is skipped
/// entirely. This is useful for local development with self-signed certificates
/// but **must not** be used in production — it exposes the connection to
/// man-in-the-middle attacks.
///
/// # Errors
///
/// Returns an error if certificate/key files cannot be read or parsed.
pub async fn build_tls_config(
    config: &TlsConfig,
    provider_timeout: Duration,
) -> Result<ClientConfig> {
    let fetched = match &config.client_identity {
        Some(ClientIdentitySource::Provider(provider)) => {
            Some(fetch_identity(provider, provider_timeout).await?)
        }
        _ => None,
    };
    // Cheap: in-memory material is behind `Arc`, so no key bytes are copied.
    let config = config.clone();
    tokio::task::spawn_blocking(move || {
        client_config(resolve_crypto_provider()?, &config, fetched.as_ref())
    })
    .await
    .map_err(|e| KrafkaError::config(format!("Failed to spawn blocking task: {e}")))?
}

/// Build a [`TlsConnector`] from [`TlsConfig`]; `provider_timeout` bounds a
/// client identity provider call.
///
/// Convenience wrapper around [`build_tls_config`] that produces a ready-to-use
/// connector for [`connect_tls`].
///
/// # Errors
///
/// Returns an error if certificate/key files cannot be read or parsed.
pub async fn build_tls_connector(
    config: &TlsConfig,
    provider_timeout: Duration,
) -> Result<TlsConnector> {
    let client_config = build_tls_config(config, provider_timeout).await?;
    Ok(TlsConnector::from(Arc::new(client_config)))
}

/// Call the client identity provider in its own task, bounded by `limit`.
///
/// A hung provider is a timeout and a panicking one an error, so neither
/// stalls a client build nor ends the periodic reload task.
async fn fetch_identity(
    provider: &TlsIdentityProviderHandle,
    limit: Duration,
) -> Result<TlsIdentity> {
    let provider = provider.clone();
    let mut task = AbortOnDrop(tokio::spawn(
        async move { provider.provide_identity().await },
    ));
    match tokio::time::timeout(limit, &mut task.0).await {
        Ok(Ok(identity)) => identity,
        Ok(Err(e)) => Err(KrafkaError::config(format!(
            "client identity provider failed: {e}"
        ))),
        Err(_) => Err(KrafkaError::timeout("client identity provider")),
    }
}

/// Connect with TLS using a pre-built connector.
///
/// Performs the TLS handshake on the provided TCP stream using the given
/// [`TlsConnector`]. When `sni_hostname` is `Some`, it overrides the
/// connection `hostname` for SNI (Server Name Indication).
pub async fn connect_tls(
    stream: TcpStream,
    hostname: &str,
    sni_hostname: Option<&str>,
    connector: &TlsConnector,
) -> Result<TlsStream<TcpStream>> {
    // Use explicit SNI hostname override if provided, otherwise connection hostname
    let sni_hostname = sni_hostname.unwrap_or(hostname);

    // Extract the bare hostname (no port, no brackets) using the shared helper
    let host = crate::util::extract_sni_hostname(sni_hostname)?.to_string();

    let server_name = ServerName::try_from(host)
        .map_err(|e| KrafkaError::config(format!("Invalid server name: {e}")))?;

    connector
        .connect(server_name, stream)
        .await
        .map_err(handshake_error)
}

/// Classify a failed TLS handshake: a TLS verdict is an authentication
/// error, anything else a retriable network error (see [`is_tls_verdict`]).
fn handshake_error(error: std::io::Error) -> KrafkaError {
    if is_tls_verdict(&error) {
        let hint = revocation_hint(&error).unwrap_or_default();
        KrafkaError::auth_with_source(format!("TLS handshake failed: {error}{hint}"), error)
    } else {
        KrafkaError::network(error)
    }
}

/// What to do about a certificate the revocation check refused.
fn revocation_hint(error: &std::io::Error) -> Option<&'static str> {
    let RustlsError::InvalidCertificate(reason) = error.get_ref()?.downcast_ref()? else {
        return None;
    };
    match reason {
        CertificateError::Revoked => {
            Some("; the certificate was revoked by its issuer: replace it on the broker")
        }
        CertificateError::UnknownRevocationStatus => Some(
            "; no configured revocation list comes from the issuer of a certificate in the \
             broker's chain: add that list with TlsConfig::with_crl, or check the broker's \
             own certificate only with with_crl_leaf_only",
        ),
        CertificateError::ExpiredRevocationList
        | CertificateError::ExpiredRevocationListContext { .. } => Some(
            "; a configured revocation list is past its next update: replace it and reload \
             with Kafka::refresh_tls or tls_reload_interval",
        ),
        _ => None,
    }
}

/// Whether a failed handshake is a TLS verdict — a certificate one side
/// rejected, a protocol alert — rather than the transport failing under it
/// (a reset, an EOF, a timeout). rustls reports a verdict as an
/// `InvalidData` I/O error wrapping a [`rustls::Error`].
pub(crate) fn is_tls_verdict(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::InvalidData
        && error
            .get_ref()
            .is_some_and(|inner| inner.is::<rustls::Error>())
}

// ---------------------------------------------------------------------------
// Private sync implementation — single source of truth for all TLS
// configuration logic. Wrapped by the public async API above.
// ---------------------------------------------------------------------------

/// Build a rustls [`ClientConfig`] synchronously.
///
/// The OIDC token endpoint's HTTPS client calls this; [`build_tls_config`]
/// calls the same [`client_config`], so both paths share one provider
/// selection and one trust-store rule. It cannot call a client identity
/// provider; the OIDC builder sets none.
#[cfg(any(feature = "oauth-oidc", test))]
pub(crate) fn build_tls_config_sync(config: &TlsConfig) -> Result<ClientConfig> {
    client_config(resolve_crypto_provider()?, config, None)
}

/// Build a [`ClientConfig`] on `provider`, with `fetched` the identity a
/// client identity provider returned for this build.
fn client_config(
    provider: Arc<CryptoProvider>,
    config: &TlsConfig,
    fetched: Option<&TlsIdentity>,
) -> Result<ClientConfig> {
    config.validate()?;
    if !config.verify_server_cert {
        // Warn once so operators have log evidence that insecure TLS is active.
        // Setting verify_server_cert=false is itself the explicit opt-in; no
        // feature flag or env var is required (matching franz-go, sarama, librdkafka).
        use std::sync::Once;
        static WARN_ONCE: Once = Once::new();
        WARN_ONCE.call_once(|| {
            warn!(
                "TLS certificate verification is disabled (verify_server_cert=false). \
                 This is insecure and must only be used for local development or testing \
                 with self-signed certificates. Never use in production."
            );
        });
        return build_insecure_tls_config(provider, config, fetched);
    }

    let root_store = load_root_store(config)?;
    // Never `ClientConfig::builder()`: that helper resolves the backend from
    // rustls' own crate features and *panics* when both `ring` and `aws_lc_rs`
    // are compiled in with no process-level provider installed. Cargo features
    // are additive, so `--features ring` keeps the default `aws-lc-rs`
    // and reaches exactly that state — as does `--all-features`. Going through
    // `resolve_crypto_provider` is what makes the additive-backend contract
    // documented in `lib.rs` true on the verifying path, not just the
    // `verify_server_cert = false` one.
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| KrafkaError::config(format!("Failed to set protocol versions: {e}")))?;
    let builder = if config.crls.is_empty() {
        builder.with_root_certificates(root_store)
    } else {
        builder.with_webpki_verifier(revocation_verifier(provider, root_store, config)?)
    };
    let client_auth = load_client_auth(config, fetched)?;
    let mut tls_config = finish_with_client_auth(builder, client_auth)?;

    if !config.alpn_protocols.is_empty() {
        tls_config.alpn_protocols.clone_from(&config.alpn_protocols);
    }

    Ok(tls_config)
}

/// Attach optional client‐certificate authentication to a builder that is
/// waiting for a client‐auth decision, producing the final [`ClientConfig`].
fn finish_with_client_auth(
    builder: ConfigBuilder<ClientConfig, WantsClientCert>,
    client_auth: Option<ClientAuth>,
) -> Result<ClientConfig> {
    if let Some((certs, key)) = client_auth {
        builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| KrafkaError::config(format!("Failed to set client auth: {e}")))
    } else {
        Ok(builder.with_no_client_auth())
    }
}

/// The usual verifier, which also refuses a certificate that a configured
/// list revokes or that no current list covers.
fn revocation_verifier(
    provider: Arc<CryptoProvider>,
    roots: RootCertStore,
    config: &TlsConfig,
) -> Result<Arc<WebPkiServerVerifier>> {
    let mut crls = Vec::new();
    for source in &config.crls {
        crls.extend(load_crls(source)?);
    }
    let mut builder = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
        .with_crls(crls)
        .enforce_revocation_expiration();
    if config.crl_leaf_only {
        builder = builder.only_check_end_entity_revocation();
    }
    builder.build().map_err(|e| {
        KrafkaError::config(format!(
            "Failed to use the certificate revocation lists: {e}"
        ))
    })
}

/// The lists of one source: one DER list, or every PEM `X509 CRL` block.
fn load_crls(source: &PemSource) -> Result<Vec<CertificateRevocationListDer<'static>>> {
    const WHAT: &str = "certificate revocation list";
    /// A DER list is an ASN.1 SEQUENCE; PEM is text.
    const DER_SEQUENCE: u8 = 0x30;

    let read;
    let (bytes, named): (&[u8], _) = match source {
        PemSource::Path(path) => {
            let named = Source::file(WHAT, path);
            read = std::fs::read(path)
                .map_err(|e| KrafkaError::config(format!("Failed to open {named}: {e}")))?;
            (&read, named)
        }
        PemSource::Pem(bytes) => (
            bytes,
            Source {
                what: WHAT,
                origin: Origin::Memory,
            },
        ),
    };
    if bytes.first() == Some(&DER_SEQUENCE) {
        return Ok(vec![bytes.to_vec().into()]);
    }
    let crls: Vec<_> = CertificateRevocationListDer::pem_slice_iter(bytes)
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| KrafkaError::config(format!("Failed to parse {named}: {e}")))?;
    if crls.is_empty() {
        return Err(KrafkaError::config(format!(
            "no revocation list found in {named}"
        )));
    }
    Ok(crls)
}

/// A piece of TLS material and where it came from, for error messages.
///
/// Messages name the item and its source, never the material: in-memory and
/// provider-supplied input has no path, and its bytes may be a key.
#[derive(Clone, Copy)]
struct Source<'a> {
    what: &'static str,
    origin: Origin<'a>,
}

#[derive(Clone, Copy)]
enum Origin<'a> {
    File(&'a str),
    Memory,
    Provider,
}

impl<'a> Source<'a> {
    fn file(what: &'static str, path: &'a str) -> Self {
        Self {
            what,
            origin: Origin::File(path),
        }
    }

    fn path(&self) -> Option<&'a str> {
        match self.origin {
            Origin::File(path) => Some(path),
            Origin::Memory | Origin::Provider => None,
        }
    }
}

impl std::fmt::Display for Source<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.origin {
            Origin::File(path) => write!(f, "{} file {path}", self.what),
            Origin::Memory => write!(f, "{} (in-memory PEM)", self.what),
            Origin::Provider => write!(f, "{} (identity provider)", self.what),
        }
    }
}

/// Load certificates from a PEM file.
fn load_certs(what: &'static str, path: &str) -> Result<Vec<CertificateDer<'static>>> {
    let source = Source::file(what, path);
    let certs = CertificateDer::pem_file_iter(Path::new(path))
        .map_err(|e| KrafkaError::config(format!("Failed to open {source}: {e}")))?
        .collect();
    non_empty_certs(certs, source)
}

/// Parse certificates from in-memory PEM.
fn parse_certs(pem: &[u8], source: Source<'_>) -> Result<Vec<CertificateDer<'static>>> {
    non_empty_certs(CertificateDer::pem_slice_iter(pem).collect(), source)
}

/// An input with no `CERTIFICATE` section is an error here, not later: an
/// empty CA bundle would otherwise build an empty trust store, and every
/// handshake would fail naming neither the setting nor the source.
fn non_empty_certs(
    certs: std::result::Result<Vec<CertificateDer<'static>>, rustls::pki_types::pem::Error>,
    source: Source<'_>,
) -> Result<Vec<CertificateDer<'static>>> {
    let certs = certs.map_err(|e| KrafkaError::config(format!("Failed to parse {source}: {e}")))?;
    if certs.is_empty() {
        return Err(KrafkaError::config(format!(
            "no certificates found in {source}"
        )));
    }
    Ok(certs)
}

/// Load a private key from a PEM file.
///
/// The file is opened once and its bytes parsed in memory, rather than opened
/// for a permissions check and then reopened by the parser. That closes the
/// window in which the file could be swapped between the two operations, and
/// guarantees the warning below describes the bytes actually loaded.
///
/// On Unix, warns if the file is group- or world-accessible
/// (permissions `& 0o077 != 0`).
fn load_private_key(path: &str, password: Option<&str>) -> Result<PrivateKeyDer<'static>> {
    use std::io::Read as _;

    let source = Source::file("client key", path);
    let mut file = File::open(Path::new(path))
        .map_err(|e| KrafkaError::config(format!("Failed to open {source}: {e}")))?;

    // Warn on overly permissive file permissions. Unix-only: Windows uses ACLs,
    // which have no meaningful equivalent to a mode bitmask.
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let Ok(meta) = file.metadata() {
            let mode = meta.mode();
            if mode & 0o077 != 0 {
                tracing::warn!(
                    "Private key file {path} has world/group-readable permissions \
                     (mode {mode:#o}). Consider restricting to owner-only (chmod 600)."
                );
            }
        }
    }

    // Zeroized on drop: the PEM text holds the private key in cleartext, and
    // the parsed `PrivateKeyDer` does not take ownership of this buffer. Sized
    // from the file so `read_to_end` never reallocates, which would free a
    // partial copy unzeroized.
    let len = file.metadata().map_or(0, |m| m.len());
    let mut pem = zeroize::Zeroizing::new(Vec::with_capacity(
        usize::try_from(len).unwrap_or(0).saturating_add(1),
    ));
    file.read_to_end(&mut pem)
        .map_err(|e| KrafkaError::config(format!("Failed to read {source}: {e}")))?;

    parse_private_key(&pem, source, password)
}

/// Parse a private key from PEM, whatever its source.
///
/// An `ENCRYPTED PRIVATE KEY` section is decrypted with `password` (see
/// [`decrypt_pkcs8_key`]). Legacy OpenSSL encryption is rejected with the
/// command that converts it, rather than surfacing as a parse failure.
fn parse_private_key(
    pem: &[u8],
    source: Source<'_>,
    password: Option<&str>,
) -> Result<PrivateKeyDer<'static>> {
    // Checked first: the legacy format keeps an ordinary `… PRIVATE KEY`
    // label, so the parser below would fail on its headers instead.
    if contains(pem, LEGACY_ENCRYPTED_HEADER) {
        let input = source.path().unwrap_or("<key-file>");
        return Err(KrafkaError::config(format!(
            "{source} uses legacy OpenSSL encryption (Proc-Type: 4,ENCRYPTED), \
             which is not supported; convert it to encrypted PKCS#8 with \
             `openssl pkcs8 -topk8 -v2 aes256 -in {input} -out <new-key-file>`"
        )));
    }

    if contains(pem, ENCRYPTED_PKCS8_BEGIN) {
        return decrypt_pkcs8_key(source, pem, password);
    }

    PrivateKeyDer::from_pem_slice(pem)
        .map_err(|e| KrafkaError::config(format!("Failed to parse {source}: {e}")))
}

/// PEM boundaries of a PKCS#8 `EncryptedPrivateKeyInfo` (RFC 7468 §11).
const ENCRYPTED_PKCS8_BEGIN: &[u8] = b"-----BEGIN ENCRYPTED PRIVATE KEY-----";
#[cfg(feature = "tls-encrypted-keys")]
const ENCRYPTED_PKCS8_END: &[u8] = b"-----END ENCRYPTED PRIVATE KEY-----";
/// RFC 1421 header marking a legacy OpenSSL-encrypted key.
const LEGACY_ENCRYPTED_HEADER: &[u8] = b"Proc-Type: 4,ENCRYPTED";

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    find(haystack, needle).is_some()
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Decrypt the `ENCRYPTED PRIVATE KEY` section of `pem` with `password`.
///
/// Supports PBES2 with PBKDF2 (HMAC-SHA-224/256/384/512) or scrypt, and
/// AES-128/192/256-CBC. PBES1 schemes and the HMAC-SHA-1 PRF stay disabled
/// (the `pkcs8` crate's `*-insecure` features); the error names the
/// conversion command instead.
#[cfg(feature = "tls-encrypted-keys")]
fn decrypt_pkcs8_key(
    source: Source<'_>,
    pem: &[u8],
    password: Option<&str>,
) -> Result<PrivateKeyDer<'static>> {
    use pkcs8::EncryptedPrivateKeyInfo;
    use pkcs8::der::Document;
    use rustls::pki_types::PrivatePkcs8KeyDer;

    let password = password.ok_or_else(|| {
        KrafkaError::config(format!(
            "{source} is encrypted; set its passphrase with \
             TlsConfig::with_client_key_password, TlsIdentity::with_key_password \
             or KAFKA_SSL_KEY_PASSWORD"
        ))
    })?;

    let malformed = || {
        KrafkaError::config(format!(
            "Failed to parse {source}: malformed ENCRYPTED PRIVATE KEY section"
        ))
    };
    let start = find(pem, ENCRYPTED_PKCS8_BEGIN).ok_or_else(malformed)?;
    let end = find(&pem[start..], ENCRYPTED_PKCS8_END)
        .map(|i| start + i + ENCRYPTED_PKCS8_END.len())
        .ok_or_else(malformed)?;
    let section = std::str::from_utf8(&pem[start..end]).map_err(|_| malformed())?;

    let (_, document) = Document::from_pem(section)
        .map_err(|e| KrafkaError::config(format!("Failed to parse {source}: {e}")))?;
    let info = EncryptedPrivateKeyInfo::try_from(document.as_bytes())
        .map_err(|e| KrafkaError::config(format!("Failed to parse {source}: {e}")))?;

    // A wrong passphrase and an unsupported scheme are indistinguishable to
    // the caller fixing it, so the message covers both.
    let decrypted = info.decrypt(password).map_err(|e| {
        KrafkaError::config(format!(
            "Failed to decrypt {source} ({e}): check the passphrase; \
             supported encryption is PKCS#8 PBES2 (PBKDF2 with HMAC-SHA-2, or scrypt) \
             with AES-CBC — re-encrypt other keys with `openssl pkcs8 -topk8 -v2 aes256`"
        ))
    })?;

    // `decrypted` is a `SecretDocument`, zeroized on drop. The one copy made
    // here is moved into rustls, which consumes it when the config is built;
    // that buffer and the backend's parsed key are freed by rustls without
    // zeroizing.
    Ok(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        decrypted.as_bytes().to_vec(),
    )))
}

#[cfg(not(feature = "tls-encrypted-keys"))]
fn decrypt_pkcs8_key(
    source: Source<'_>,
    _pem: &[u8],
    _password: Option<&str>,
) -> Result<PrivateKeyDer<'static>> {
    Err(KrafkaError::config(format!(
        "{source} is encrypted; decrypting it requires the \
         'tls-encrypted-keys' crate feature"
    )))
}

/// Load root certificate store.
///
/// Trust store construction follows the Kafka ecosystem convention (pinning):
///
/// | Configuration                         | Trust store contents                    |
/// |---------------------------------------|-----------------------------------------|
/// | Neither                               | webpki (Mozilla) roots — the default    |
/// | `with_ca_cert()` only                 | **CA certs only** (pinning)             |
/// | `with_native_roots()` only            | Platform roots only                     |
/// | `with_native_roots()` + `with_ca_cert()` | Platform roots + CA certs (additive) |
///
/// `with_ca_cert_pem()` follows the same rule as `with_ca_cert()`.
///
/// Pinning is the industry-standard behaviour for TLS clients (Java Kafka
/// client, librdkafka, Go `tls.Config`): when the caller explicitly provides
/// a CA, only that CA is trusted — default/native roots are **not** loaded
/// unless the caller also opts into them via `with_native_roots()`.
fn load_root_store(config: &TlsConfig) -> Result<RootCertStore> {
    let mut root_store = RootCertStore::empty();

    if let Some(ca) = &config.ca_cert {
        // When native roots are also requested, load them first so the
        // explicit CA certs are added on top (additive mode).
        if config.use_native_roots {
            load_default_roots(&mut root_store, config)?;
        }

        let certs = match ca {
            PemSource::Path(path) => load_certs("CA bundle", path)?,
            PemSource::Pem(pem) => parse_certs(
                pem,
                Source {
                    what: "CA bundle",
                    origin: Origin::Memory,
                },
            )?,
        };
        // Pinning: only the provided CA bundle is trusted (unless
        // `use_native_roots` was set above).
        for cert in certs {
            root_store
                .add(cert)
                .map_err(|e| KrafkaError::config(format!("Failed to add CA cert: {e}")))?;
        }
    } else {
        // No explicit CA: fall back to webpki or native roots.
        load_default_roots(&mut root_store, config)?;
    }

    Ok(root_store)
}

fn load_default_roots(root_store: &mut RootCertStore, config: &TlsConfig) -> Result<()> {
    if config.use_native_roots {
        #[cfg(feature = "native-tls-roots")]
        {
            let result = load_native_certs();
            if !result.errors.is_empty() {
                warn!(
                    error_count = result.errors.len(),
                    "Some native TLS root certificates could not be loaded"
                );
            }
            if result.certs.is_empty() {
                return Err(KrafkaError::config(
                    "No native TLS root certificates could be loaded",
                ));
            }
            for cert in result.certs {
                root_store.add(cert).map_err(|e| {
                    KrafkaError::config(format!("Failed to add native TLS root certificate: {e}"))
                })?;
            }
            return Ok(());
        }

        #[cfg(not(feature = "native-tls-roots"))]
        {
            return Err(KrafkaError::config(
                "TlsConfig::with_native_roots() requires the 'native-tls-roots' crate feature",
            ));
        }
    }

    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    Ok(())
}

type ClientAuth = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

/// Load client certificate + private key, if configured.
///
/// `fetched` is what the client identity provider returned for this build;
/// it is `None` unless the identity source is a provider.
///
/// A key passphrase with no key to decrypt is an error rather than ignored:
/// it means the client certificate was meant to be configured and is not.
fn load_client_auth(
    config: &TlsConfig,
    fetched: Option<&TlsIdentity>,
) -> Result<Option<ClientAuth>> {
    let password = config.client_key_password.as_deref().map(String::as_str);
    match &config.client_identity {
        Some(ClientIdentitySource::Files {
            cert_path,
            key_path,
        }) => {
            let certs = load_certs("client certificate", cert_path)?;
            let key = load_private_key(key_path, password)?;
            Ok(Some((certs, key)))
        }
        Some(ClientIdentitySource::Pem(identity)) => {
            parse_identity(identity, Origin::Memory, password).map(Some)
        }
        Some(ClientIdentitySource::Provider(_)) => {
            let identity = fetched.ok_or_else(|| {
                KrafkaError::config(
                    "a client identity provider is configured on a TLS config built \
                     synchronously; it is only called when a Kafka client is built",
                )
            })?;
            parse_identity(identity, Origin::Provider, password).map(Some)
        }
        None if config.client_key_password.is_some() => Err(KrafkaError::config(
            "a client key passphrase (with_client_key_password) is set but no client key \
             is configured; set the certificate and key with TlsConfig::with_client_cert, \
             with_client_cert_pem or with_client_identity_provider",
        )),
        None => Ok(None),
    }
}

/// Parse an in-memory identity; its own passphrase wins over `fallback`.
fn parse_identity(
    identity: &TlsIdentity,
    origin: Origin<'_>,
    fallback: Option<&str>,
) -> Result<ClientAuth> {
    let certs = parse_certs(
        identity.cert_chain_pem(),
        Source {
            what: "client certificate",
            origin,
        },
    )?;
    let key = parse_private_key(
        identity.private_key_pem(),
        Source {
            what: "client key",
            origin,
        },
        identity.key_password().or(fallback),
    )?;
    Ok((certs, key))
}

/// The process-default provider if the application installed one, else the
/// compiled-in backend: aws-lc-rs (`aws-lc-rs`) before ring.
///
/// aws-lc-rs offers the hybrid post-quantum `X25519MLKEM768` first; ring
/// offers no post-quantum group. An application that installs its own process-default
/// provider chooses the key-exchange groups itself.
///
/// # Errors
///
/// [`KrafkaError::Config`] when no provider is installed and no backend is
/// compiled in (`rustls-no-provider` alone).
pub(crate) fn resolve_crypto_provider() -> Result<Arc<CryptoProvider>> {
    let (provider, source) = match CryptoProvider::get_default() {
        Some(installed) => (Arc::clone(installed), "process default"),
        None => builtin_provider()?,
    };
    debug!(provider = source, "TLS crypto provider selected");
    Ok(provider)
}

#[cfg(feature = "aws-lc-rs")]
#[allow(clippy::unnecessary_wraps)]
fn builtin_provider() -> Result<(Arc<CryptoProvider>, &'static str)> {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    Ok((Arc::new(provider), "aws-lc-rs"))
}

// rustls deprecates its ring provider for lacking post-quantum key exchange;
// the `ring` feature selects it on purpose.
#[cfg(all(feature = "ring", not(feature = "aws-lc-rs")))]
#[allow(deprecated, clippy::unnecessary_wraps)]
fn builtin_provider() -> Result<(Arc<CryptoProvider>, &'static str)> {
    let provider = rustls::crypto::ring::default_provider();
    Ok((Arc::new(provider), "ring"))
}

/// The library's tests stand on Graviola where no backend is compiled in;
/// `tests/no_provider.rs` covers the build applications get.
#[cfg(all(test, not(any(feature = "ring", feature = "aws-lc-rs"))))]
#[allow(clippy::unnecessary_wraps)]
fn builtin_provider() -> Result<(Arc<CryptoProvider>, &'static str)> {
    Ok((Arc::new(rustls_graviola::default_provider()), "graviola"))
}

#[cfg(not(any(test, feature = "ring", feature = "aws-lc-rs")))]
fn builtin_provider() -> Result<(Arc<CryptoProvider>, &'static str)> {
    Err(KrafkaError::config(
        "TLS needs a crypto provider, and none is installed: call \
         `CryptoProvider::install_default()` on a rustls provider before \
         connecting, or enable krafka's `ring` or `aws-lc-rs` feature",
    ))
}

/// Create the insecure builder that skips certificate verification.
fn insecure_builder(
    provider: Arc<CryptoProvider>,
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>> {
    let verifier = Arc::new(NoServerCertVerifier::new(Arc::clone(&provider)));
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| KrafkaError::config(format!("Failed to set protocol versions: {e}")))?
        .dangerous()
        .with_custom_certificate_verifier(verifier))
}

/// Build a rustls [`ClientConfig`] that skips all certificate verification.
///
/// **Warning:** This disables TLS security and must only be used for local
/// development or testing. A `warn!` log is emitted by callers.
fn build_insecure_tls_config(
    provider: Arc<CryptoProvider>,
    config: &TlsConfig,
    fetched: Option<&TlsIdentity>,
) -> Result<ClientConfig> {
    let builder = insecure_builder(provider)?;
    let client_auth = load_client_auth(config, fetched)?;
    let mut tls_config = finish_with_client_auth(builder, client_auth)?;

    if !config.alpn_protocols.is_empty() {
        tls_config.alpn_protocols.clone_from(&config.alpn_protocols);
    }

    Ok(tls_config)
}

/// A certificate verifier that accepts any server certificate without validation.
///
/// Carries a reference to the [`CryptoProvider`] used when building the
/// [`ClientConfig`] so that `supported_verify_schemes` always returns schemes
/// consistent with that provider (instead of relying on the global default).
#[derive(Debug)]
struct NoServerCertVerifier {
    provider: Arc<CryptoProvider>,
}

impl NoServerCertVerifier {
    fn new(provider: Arc<CryptoProvider>) -> Self {
        Self { provider }
    }
}

impl ServerCertVerifier for NoServerCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// A connection reset in the middle of the handshake is the network
    /// failing, not the credentials: it must be retriable, so a rolling
    /// broker restart does not look like a revoked certificate.
    #[test]
    fn a_reset_during_the_handshake_is_a_network_error() {
        for kind in [
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::UnexpectedEof,
            std::io::ErrorKind::BrokenPipe,
        ] {
            let error = handshake_error(std::io::Error::new(kind, "peer went away"));
            assert!(
                matches!(error, KrafkaError::Network(ref io) if io.kind() == kind),
                "{kind:?} must stay a network error, got: {error:?}"
            );
            assert!(error.is_retriable());
            assert!(!error.is_fatal());
        }
    }

    /// A certificate the client rejects is an authentication error, and the
    /// rustls error stays reachable through `source()`.
    #[test]
    fn a_rejected_certificate_is_an_auth_error_with_its_cause() {
        let tls = rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer);
        let error = handshake_error(std::io::Error::new(std::io::ErrorKind::InvalidData, tls));
        assert!(matches!(error, KrafkaError::Auth { .. }), "got: {error:?}");
        assert!(error.is_fatal());
        assert!(!error.is_retriable());

        let mut cause = std::error::Error::source(&error);
        let mut found = false;
        while let Some(c) = cause {
            found |= c.downcast_ref::<std::io::Error>().is_some();
            cause = c.source();
        }
        assert!(found, "the I/O error must remain in the cause chain");
    }

    #[test]
    fn test_build_tls_config_defaults() {
        let config = TlsConfig::new();
        let result = build_tls_config_sync(&config);
        assert!(result.is_ok());
    }

    #[test]
    #[cfg(not(feature = "native-tls-roots"))]
    fn test_build_tls_config_native_roots_requires_feature() {
        // `with_native_roots()` is feature-gated, so set the field directly
        // to exercise the runtime fallback in `load_default_roots`.
        let mut config = TlsConfig::new();
        config.use_native_roots = true;
        let err = build_tls_config_sync(&config).unwrap_err();
        assert!(
            err.to_string().contains("native-tls-roots"),
            "expected native root feature error, got: {err}"
        );
    }

    #[test]
    fn test_build_tls_config_insecure_succeeds() {
        let config = TlsConfig::insecure();
        let result = build_tls_config_sync(&config);
        assert!(
            result.is_ok(),
            "insecure TLS config should succeed: {result:?}"
        );
    }

    #[test]
    fn test_load_certs_nonexistent() {
        let result = load_certs("CA bundle", "/nonexistent/path/cert.pem");
        assert!(result.is_err());
    }

    #[test]
    fn test_load_private_key_nonexistent() {
        let result = load_private_key("/nonexistent/path/key.pem", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_build_tls_connector() {
        let config = TlsConfig::new();
        let result = build_tls_config_sync(&config).map(|c| TlsConnector::from(Arc::new(c)));
        assert!(result.is_ok());
    }

    #[test]
    fn test_alpn_protocols_set() {
        let config = TlsConfig::new().with_kafka_alpn();
        let tls_config = build_tls_config_sync(&config).unwrap();
        assert_eq!(tls_config.alpn_protocols, vec![b"kafka".to_vec()]);
    }

    #[test]
    fn test_alpn_protocols_empty_by_default() {
        let config = TlsConfig::new();
        let tls_config = build_tls_config_sync(&config).unwrap();
        assert!(tls_config.alpn_protocols.is_empty());
    }

    #[test]
    fn test_alpn_custom_protocols() {
        let config = TlsConfig::new().with_alpn_protocols(vec![b"kafka".to_vec(), b"h2".to_vec()]);
        let tls_config = build_tls_config_sync(&config).unwrap();
        assert_eq!(
            tls_config.alpn_protocols,
            vec![b"kafka".to_vec(), b"h2".to_vec()]
        );
    }

    #[test]
    fn test_server_name_accepts_dns_and_ip_literals() {
        let ipv4 = crate::util::extract_sni_hostname("127.0.0.1:9092")
            .unwrap()
            .to_string();
        let ipv6 = crate::util::extract_sni_hostname("[::1]:9092")
            .unwrap()
            .to_string();
        let dns = crate::util::extract_sni_hostname("broker.example.com:9092")
            .unwrap()
            .to_string();

        assert!(ServerName::try_from(ipv4).is_ok());
        assert!(ServerName::try_from(ipv6).is_ok());
        assert!(ServerName::try_from(dns).is_ok());
    }

    /// Fixtures from OpenSSL 3: one P-256 key with a self-signed certificate,
    /// and that key in each encryption format (passphrase `krafka-test`).
    fn testdata(name: &str) -> String {
        format!("{}/src/auth/testdata/{name}", env!("CARGO_MANIFEST_DIR"))
    }

    fn client_auth_config(key: &str, password: Option<&str>) -> TlsConfig {
        let mut config = TlsConfig::new().with_client_cert(testdata("client.pem"), testdata(key));
        config.client_key_password = password.map(|p| zeroize::Zeroizing::new(p.to_string()));
        config
    }

    fn client_auth_error(key: &str, password: Option<&str>) -> String {
        build_tls_config_sync(&client_auth_config(key, password))
            .expect_err("loading the client key must fail")
            .to_string()
    }

    #[test]
    fn unencrypted_key_ignores_a_passphrase() {
        for password in [None, Some("krafka-test")] {
            build_tls_config_sync(&client_auth_config("client.key", password))
                .expect("an unencrypted key loads with or without a passphrase");
        }
    }

    /// Without this, the parser skips the unknown label and reports
    /// "no items found", which reads as an empty or wrong file.
    #[test]
    #[cfg(not(feature = "tls-encrypted-keys"))]
    fn encrypted_key_without_the_feature_names_the_feature() {
        let err = client_auth_error("client-pbes2.key", None);
        assert!(err.contains("tls-encrypted-keys"), "got: {err}");
    }

    #[test]
    fn legacy_encrypted_key_names_the_conversion() {
        let err = client_auth_error("client-legacy.key", Some("krafka-test"));
        assert!(err.contains("Proc-Type"), "got: {err}");
        assert!(err.contains("openssl pkcs8 -topk8"), "got: {err}");
    }

    /// The key must match the certificate, or rustls rejects the pair; a
    /// successful build therefore proves the decrypted bytes are the key.
    #[test]
    #[cfg(feature = "tls-encrypted-keys")]
    fn encrypted_pkcs8_keys_decrypt() {
        for key in ["client-pbes2.key", "client-scrypt.key"] {
            build_tls_config_sync(&client_auth_config(key, Some("krafka-test")))
                .unwrap_or_else(|e| panic!("{key} must decrypt: {e}"));
        }
    }

    #[test]
    #[cfg(feature = "tls-encrypted-keys")]
    fn encrypted_key_in_a_bundle_with_its_certificate_decrypts() {
        let dir = std::env::temp_dir().join(format!("krafka-tls-bundle-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let bundle = dir.join("bundle.pem");
        let mut pem = std::fs::read(testdata("client.pem")).unwrap();
        pem.extend(std::fs::read(testdata("client-pbes2.key")).unwrap());
        std::fs::write(&bundle, pem).unwrap();

        let path = bundle.to_str().unwrap();
        let mut config = TlsConfig::new().with_client_cert(path, path);
        config.client_key_password = Some(zeroize::Zeroizing::new("krafka-test".to_string()));
        let result = build_tls_config_sync(&config);

        std::fs::remove_dir_all(&dir).ok();
        result.expect("the key section of a certificate bundle must decrypt");
    }

    #[test]
    #[cfg(feature = "tls-encrypted-keys")]
    fn encrypted_key_without_a_passphrase_names_both_settings() {
        let err = client_auth_error("client-pbes2.key", None);
        assert!(err.contains("with_client_key_password"), "got: {err}");
        assert!(err.contains("KAFKA_SSL_KEY_PASSWORD"), "got: {err}");
    }

    #[test]
    #[cfg(feature = "tls-encrypted-keys")]
    fn wrong_passphrase_is_reported_as_such() {
        let err = client_auth_error("client-pbes2.key", Some("wrong"));
        assert!(err.contains("check the passphrase"), "got: {err}");
    }

    /// PBKDF2 with HMAC-SHA-1 needs the `pkcs8` crate's `sha1-insecure`
    /// feature, which stays off.
    #[test]
    #[cfg(feature = "tls-encrypted-keys")]
    fn sha1_prf_is_rejected_with_the_conversion() {
        let err = client_auth_error("client-pbes2-sha1.key", Some("krafka-test"));
        assert!(err.contains("openssl pkcs8 -topk8"), "got: {err}");
    }

    /// The passphrase would otherwise be dropped silently and the broker
    /// would see a client without a certificate.
    #[test]
    fn a_key_passphrase_without_a_key_is_a_config_error() {
        for mut config in [TlsConfig::new(), TlsConfig::insecure()] {
            config.client_key_password = Some(zeroize::Zeroizing::new("krafka-test".into()));
            let err = build_tls_config_sync(&config)
                .expect_err("a passphrase with no key must not be ignored")
                .to_string();
            assert!(err.contains("with_client_key_password"), "got: {err}");
            assert!(err.contains("no client key"), "got: {err}");
        }
    }

    // ── in-memory and provider-supplied material ─────────────────────────

    use super::test_support::{presented_by, testdata_bytes};
    use crate::auth::TlsIdentity;

    fn first_cert(name: &str) -> CertificateDer<'static> {
        parse_certs(
            &testdata_bytes(name),
            Source {
                what: "certificate",
                origin: Origin::Memory,
            },
        )
        .unwrap()
        .remove(0)
    }

    fn key_body_lines(name: &str) -> Vec<String> {
        String::from_utf8(testdata_bytes(name))
            .unwrap()
            .lines()
            .filter(|l| !l.starts_with("-----") && !l.contains(':') && !l.is_empty())
            .map(str::to_owned)
            .collect()
    }

    fn pem_auth_config(key: &str, password: Option<&str>) -> TlsConfig {
        let mut config = TlsConfig::new()
            .with_client_cert_pem(testdata_bytes("client.pem"), testdata_bytes(key));
        config.client_key_password = password.map(|p| zeroize::Zeroizing::new(p.to_string()));
        config
    }

    #[tokio::test]
    async fn mtls_from_in_memory_pem_presents_the_client_certificate() {
        let config = TlsConfig::new()
            .with_ca_cert_pem(testdata_bytes("ca.pem"))
            .with_client_cert_pem(testdata_bytes("client.pem"), testdata_bytes("client.key"));
        assert_eq!(config.ca_cert_path(), None);
        assert_eq!(config.client_cert_path(), None);
        assert_eq!(config.client_key_path(), None);

        let connector = build_tls_connector(&config, Duration::from_secs(30))
            .await
            .unwrap();
        let seen = presented_by(&connector).await.expect("handshake");
        assert_eq!(seen, Some(first_cert("client.pem")));
    }

    /// Every key the file path accepts or rejects, memory accepts or
    /// rejects the same way; a memory error names its source and carries
    /// neither a path nor the key.
    #[test]
    fn a_key_from_memory_loads_like_the_same_file() {
        let mut cases: Vec<(&str, Option<&str>)> = vec![
            ("client.key", None),
            ("client.key", Some("krafka-test")),
            ("client-legacy.key", Some("krafka-test")),
            ("client-pbes2.key", None),
            ("client-pbes2.key", Some("krafka-test")),
            ("client-scrypt.key", Some("krafka-test")),
            ("client-pbes2-sha1.key", Some("krafka-test")),
        ];
        if cfg!(feature = "tls-encrypted-keys") {
            cases.push(("client-pbes2.key", Some("wrong")));
        }
        for (key, password) in cases {
            let from_file = build_tls_config_sync(&client_auth_config(key, password));
            let from_memory = build_tls_config_sync(&pem_auth_config(key, password));
            assert_eq!(
                from_file.is_ok(),
                from_memory.is_ok(),
                "{key} {password:?}: file {from_file:?}, memory {from_memory:?}"
            );
            if let Err(e) = from_memory {
                let err = e.to_string();
                assert!(err.contains("client key (in-memory PEM)"), "got: {err}");
                assert!(!err.contains("testdata"), "a path in: {err}");
                for line in key_body_lines(key) {
                    assert!(!err.contains(&line), "key material in: {err}");
                }
            }
        }
    }

    #[test]
    fn legacy_encrypted_key_in_memory_names_the_conversion_without_a_path() {
        let err = build_tls_config_sync(&pem_auth_config("client-legacy.key", None))
            .unwrap_err()
            .to_string();
        assert!(err.contains("Proc-Type"), "got: {err}");
        assert!(err.contains("-in <key-file>"), "got: {err}");
    }

    // ── Certificate revocation lists ────────────────────────────────────

    /// The test chain is broker ← intermediate ← root, so a whole-chain check
    /// needs a list from the intermediate and one from the root.
    fn crl_config(lists: &[&str]) -> TlsConfig {
        lists.iter().fold(
            TlsConfig::new().with_ca_cert_pem(testdata_bytes("crl/root.pem")),
            |tls, list| tls.with_crl(testdata(&format!("crl/{list}"))),
        )
    }

    async fn crl_handshake(config: &TlsConfig) -> Result<()> {
        let connector = build_tls_connector(config, Duration::from_secs(30)).await?;
        test_support::presented_to("crl/broker-chain.pem", "crl/broker.key", &connector)
            .await
            .map(|_| ())
    }

    #[tokio::test]
    async fn crl_decides_the_handshake() {
        const REVOKED: &str = "revoked by its issuer";
        const UNKNOWN: &str = "no configured revocation list";
        const EXPIRED: &str = "past its next update";
        let cases: [(&[&str], bool, Option<&str>); 11] = [
            // Lists, broker's certificate only, why it is refused.
            (&[], false, None),
            (&["inter.crl.pem", "root.crl.pem"], false, None),
            (
                &["root.crl.pem", "inter-revokes-broker.crl.pem"],
                false,
                Some(REVOKED),
            ),
            // The form authorities publish.
            (
                &["root.crl.pem", "inter-revokes-broker.crl"],
                false,
                Some(REVOKED),
            ),
            (
                &["inter.crl.pem", "root-revokes-inter.crl.pem"],
                false,
                Some(REVOKED),
            ),
            (
                &["root.crl.pem", "inter-expired.crl.pem"],
                false,
                Some(EXPIRED),
            ),
            (&["inter.crl.pem"], false, Some(UNKNOWN)),
            (&["root.crl.pem"], false, Some(UNKNOWN)),
            (&["inter.crl.pem"], true, None),
            (&["inter-revokes-broker.crl.pem"], true, Some(REVOKED)),
            (&["root.crl.pem"], true, Some(UNKNOWN)),
        ];
        for (lists, leaf_only, refused) in cases {
            let mut config = crl_config(lists);
            if leaf_only {
                config = config.with_crl_leaf_only();
            }
            let outcome = crl_handshake(&config).await;
            match (refused, outcome) {
                (None, outcome) => outcome.unwrap_or_else(|e| panic!("{lists:?}: {e}")),
                (Some(why), outcome) => {
                    let error = outcome.expect_err(&format!("{lists:?} must refuse"));
                    assert!(
                        matches!(error, KrafkaError::Auth { .. }),
                        "{lists:?}: {error}"
                    );
                    assert!(error.is_fatal(), "{lists:?}: {error}");
                    assert!(error.to_string().contains(why), "{lists:?}: {error}");
                }
            }
        }
    }

    /// Several PEM blocks in one source count like several sources.
    #[tokio::test]
    async fn crl_from_memory_may_hold_several_lists() {
        let mut both = testdata_bytes("crl/root.crl.pem");
        both.extend(testdata_bytes("crl/inter.crl.pem"));
        crl_handshake(&crl_config(&[]).with_crl_pem(both))
            .await
            .unwrap();

        let mut revoked = testdata_bytes("crl/root.crl.pem");
        revoked.extend(testdata_bytes("crl/inter-revokes-broker.crl.pem"));
        crl_handshake(&crl_config(&[]).with_crl_pem(revoked))
            .await
            .unwrap_err();
    }

    #[test]
    fn crl_source_without_a_usable_list_is_a_configuration_error() {
        let base = || crl_config(&[]);
        let cases = [
            (base().with_crl_pem(""), "no revocation list found"),
            (
                base().with_crl_pem(testdata_bytes("ca.pem")),
                "no revocation list found",
            ),
            (
                base().with_crl_pem([0x30, 0x03, 1, 2, 3]),
                "revocation lists",
            ),
            (
                base().with_crl("/nonexistent/list.crl"),
                "/nonexistent/list.crl",
            ),
            (
                TlsConfig::insecure().with_crl(testdata("crl/inter.crl.pem")),
                "no effect",
            ),
        ];
        for (config, expected) in cases {
            let error = build_tls_config_sync(&config).expect_err(expected);
            assert!(matches!(error, KrafkaError::Config { .. }), "{error}");
            assert!(error.to_string().contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn material_with_no_certificate_is_rejected_at_build() {
        let dir = std::env::temp_dir().join(format!("krafka-tls-empty-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let empty = dir.join("empty.pem");
        std::fs::write(&empty, b"").unwrap();

        let configs = [
            TlsConfig::new().with_ca_cert_pem(Vec::new()),
            TlsConfig::new().with_ca_cert_pem(testdata_bytes("client.key")),
            TlsConfig::new().with_ca_cert(empty.to_str().unwrap()),
            TlsConfig::new().with_client_cert_pem(Vec::new(), testdata_bytes("client.key")),
        ];
        let errors: Vec<String> = configs
            .iter()
            .map(|c| build_tls_config_sync(c).unwrap_err().to_string())
            .collect();
        std::fs::remove_dir_all(&dir).ok();

        for err in errors {
            assert!(err.contains("no certificates found in"), "got: {err}");
        }
    }

    /// Pinning: the bundle is the whole trust store, with no default roots
    /// added, whatever its size.
    #[test]
    fn an_in_memory_ca_bundle_is_the_whole_trust_store() {
        let mut two = testdata_bytes("ca.pem");
        two.extend(testdata_bytes("client.pem"));
        for (pem, certs) in [(testdata_bytes("ca.pem"), 1), (two, 2)] {
            let store = load_root_store(&TlsConfig::new().with_ca_cert_pem(pem)).unwrap();
            assert_eq!(store.len(), certs);
        }
    }

    #[tokio::test]
    async fn an_in_memory_ca_pins() {
        // `client.pem` is a CA, but not the one that issued `server.pem`.
        let config = TlsConfig::new().with_ca_cert_pem(testdata_bytes("client.pem"));
        let connector = build_tls_connector(&config, Duration::from_secs(30))
            .await
            .unwrap();
        assert!(presented_by(&connector).await.is_err());
    }

    #[test]
    fn a_provider_identity_is_parsed_and_named_as_such() {
        let config = TlsConfig::new()
            .with_client_identity_provider(|| async { Ok(TlsIdentity::from_pem("", Vec::new())) });
        let good =
            TlsIdentity::from_pem(testdata_bytes("client.pem"), testdata_bytes("client.key"));
        client_config(test_support::provider(), &config, Some(&good)).unwrap();

        let bad = TlsIdentity::from_pem(testdata_bytes("client.pem"), b"not a key".to_vec());
        let err = client_config(test_support::provider(), &config, Some(&bad))
            .unwrap_err()
            .to_string();
        assert!(err.contains("client key (identity provider)"), "got: {err}");

        // Only a synchronous build can reach a provider without fetching it.
        let err = build_tls_config_sync(&config).unwrap_err().to_string();
        assert!(err.contains("identity provider"), "got: {err}");
    }

    #[test]
    #[cfg(feature = "tls-encrypted-keys")]
    fn an_identity_passphrase_wins_over_the_config_one() {
        let identity = |password: Option<&str>| {
            let id = TlsIdentity::from_pem(
                testdata_bytes("client.pem"),
                testdata_bytes("client-pbes2.key"),
            );
            match password {
                Some(p) => id.with_key_password(p),
                None => id,
            }
        };
        let config = |password: &str| {
            TlsConfig::new()
                .with_client_identity_provider(|| async {
                    Ok(TlsIdentity::from_pem("", Vec::new()))
                })
                .with_client_key_password(password)
        };
        let build = |config: &TlsConfig, id: &TlsIdentity| {
            client_config(test_support::provider(), config, Some(id))
        };

        build(&config("wrong"), &identity(Some("krafka-test")))
            .expect("the identity's own passphrase");
        build(&config("krafka-test"), &identity(None))
            .expect("the config's passphrase as fallback");
        build(&config("krafka-test"), &identity(Some("wrong")))
            .expect_err("the identity's passphrase is used, not the config's");
    }

    // ── key exchange ─────────────────────────────────────────────────────

    #[cfg(feature = "aws-lc-rs")]
    /// Accept one TLS 1.3 connection with `server`, then report the group
    /// the client negotiated and whether it took a HelloRetryRequest.
    async fn handshake(
        server: rustls::ServerConfig,
        client: ClientConfig,
    ) -> Result<(rustls::NamedGroup, rustls::HandshakeKind)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _ = acceptor.accept(tcp).await;
        });

        let tcp = TcpStream::connect(&addr).await.unwrap();
        let result = connect_tls(tcp, &addr, None, &TlsConnector::from(Arc::new(client)))
            .await
            .map(|tls| {
                let conn = tls.get_ref().1;
                (
                    conn.negotiated_key_exchange_group().unwrap().name(),
                    conn.handshake_kind().unwrap(),
                )
            });
        server.await.unwrap();
        result
    }

    /// A TLS 1.3 server holding `server.pem` (issued by `ca.pem`) that
    /// accepts exactly `kx_groups`.
    #[cfg(feature = "aws-lc-rs")]
    fn server_offering(
        kx_groups: Vec<&'static dyn rustls::crypto::SupportedKxGroup>,
    ) -> rustls::ServerConfig {
        let provider = CryptoProvider {
            kx_groups,
            ..rustls::crypto::aws_lc_rs::default_provider()
        };
        rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                load_certs("certificate", &testdata("server.pem")).unwrap(),
                load_private_key(&testdata("server.key"), None).unwrap(),
            )
            .unwrap()
    }

    #[cfg(feature = "aws-lc-rs")]
    fn trusting_test_ca() -> TlsConfig {
        TlsConfig::new().with_ca_cert(testdata("ca.pem"))
    }

    #[cfg(feature = "aws-lc-rs")]
    mod post_quantum {
        use super::*;
        use rustls::crypto::aws_lc_rs::{DEFAULT_KX_GROUPS, kx_group};
        use rustls::{HandshakeKind, NamedGroup};

        #[test]
        fn the_hybrid_group_is_offered_first() {
            let first = test_support::provider().kx_groups[0].name();
            assert_eq!(first, NamedGroup::X25519MLKEM768);
        }

        #[tokio::test]
        async fn a_pq_only_server_negotiates_x25519mlkem768() {
            let (group, kind) = handshake(
                server_offering(vec![kx_group::X25519MLKEM768]),
                build_tls_config_sync(&trusting_test_ca()).unwrap(),
            )
            .await
            .expect("aws-lc-rs must complete a handshake with a PQ-only server");
            assert_eq!(group, NamedGroup::X25519MLKEM768);
            assert_eq!(kind, HandshakeKind::Full);
        }

        /// The first ClientHello carries the hybrid share, so a server that
        /// prefers it needs no HelloRetryRequest.
        #[tokio::test]
        async fn a_hybrid_capable_server_negotiates_it_without_a_retry() {
            let (group, kind) = handshake(
                server_offering(DEFAULT_KX_GROUPS.to_vec()),
                build_tls_config_sync(&trusting_test_ca()).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(group, NamedGroup::X25519MLKEM768);
            assert_eq!(kind, HandshakeKind::Full);
        }

        /// The groups of a broker on Java 17 or 21. The first ClientHello has
        /// a secp384r1 share as well, so the fallback costs no round trip.
        #[tokio::test]
        async fn a_classical_only_server_is_reached_without_a_retry() {
            let (group, kind) = handshake(
                server_offering(vec![
                    kx_group::X25519,
                    kx_group::SECP256R1,
                    kx_group::SECP384R1,
                ]),
                build_tls_config_sync(&trusting_test_ca()).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(group, NamedGroup::secp384r1);
            assert_eq!(kind, HandshakeKind::Full);
        }

        /// Negative control: a server that accepts neither share sent first
        /// asks for another one.
        #[tokio::test]
        async fn a_server_without_either_first_share_needs_a_retry() {
            let (group, kind) = handshake(
                server_offering(vec![kx_group::X25519]),
                build_tls_config_sync(&trusting_test_ca()).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(group, NamedGroup::X25519);
            assert_eq!(kind, HandshakeKind::FullWithHelloRetryRequest);
        }

        /// Negative control: the PQ-only server refuses a client that cannot
        /// offer the hybrid group, which is what krafka builds on `ring`.
        #[cfg(feature = "ring")]
        #[tokio::test]
        async fn ring_cannot_reach_a_pq_only_server() {
            #[allow(deprecated)]
            let ring = Arc::new(rustls::crypto::ring::default_provider());
            assert!(
                ring.kx_groups
                    .iter()
                    .all(|g| g.name() != NamedGroup::X25519MLKEM768)
            );
            let result = handshake(
                server_offering(vec![kx_group::X25519MLKEM768]),
                client_config(ring, &trusting_test_ca(), None).unwrap(),
            )
            .await;
            assert!(result.is_err(), "ring negotiated {result:?}");
        }
    }

    #[cfg(all(feature = "ring", not(feature = "aws-lc-rs")))]
    #[test]
    fn ring_offers_no_post_quantum_group() {
        assert!(
            test_support::provider()
                .kx_groups
                .iter()
                .all(|g| g.name() != rustls::NamedGroup::X25519MLKEM768)
        );
    }
}

/// A loopback mTLS server for tests here and in the connection layer.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
pub(crate) mod test_support {
    use super::*;
    use rustls::DistinguishedName;
    use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};

    /// The provider the client under test uses.
    pub(crate) fn provider() -> Arc<CryptoProvider> {
        resolve_crypto_provider().unwrap()
    }

    pub(crate) fn testdata_bytes(name: &str) -> Vec<u8> {
        std::fs::read(format!(
            "{}/src/auth/testdata/{name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap()
    }

    /// Asks for a client certificate and accepts any whose handshake
    /// signature verifies: the tests assert which certificate arrived, not
    /// chain building, and `client.pem` (self-signed, `CA:TRUE`) is not a
    /// valid end entity under WebPKI rules.
    #[derive(Debug)]
    struct AnyClientCert(Arc<CryptoProvider>);

    impl ClientCertVerifier for AnyClientCert {
        fn client_auth_mandatory(&self) -> bool {
            false
        }

        fn root_hint_subjects(&self) -> &[DistinguishedName] {
            &[]
        }

        fn verify_client_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _now: UnixTime,
        ) -> std::result::Result<ClientCertVerified, RustlsError> {
            Ok(ClientCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
            rustls::crypto::verify_tls12_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
            rustls::crypto::verify_tls13_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }

    /// Handshake with a one-shot server holding `server.pem` (issued by
    /// `ca.pem`, valid for 127.0.0.1) and return the client certificate the
    /// server received, if any.
    pub(crate) async fn presented_by(
        connector: &TlsConnector,
    ) -> Result<Option<CertificateDer<'static>>> {
        presented_to("server.pem", "server.key", connector).await
    }

    /// [`presented_by`], against a server that holds another chain.
    pub(crate) async fn presented_to(
        chain: &str,
        key: &str,
        connector: &TlsConnector,
    ) -> Result<Option<CertificateDer<'static>>> {
        let provider = provider();
        let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(Arc::new(AnyClientCert(provider)))
            .with_single_cert(
                parse_certs(
                    &testdata_bytes(chain),
                    Source {
                        what: "certificate",
                        origin: Origin::Memory,
                    },
                )
                .unwrap(),
                PrivateKeyDer::from_pem_slice(&testdata_bytes(key)).unwrap(),
            )
            .unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let tls = acceptor.accept(tcp).await.ok()?;
            Some(
                tls.get_ref()
                    .1
                    .peer_certificates()
                    .map(|chain| chain[0].clone().into_owned()),
            )
        });

        let tcp = TcpStream::connect(&addr).await.unwrap();
        let client = connect_tls(tcp, &addr, None, connector).await;
        let seen = server.await.unwrap();
        client?;
        Ok(seen.flatten())
    }
}
