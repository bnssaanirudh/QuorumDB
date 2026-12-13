//! Transport security (Rustls TLS/mTLS + node-ID certificate binding) and role-based authorization (Track G).

use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use quorum_core::raft::NodeId;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, ServerConfig as RustlsServerConfig,
    ServerConnection,
};

#[derive(Clone)]
pub struct TlsSettings {
    pub ca_cert_path: PathBuf,
    pub node_cert_path: PathBuf,
    pub node_key_path: PathBuf,
    /// When true, client RPC connections must also present a valid CA-signed client certificate (mTLS).
    /// Note: Peer Raft connections ALWAYS require mTLS + SAN node-ID binding when TLS is enabled.
    pub require_client_mtls: bool,
}

impl std::fmt::Debug for TlsSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsSettings")
            .field("ca_cert_path", &self.ca_cert_path)
            .field("node_cert_path", &self.node_cert_path)
            .field("node_key_path", &"<redacted-key-path>")
            .field("require_client_mtls", &self.require_client_mtls)
            .finish()
    }
}

#[derive(Clone, Default)]
pub struct RbacConfig {
    /// Legacy single-token field (`--auth-token`): when set alone, grants RW + Admin + Peer for compatibility.
    pub legacy_shared_token: Option<String>,
    pub read_only_tokens: Vec<String>,
    pub read_write_tokens: Vec<String>,
    pub admin_tokens: Vec<String>,
    pub peer_token: Option<String>,
}

impl std::fmt::Debug for RbacConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RbacConfig")
            .field(
                "legacy_shared_token",
                &self.legacy_shared_token.as_ref().map(|_| "<redacted>"),
            )
            .field("read_only_count", &self.read_only_tokens.len())
            .field("read_write_count", &self.read_write_tokens.len())
            .field("admin_count", &self.admin_tokens.len())
            .field("peer_token_set", &self.peer_token.is_some())
            .finish()
    }
}

impl RbacConfig {
    pub fn is_auth_enabled(&self) -> bool {
        self.legacy_shared_token.is_some()
            || !self.read_only_tokens.is_empty()
            || !self.read_write_tokens.is_empty()
            || !self.admin_tokens.is_empty()
            || self.peer_token.is_some()
    }

    pub fn has_granular_roles(&self) -> bool {
        !self.read_only_tokens.is_empty()
            || !self.read_write_tokens.is_empty()
            || !self.admin_tokens.is_empty()
            || self.peer_token.is_some()
    }

    pub fn peer_outbound_token(&self) -> Option<String> {
        self.peer_token
            .clone()
            .or_else(|| self.legacy_shared_token.clone())
    }

    pub fn authorize(
        &self,
        op: AuthOperation,
        token: &Option<String>,
        verified_peer_cert_der: Option<&CertificateDer<'_>>,
        tls_enabled: bool,
    ) -> Result<(), String> {
        // When TLS is enabled, Raft peer RPCs MUST present a verified mTLS leaf certificate
        // cryptographically bound to `quorumdb-node-{from_node}` via X.509 SAN DNS name.
        if let AuthOperation::PeerRaft(from_node) = op {
            if tls_enabled {
                let leaf = verified_peer_cert_der
                    .ok_or_else(|| "peer mTLS client certificate required".to_string())?;
                verify_peer_cert_node_id(leaf, from_node)?;
            }
        }

        if !self.is_auth_enabled() {
            return Ok(());
        }

        let provided = token.as_deref().ok_or_else(|| "unauthorized".to_string())?;

        if !self.has_granular_roles() {
            if let Some(ref legacy) = self.legacy_shared_token {
                return if ct_eq(provided.as_bytes(), legacy.as_bytes()) {
                    Ok(())
                } else {
                    Err("unauthorized".to_string())
                };
            }
        }

        let matches_list = |list: &[String]| {
            list.iter()
                .any(|expected| ct_eq(provided.as_bytes(), expected.as_bytes()))
        };

        let is_ro = matches_list(&self.read_only_tokens);
        let is_rw = matches_list(&self.read_write_tokens);
        let is_admin = matches_list(&self.admin_tokens);
        let is_peer = self
            .peer_token
            .as_deref()
            .is_some_and(|pt| ct_eq(provided.as_bytes(), pt.as_bytes()));
        let is_legacy = self
            .legacy_shared_token
            .as_deref()
            .is_some_and(|lt| ct_eq(provided.as_bytes(), lt.as_bytes()));

        if !(is_ro || is_rw || is_admin || is_peer || is_legacy) {
            return Err("unauthorized".to_string());
        }

        let allowed = match op {
            AuthOperation::Read => is_ro || is_rw || is_admin || is_legacy,
            AuthOperation::Write => is_rw || is_admin || is_legacy,
            AuthOperation::Admin => is_admin || is_legacy,
            AuthOperation::PeerRaft(_) => is_peer || is_legacy,
        };
        if !allowed {
            return Err("forbidden: insufficient role permissions".to_string());
        }
        Ok(())
    }

    /// Inspect verified RBAC role name without mutating state.
    pub fn inspect_role(&self, token: &Option<String>) -> Result<&'static str, String> {
        if !self.is_auth_enabled() {
            return Ok("OpenAccess");
        }
        let provided = token.as_deref().ok_or_else(|| "unauthorized".to_string())?;
        if !self.has_granular_roles() {
            if let Some(ref legacy) = self.legacy_shared_token {
                return if ct_eq(provided.as_bytes(), legacy.as_bytes()) {
                    Ok("LegacyFull")
                } else {
                    Err("unauthorized".to_string())
                };
            }
        }
        let matches_list = |list: &[String]| {
            list.iter()
                .any(|expected| ct_eq(provided.as_bytes(), expected.as_bytes()))
        };
        if matches_list(&self.admin_tokens) {
            return Ok("Admin");
        }
        if matches_list(&self.read_write_tokens) {
            return Ok("ReadWrite");
        }
        if matches_list(&self.read_only_tokens) {
            return Ok("ReadOnly");
        }
        if self
            .peer_token
            .as_deref()
            .is_some_and(|pt| ct_eq(provided.as_bytes(), pt.as_bytes()))
        {
            return Ok("PeerRaft");
        }
        if self
            .legacy_shared_token
            .as_deref()
            .is_some_and(|lt| ct_eq(provided.as_bytes(), lt.as_bytes()))
        {
            return Ok("LegacyFull");
        }
        Err("unauthorized".to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthOperation {
    Read,
    Write,
    Admin,
    PeerRaft(NodeId),
}

pub fn peer_san_dns_name(node_id: NodeId) -> String {
    format!("quorumdb-node-{node_id}")
}

/// Cryptographically check that an already-CA-verified leaf certificate binds to `quorumdb-node-<node_id>`.
pub fn verify_peer_cert_node_id(
    leaf_der: &CertificateDer<'_>,
    expected_node_id: NodeId,
) -> Result<(), String> {
    let expected_dns = peer_san_dns_name(expected_node_id);
    let server_name = ServerName::try_from(expected_dns.clone())
        .map_err(|_| format!("invalid expected peer DNS name {expected_dns}"))?;
    let ee = webpki::EndEntityCert::try_from(leaf_der)
        .map_err(|e| format!("invalid peer X.509 end-entity cert: {e:?}"))?;
    ee.verify_is_valid_for_subject_name(&server_name)
        .map_err(|_| format!("peer certificate SAN does not match {expected_dns}"))
}

#[derive(Clone)]
pub struct TlsMaterial {
    pub server_config: Arc<RustlsServerConfig>,
    pub peer_client_config: Arc<ClientConfig>,
    pub require_client_mtls: bool,
    pub ca_roots: Arc<RootCertStore>,
}

impl std::fmt::Debug for TlsMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsMaterial")
            .field("require_client_mtls", &self.require_client_mtls)
            .finish()
    }
}

impl TlsMaterial {
    pub fn load(settings: &TlsSettings) -> Result<Self, String> {
        let ca_certs = load_certs(&settings.ca_cert_path)?;
        if ca_certs.is_empty() {
            return Err(format!(
                "no CA certificates found in {}",
                settings.ca_cert_path.display()
            ));
        }
        let mut root_store = RootCertStore::empty();
        for cert in ca_certs {
            root_store
                .add(cert)
                .map_err(|e| format!("failed to add CA cert: {e}"))?;
        }
        let ca_roots = Arc::new(root_store);

        let node_certs = load_certs(&settings.node_cert_path)?;
        if node_certs.is_empty() {
            return Err(format!(
                "no node certificate found in {}",
                settings.node_cert_path.display()
            ));
        }
        let node_key = load_private_key(&settings.node_key_path)?;

        // `ring` avoids requiring CMake/NASM (unlike `aws-lc-sys`); no post-quantum key exchange is claimed.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());

        // Accept optional unauthenticated TLS clients at handshake layer when `require_client_mtls == false`,
        // while strictly verifying any presented client cert AND always enforcing client cert presence on Raft RPCs.
        let verifier = if settings.require_client_mtls {
            WebPkiClientVerifier::builder_with_provider(
                Arc::clone(&ca_roots),
                Arc::clone(&provider),
            )
            .build()
            .map_err(|e| format!("failed to build client verifier: {e}"))?
        } else {
            WebPkiClientVerifier::builder_with_provider(
                Arc::clone(&ca_roots),
                Arc::clone(&provider),
            )
            .allow_unauthenticated()
            .build()
            .map_err(|e| format!("failed to build optional client verifier: {e}"))?
        };

        let server_cfg = RustlsServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("failed to configure TLS versions: {e}"))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(node_certs.clone(), node_key.clone_key())
            .map_err(|e| format!("failed to build TLS server config: {e}"))?;

        let peer_client_cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("failed to configure TLS client versions: {e}"))?
            .with_root_certificates(Arc::clone(&ca_roots))
            .with_client_auth_cert(node_certs, node_key)
            .map_err(|e| format!("failed to build peer mTLS client config: {e}"))?;

        Ok(Self {
            server_config: Arc::new(server_cfg),
            peer_client_config: Arc::new(peer_client_cfg),
            require_client_mtls: settings.require_client_mtls,
            ca_roots,
        })
    }

    pub fn validate_now() -> UnixTime {
        UnixTime::now()
    }
}

pub enum NodeStream {
    Plain(TcpStream),
    TlsServer(Box<rustls::StreamOwned<ServerConnection, TcpStream>>),
    TlsClient(Box<rustls::StreamOwned<ClientConnection, TcpStream>>),
}

impl NodeStream {
    pub fn wrap_accepted(stream: TcpStream, tls: Option<&TlsMaterial>) -> Result<Self, String> {
        let Some(mat) = tls else {
            return Ok(Self::Plain(stream));
        };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
        let mut conn = ServerConnection::new(Arc::clone(&mat.server_config))
            .map_err(|e| format!("tls server init: {e}"))?;
        let mut sock = stream;
        conn.complete_io(&mut sock)
            .map_err(|e| format!("tls server handshake failed: {e}"))?;
        Ok(Self::TlsServer(Box::new(rustls::StreamOwned::new(
            conn, sock,
        ))))
    }

    pub fn connect_peer_tls(
        stream: TcpStream,
        to_node_id: NodeId,
        mat: &TlsMaterial,
    ) -> Result<Self, String> {
        let dns = peer_san_dns_name(to_node_id);
        let server_name =
            ServerName::try_from(dns).map_err(|e| format!("invalid peer SAN name: {e}"))?;
        let mut conn = ClientConnection::new(Arc::clone(&mat.peer_client_config), server_name)
            .map_err(|e| format!("tls client init: {e}"))?;
        let mut sock = stream;
        conn.complete_io(&mut sock)
            .map_err(|e| format!("tls peer handshake failed: {e}"))?;
        Ok(Self::TlsClient(Box::new(rustls::StreamOwned::new(
            conn, sock,
        ))))
    }

    pub fn verified_peer_leaf(&self) -> Option<&CertificateDer<'static>> {
        match self {
            NodeStream::Plain(_) => None,
            NodeStream::TlsServer(s) => s.conn.peer_certificates().and_then(|c| c.first()),
            NodeStream::TlsClient(s) => s.conn.peer_certificates().and_then(|c| c.first()),
        }
    }

    pub fn set_timeouts(&self, read_timeout: Option<Duration>, write_timeout: Option<Duration>) {
        let sock = match self {
            NodeStream::Plain(s) => s,
            NodeStream::TlsServer(s) => &s.sock,
            NodeStream::TlsClient(s) => &s.sock,
        };
        let _ = sock.set_read_timeout(read_timeout);
        let _ = sock.set_write_timeout(write_timeout);
    }
}

impl std::io::Read for NodeStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            NodeStream::Plain(s) => s.read(buf),
            NodeStream::TlsServer(s) => s.read(buf),
            NodeStream::TlsClient(s) => s.read(buf),
        }
    }
}

impl std::io::Write for NodeStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            NodeStream::Plain(s) => s.write(buf),
            NodeStream::TlsServer(s) => s.write(buf),
            NodeStream::TlsClient(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            NodeStream::Plain(s) => s.flush(),
            NodeStream::TlsServer(s) => s.flush(),
            NodeStream::TlsClient(s) => s.flush(),
        }
    }
}

pub fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("open cert '{}': {e}", path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("parse PEM certs '{}': {e}", path.display()))
}

pub fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, String> {
    PrivateKeyDer::from_pem_file(path)
        .map_err(|e| format!("parse private key '{}': {e}", path.display()))
}

pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
