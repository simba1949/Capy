//! Native `rustls` TLS termination server for `ListenMode::Public` (and optional LAN TLS).
//! Zero external OpenSSL dependency; supports HTTP/2 + HTTP/1.1 via ALPN.

use axum::extract::ConnectInfo;
use axum::Router;
use capy_core::{CapyError, CapyResult};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::ServerConfig;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

/// Load PEM certificate chain and private key into a `tokio_rustls::TlsAcceptor`.
pub fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> CapyResult<TlsAcceptor> {
    // Use `ring` provider (already linked via rustls-tls) to avoid requiring CMake/NASM on Windows.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| CapyError::Config(format!("failed opening TLS cert {}: {e}", cert_path.display())))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| CapyError::Config(format!("failed parsing TLS cert {}: {e}", cert_path.display())))?;

    if certs.is_empty() {
        return Err(CapyError::Config(format!(
            "no certificates found in {}",
            cert_path.display()
        )));
    }

    let key = PrivateKeyDer::from_pem_file(key_path).map_err(|e| {
        CapyError::Config(format!(
            "failed loading TLS private key {}: {e}",
            key_path.display()
        ))
    })?;

    let mut cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| CapyError::Config(format!("invalid TLS protocol config: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| CapyError::Config(format!("invalid TLS cert/key pair: {e}")))?;
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

/// Accept TCP connections, terminate TLS with handshake timeout, and serve Axum `Router`.
pub async fn serve_tls(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    router: Router,
    shutdown: Arc<Notify>,
) -> CapyResult<()> {
    let builder = AutoBuilder::new(TokioExecutor::new());
    loop {
        let (tcp, peer) = tokio::select! {
            res = listener.accept() => match res {
                Ok(pair) => pair,
                Err(e) => {
                    tracing::warn!("TLS TCP accept error: {e}");
                    continue;
                }
            },
            _ = shutdown.notified() => break,
        };

        let acc = acceptor.clone();
        let app = router.clone();
        let b = builder.clone();
        tokio::spawn(async move {
            let handshake = tokio::time::timeout(Duration::from_secs(10), acc.accept(tcp)).await;
            let tls_stream = match handshake {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    tracing::debug!(peer = %peer, "TLS handshake failed: {e}");
                    return;
                }
                Err(_) => {
                    tracing::debug!(peer = %peer, "TLS handshake timed out");
                    return;
                }
            };

            let svc = app.map_request(move |mut req: axum::http::Request<_>| {
                req.extensions_mut().insert(ConnectInfo(peer));
                req
            });
            let io = TokioIo::new(tls_stream);
            if let Err(e) = b.serve_connection_with_upgrades(io, TowerToHyperService::new(svc)).await {
                tracing::debug!(peer = %peer, "TLS connection error: {e}");
            }
        });
    }
    Ok(())
}
