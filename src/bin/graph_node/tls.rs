use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::io::{Cursor, Error, ErrorKind};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use hydradb::{QueryTransportTlsServerConfigProvider, ReloadableQueryTransportTlsServerConfigProvider};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_rustls::rustls::ServerConfig;

type TlsResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub struct FileTlsReloader {
    provider: Arc<ReloadableQueryTransportTlsServerConfigProvider>,
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

fn load_certificate_material(
    certificate_path: &Path,
    private_key_path: &Path,
) -> TlsResult<(
    Vec<tokio_rustls::rustls::pki_types::CertificateDer<'static>>,
    tokio_rustls::rustls::pki_types::PrivateKeyDer<'static>,
    DefaultHasher,
)> {
    let certificate_bytes = std::fs::read(certificate_path)?;
    let private_key_bytes = std::fs::read(private_key_path)?;
    let mut certificate_reader = Cursor::new(certificate_bytes.as_slice());
    let certificates = rustls_pemfile::certs(&mut certificate_reader).collect::<std::result::Result<Vec<_>, _>>()?;
    if certificates.is_empty() {
        return Err(Error::new(ErrorKind::InvalidData, "TLS certificate file is empty").into());
    }
    let mut private_key_reader = Cursor::new(private_key_bytes.as_slice());
    let private_key = rustls_pemfile::private_key(&mut private_key_reader)?
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "TLS private key file contains no key"))?;
    let mut fingerprint = DefaultHasher::new();
    certificate_bytes.hash(&mut fingerprint);
    private_key_bytes.hash(&mut fingerprint);
    Ok((certificates, private_key, fingerprint))
}

impl FileTlsReloader {
    pub fn start(certificate_path: &Path, private_key_path: &Path, interval: Duration) -> TlsResult<Self> {
        if interval.is_zero() {
            return Err(Error::new(ErrorKind::InvalidInput, "TLS reload interval is zero").into());
        }
        let certificate_path = certificate_path.to_path_buf();
        let private_key_path = private_key_path.to_path_buf();
        let (config, mut fingerprint) = load_server_config(&certificate_path, &private_key_path)?;
        let provider = Arc::new(ReloadableQueryTransportTlsServerConfigProvider::new(Arc::new(config)));
        let task_provider = Arc::clone(&provider);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            return;
                        }
                    }
                    _ = ticker.tick() => {
                        match load_server_config(&certificate_path, &private_key_path) {
                            Ok((_, next_fingerprint)) if next_fingerprint == fingerprint => {}
                            Ok((config, next_fingerprint)) => {
                                if let Err(error) = task_provider.rotate(Arc::new(config)) {
                                    tracing::warn!(error = %error, "TLS certificate rotation failed");
                                } else {
                                    fingerprint = next_fingerprint;
                                    tracing::info!("TLS certificate and private key reloaded");
                                }
                            }
                            Err(error) => {
                                tracing::warn!(error = %error, "TLS certificate files are not yet reloadable");
                            }
                        }
                    }
                }
            }
        });
        Ok(Self { provider, stop_tx, task })
    }

    pub fn provider(&self) -> Arc<dyn QueryTransportTlsServerConfigProvider> {
        Arc::clone(&self.provider) as Arc<dyn QueryTransportTlsServerConfigProvider>
    }

    pub async fn stop(self) {
        let _ = self.stop_tx.send(true);
        let _ = self.task.await;
    }
}

/// Reads one TLS file, naming the setting and the attempted path on failure.
///
/// `err.kind()` is kept so NotFound (an unmounted secret) stays distinct from
/// IsADirectory or PermissionDenied (a wrong mount), as in the
/// GRAPH_AUTH_TOKEN_FILE fix for #101.
fn read_tls_file(setting: &str, path: &Path) -> std::io::Result<Vec<u8>> {
    std::fs::read(path).map_err(|err| Error::new(err.kind(), format!("cannot read {setting} at {}: {err}", path.display())))
}

fn load_server_config(certificate_path: &Path, private_key_path: &Path) -> TlsResult<(ServerConfig, u64)> {
    let certificate_bytes = read_tls_file("GRAPH_TLS_CERTIFICATE", certificate_path)?;
    let private_key_bytes = read_tls_file("GRAPH_TLS_PRIVATE_KEY", private_key_path)?;
    let mut certificate_reader = Cursor::new(certificate_bytes.as_slice());
    let certificates = rustls_pemfile::certs(&mut certificate_reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| {
            Error::new(
                err.kind(),
                format!("cannot parse GRAPH_TLS_CERTIFICATE at {}: {err}", certificate_path.display()),
            )
        })?;
    if certificates.is_empty() {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!("TLS certificate file at {} contains no certificate", certificate_path.display()),
        )
        .into());
    }
    let mut private_key_reader = Cursor::new(private_key_bytes.as_slice());
    let private_key = rustls_pemfile::private_key(&mut private_key_reader)
        .map_err(|err| {
            Error::new(
                err.kind(),
                format!("cannot parse GRAPH_TLS_PRIVATE_KEY at {}: {err}", private_key_path.display()),
            )
        })?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidData,
                format!("TLS private key file at {} contains no key", private_key_path.display()),
            )
        })?;
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certificates, private_key)?;
    let mut hasher = DefaultHasher::new();
    certificate_bytes.hash(&mut hasher);
    private_key_bytes.hash(&mut hasher);
    Ok((config, hasher.finish()))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn write(directory: &Path, name: &str, contents: &[u8]) -> PathBuf {
        let path = directory.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn self_signed() -> (String, String) {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        (certified.cert.pem(), certified.key_pair.serialize_pem())
    }

    fn load_error(certificate: &Path, private_key: &Path) -> (String, Option<ErrorKind>) {
        let error = load_server_config(certificate, private_key).expect_err("load should fail");
        let kind = error.downcast_ref::<Error>().map(Error::kind);
        (error.to_string(), kind)
    }

    #[test]
    fn missing_certificate_names_the_setting_and_path_and_keeps_its_kind() {
        let directory = tempfile::tempdir().unwrap();
        let certificate = directory.path().join("absent.crt");
        let private_key = write(directory.path(), "tls.key", b"unused");

        let (message, kind) = load_error(&certificate, &private_key);

        assert!(message.contains("GRAPH_TLS_CERTIFICATE"), "{message}");
        assert!(message.contains(certificate.to_str().unwrap()), "{message}");
        assert_eq!(kind, Some(ErrorKind::NotFound), "{message}");
    }

    #[test]
    fn missing_private_key_names_the_key_setting_not_the_certificate() {
        let directory = tempfile::tempdir().unwrap();
        let certificate = write(directory.path(), "tls.crt", b"unused");
        let private_key = directory.path().join("absent.key");

        let (message, kind) = load_error(&certificate, &private_key);

        assert!(message.contains("GRAPH_TLS_PRIVATE_KEY"), "{message}");
        assert!(message.contains(private_key.to_str().unwrap()), "{message}");
        assert_eq!(kind, Some(ErrorKind::NotFound), "{message}");
    }

    #[test]
    fn private_key_directory_names_the_path_instead_of_a_raw_errno() {
        // A secret volume mounted where the key file should be. The kind is not
        // asserted: platforms disagree on what reading a directory returns.
        let directory = tempfile::tempdir().unwrap();
        let certificate = write(directory.path(), "tls.crt", b"unused");
        let private_key = directory.path().to_path_buf();

        let (message, _) = load_error(&certificate, &private_key);

        assert!(message.contains("GRAPH_TLS_PRIVATE_KEY"), "{message}");
        assert!(message.contains(private_key.to_str().unwrap()), "{message}");
    }

    #[test]
    fn empty_certificate_file_names_its_path() {
        let directory = tempfile::tempdir().unwrap();
        let (_, key_pem) = self_signed();
        let certificate = write(directory.path(), "tls.crt", b"");
        let private_key = write(directory.path(), "tls.key", key_pem.as_bytes());

        let (message, kind) = load_error(&certificate, &private_key);

        assert!(message.contains(certificate.to_str().unwrap()), "{message}");
        assert_eq!(kind, Some(ErrorKind::InvalidData), "{message}");
    }

    #[test]
    fn private_key_file_without_a_key_names_its_path() {
        let directory = tempfile::tempdir().unwrap();
        let (cert_pem, _) = self_signed();
        let certificate = write(directory.path(), "tls.crt", cert_pem.as_bytes());
        let private_key = write(directory.path(), "tls.key", cert_pem.as_bytes());

        let (message, kind) = load_error(&certificate, &private_key);

        assert!(message.contains(private_key.to_str().unwrap()), "{message}");
        assert_eq!(kind, Some(ErrorKind::InvalidData), "{message}");
    }

    #[test]
    fn valid_certificate_and_key_still_load() {
        let directory = tempfile::tempdir().unwrap();
        let (cert_pem, key_pem) = self_signed();
        let certificate = write(directory.path(), "tls.crt", cert_pem.as_bytes());
        let private_key = write(directory.path(), "tls.key", key_pem.as_bytes());

        load_server_config(&certificate, &private_key).unwrap();
    }
}
