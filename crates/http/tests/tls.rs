//! The certificate of a listener: loading, the error texts, `/info`, the reload and the renewal (`tls.rs` of semaffore).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod support;

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use sr_core::poll::TimerWaiter;
use sr_http::tls::{
    CertRegistry, CertSource, Identity, PairFault, Redacted, Source, TlsError, TlsSettings,
    DEFAULT_INTERVAL,
};
use sr_rt::{ManualTimer, Runtime};
use sr_tls::{Protocol, SelfSignedSpec, ServerTls};
use support::{at, certs, logger, Certs, Dir};

fn settings(source: CertSource) -> TlsSettings {
    TlsSettings {
        name: "api".to_owned(),
        source,
        min_tls13: false,
        http2: true,
    }
}

fn files(cert_file: PathBuf, key_file: PathBuf) -> CertSource {
    CertSource::Files {
        cert_file,
        key_file,
    }
}

fn load(runtime: &Runtime, source: CertSource) -> Result<(Identity, Arc<CertRegistry>), TlsError> {
    let registry = Arc::new(CertRegistry::default());
    let identity = runtime.block_on(Identity::load(
        &runtime.handle(),
        settings(source),
        Arc::clone(&registry),
        at(1_700_000_000),
        logger().0,
    ))?;
    Ok((identity, registry))
}

#[test]
fn a_pair_of_files_is_loaded_and_reported() {
    let runtime = Runtime::new(2).unwrap();
    let dir = Dir::new();
    let (cert, key) = dir.write(&certs());
    let (identity, registry) = load(&runtime, files(cert, key)).unwrap();
    let infos = registry.snapshot();
    assert_eq!(infos.len(), 1);
    let info = &infos[0];
    assert_eq!(info.name(), "api");
    assert_eq!(info.source(), Source::Files);
    assert_eq!(info.source().name(), "files");
    assert_eq!(info.not_before(), "2001-09-09T01:46:40Z");
    assert_eq!(info.not_after(), "2096-10-02T07:06:40Z");
    assert_eq!(info.fingerprint().len(), 64);
    assert_eq!(info.certificate(), "");
    assert_eq!(info.names(), ["localhost", "127.0.0.1"]);
    assert!(identity.http2());
    let server = identity.current();
    assert!(server.session().is_ok());
}

#[test]
fn a_pair_given_as_secrets_is_reported_as_env_and_never_printed() {
    let runtime = Runtime::new(1).unwrap();
    let made = certs();
    let key = Redacted::new(made.key.clone());
    assert_eq!(format!("{key:?}"), "Redacted(..)");
    let source = CertSource::Pem {
        cert: made.cert,
        key,
    };
    let (_, registry) = load(&runtime, source).unwrap();
    assert_eq!(registry.snapshot()[0].source().name(), "env");
}

#[test]
fn files_that_do_not_load_fail_the_start_with_their_class() {
    let runtime = Runtime::new(1).unwrap();
    let (good, other) = (certs(), certs());
    let dir = Dir::new();
    type Case<'a> = (&'a str, &'a [u8], &'a [u8], PairFault, &'a str);
    let cases: [Case<'_>; 5] = [
        (
            "no certificate",
            b"",
            &good.key,
            PairFault::NoCertificate,
            "tls: failed to find any PEM data in certificate input",
        ),
        (
            "bad certificate",
            b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
            &good.key,
            PairFault::Mismatch,
            "tls: private key does not match public key",
        ),
        (
            "no key",
            &good.cert,
            b"",
            PairFault::NoKey,
            "tls: failed to find any PEM data in key input",
        ),
        (
            "key of another certificate",
            &good.cert,
            &other.key,
            PairFault::Mismatch,
            "tls: private key does not match public key",
        ),
        (
            "certificate as key",
            &good.cert,
            &good.cert,
            PairFault::NoKey,
            "tls: failed to find any PEM data in key input",
        ),
    ];
    for (name, cert, key, fault, words) in cases {
        let made = Certs {
            ca: Vec::new(),
            cert: cert.to_vec(),
            key: key.to_vec(),
        };
        let (cert_file, key_file) = dir.write(&made);
        let error = load(&runtime, files(cert_file.clone(), key_file.clone())).unwrap_err();
        let want = format!(
            "tls: cannot load the certificate: {:?} and {:?} are not a valid pair: {words}",
            cert_file.display().to_string(),
            key_file.display().to_string()
        );
        assert_eq!(error.to_string(), want, "{name}");
        assert!(
            matches!(error, TlsError::Pair { fault: got, .. } if got == fault),
            "{name}"
        );
        let source = CertSource::Pem {
            cert: cert.to_vec(),
            key: Redacted::new(key.to_vec()),
        };
        let error = load(&runtime, source).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("tls: cannot load the certificate: \"tls.cert\" and \"tls.key\" are not a valid pair: {words}"),
            "{name}"
        );
    }
}

#[test]
fn a_missing_file_is_named_with_the_error_of_the_system() {
    let runtime = Runtime::new(1).unwrap();
    let dir = Dir::new();
    let (cert, key) = dir.write(&certs());
    let cases = [
        ("certificate", dir.0.join("absent"), key.clone()),
        ("key", cert, dir.0.join("absent")),
    ];
    for (what, cert, key) in cases {
        let error = load(&runtime, files(cert, key)).unwrap_err();
        let want = format!(
            "tls: cannot load the certificate: {what} file {:?}: No such file or directory (os error 2)",
            dir.0.join("absent").display().to_string()
        );
        assert_eq!(error.to_string(), want);
    }
}

#[test]
fn a_self_signed_certificate_is_reported_with_its_pem_and_warned_about() {
    let runtime = Runtime::new(1).unwrap();
    let registry = Arc::new(CertRegistry::default());
    let (log, lines) = logger();
    let spec = SelfSignedSpec::new("0.0.0.0", vec!["relay.test".to_owned()], None);
    runtime
        .block_on(Identity::load(
            &runtime.handle(),
            settings(CertSource::SelfSigned(spec)),
            Arc::clone(&registry),
            at(1_700_000_000),
            log,
        ))
        .unwrap();
    let info = &registry.snapshot()[0];
    assert_eq!(info.source().name(), "selfSigned");
    assert_eq!(info.not_before(), "2023-11-14T22:08:20Z");
    assert_eq!(info.not_after(), "2024-11-13T22:13:20Z");
    assert!(info
        .certificate()
        .starts_with("-----BEGIN CERTIFICATE-----\n"));
    assert_eq!(
        info.names(),
        ["localhost", "relay.test", "127.0.0.1", "::1"]
    );
    assert_eq!(
        lines.lines_with("listener serves a generated self-signed tls certificate"),
        1
    );
}

/// Runs `keep_fresh` on a manual clock; `tick` returns once one more look has ended.
struct Watch {
    runtime: Runtime,
    timer: Arc<ManualTimer>,
    identity: Arc<Identity>,
    task: Option<sr_rt::JoinHandle<()>>,
}

impl Watch {
    fn start(runtime: Runtime, identity: Identity) -> Self {
        let timer = Arc::new(ManualTimer::new());
        let identity = Arc::new(identity);
        let waiter = TimerWaiter::new(timer.clone());
        let kept = Arc::clone(&identity);
        let task =
            runtime.spawn(async move { match kept.keep_fresh(&waiter, DEFAULT_INTERVAL).await {} });
        timer.wait_for_sleepers(1);
        Self {
            runtime,
            timer,
            identity,
            task: Some(task),
        }
    }

    fn tick(&self) {
        self.timer.advance(DEFAULT_INTERVAL);
        self.timer.wait_for_sleepers(1);
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = self.runtime.block_on(task);
        }
        assert_eq!(self.runtime.alive_tasks(), 0);
    }
}

#[test]
fn a_changed_pair_is_taken_and_a_broken_one_keeps_the_last_good_one() {
    let runtime = Runtime::new(2).unwrap();
    let dir = Dir::new();
    let (first, second) = (certs(), certs());
    let (cert, key) = dir.write(&first);
    let registry = Arc::new(CertRegistry::default());
    let (log, lines) = logger();
    let identity = runtime
        .block_on(Identity::load(
            &runtime.handle(),
            settings(files(cert.clone(), key.clone())),
            Arc::clone(&registry),
            at(1_700_000_000),
            log,
        ))
        .unwrap();
    let watch = Watch::start(runtime, identity);
    let fingerprint = || registry.snapshot()[0].fingerprint().to_owned();
    let served = || {
        watch
            .identity
            .current()
            .certificate()
            .fingerprint_sha256()
            .to_owned()
    };
    let start = fingerprint();
    watch.tick();
    assert_eq!(fingerprint(), start, "unchanged files");
    assert_eq!(lines.lines_with("tls certificate reload"), 0);

    std::fs::write(&key, &second.key).unwrap();
    watch.tick();
    watch.tick();
    assert_eq!(served(), start, "a key that is not the certificate's");
    let failed = "tls certificate reload failed, keeping the last good one";
    assert_eq!(
        lines.lines_with(failed),
        1,
        "the same bad content is told once"
    );
    assert_eq!(lines.lines_with("private key does not match public key"), 1);

    std::fs::remove_file(&cert).unwrap();
    watch.tick();
    watch.tick();
    assert_eq!(lines.lines_with("a certificate file cannot be read"), 1);
    assert_eq!(served(), start);

    dir.write(&second);
    watch.tick();
    assert_ne!(fingerprint(), start);
    assert_eq!(served(), fingerprint());
    assert_eq!(lines.lines_with("tls certificate reloaded"), 1);
    let text = lines.text();
    assert!(!text.contains(dir.0.to_str().unwrap()), "no path in a line");
}

#[test]
fn a_generated_certificate_is_renewed_thirty_days_before_its_end() {
    let runtime = Runtime::new(2).unwrap();
    let registry = Arc::new(CertRegistry::default());
    let clock = at(1_700_000_000);
    let (log, lines) = logger();
    let identity = runtime
        .block_on(Identity::load(
            &runtime.handle(),
            settings(CertSource::SelfSigned(SelfSignedSpec::default())),
            Arc::clone(&registry),
            clock.clone(),
            log,
        ))
        .unwrap();
    let watch = Watch::start(runtime, identity);
    let first = registry.snapshot()[0].fingerprint().to_owned();
    let due = 1_700_000_000 + (365 - 30) * 86_400;
    clock.0.store(due - 1, Ordering::SeqCst);
    watch.tick();
    assert_eq!(registry.snapshot()[0].fingerprint(), first);
    clock.0.store(due, Ordering::SeqCst);
    watch.tick();
    assert_ne!(registry.snapshot()[0].fingerprint(), first);
    assert_eq!(lines.lines_with("self-signed tls certificate renewed"), 1);
    assert_eq!(
        watch.identity.current().certificate().not_after(),
        i64::try_from(due).unwrap() + 365 * 86_400
    );
}

#[test]
fn the_protocols_of_alpn_follow_the_http2_setting() {
    let runtime = Runtime::new(1).unwrap();
    let dir = Dir::new();
    let (cert, key) = dir.write(&certs());
    for (http2, want) in [(true, 2), (false, 1)] {
        let mut given = settings(files(cert.clone(), key.clone()));
        given.http2 = http2;
        assert_eq!(given.protocols().len(), want);
        assert_eq!(given.protocols().last(), Some(&Protocol::Http11));
        runtime
            .block_on(Identity::load(
                &runtime.handle(),
                given,
                Arc::default(),
                at(1),
                logger().0,
            ))
            .unwrap();
    }
}

#[test]
fn every_fault_of_a_pair_has_its_text() {
    let cases = [
        (
            PairFault::NoCertificate,
            "tls: failed to find any PEM data in certificate input",
        ),
        (
            PairFault::BadCertificate,
            "tls: failed to parse the certificate",
        ),
        (
            PairFault::NoKey,
            "tls: failed to find any PEM data in key input",
        ),
        (PairFault::BadKey, "tls: failed to parse private key"),
        (PairFault::UnsupportedKey, "tls: unknown private key type"),
        (
            PairFault::Mismatch,
            "tls: private key does not match public key",
        ),
    ];
    for (fault, want) in cases {
        assert_eq!(fault.to_string(), want);
        let secrets = TlsError::Secrets(fault);
        assert!(secrets.to_string().ends_with(want), "{want}");
        assert!(std::error::Error::source(&secrets).is_none(), "{want}");
    }
    assert_eq!(
        TlsError::Generate("why".into()).to_string(),
        "tls: cannot generate the certificate: why"
    );
    assert_eq!(
        TlsError::Config("why".into()).to_string(),
        "tls: cannot build the listener configuration: why"
    );
}

#[test]
fn a_floor_of_tls_13_loads_and_an_identity_names_its_listener_alone() {
    let runtime = Runtime::new(1).unwrap();
    let dir = Dir::new();
    let (cert, key) = dir.write(&certs());
    let mut wanted = settings(files(cert, key));
    wanted.min_tls13 = true;
    let identity = runtime
        .block_on(Identity::load(
            &runtime.handle(),
            wanted,
            Arc::default(),
            at(1_700_000_000),
            logger().0,
        ))
        .unwrap();
    assert!(identity.current().session().is_ok());
    assert_eq!(format!("{identity:?}"), "Identity { name: \"api\", .. }");
}
