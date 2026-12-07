//! The adapter against the broker with a `SASL_SSL` listener whose certificate a private, self-signed
//! authority signed, and a SCRAM-SHA-512 user: the connection of the company cluster (Strimzi).
//! The authority is the file `ca.pem`; `other-ca.pem` belongs to an unrelated one.

use std::fs;
use std::path::{Path, PathBuf};

use event_stream_domain::{Cursor, Refusal, TopicError, TopicProbe as _, TopicTail as _};
use event_stream_infrastructure::{KafkaSecurity, KafkaSettings, KafkaTopic};
use rstest::rstest;

use crate::support::{
    Cluster, TestTopic, bounded, certificate, credentials, numbered, tls_password, unique_name,
    values,
};

/// The settings of readers of `topic` on the private-CA broker that trust the file `ca_file`.
fn trusting(topic: &str, ca_file: &Path) -> KafkaSettings {
    KafkaSettings {
        tls_ca_file: Some(ca_file.to_str().unwrap().to_owned()),
        ..Cluster::PrivateCa.settings(topic)
    }
}

/// A CA file of one test that the test replaces, removed when the value is dropped.
struct CaFile(PathBuf);

impl CaFile {
    /// The file of `test`, holding the authority `name` of the broker's certificate directory.
    fn holding(test: &str, name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("{}.pem", unique_name(test)));
        let file = Self(path);
        file.replace_with(name);
        file
    }

    /// Replaces the content with the file `names` of the certificate directory.
    fn replace_with(&self, name: &str) {
        fs::write(&self.0, fs::read(certificate(name)).unwrap()).unwrap();
    }

    /// Replaces the content with the bundle of the authorities `names`, as a renewed Strimzi CA
    /// secret holds the old and the new certificate together.
    fn replace_with_bundle(&self, names: &[&str]) {
        let bundle: Vec<u8> = names
            .iter()
            .flat_map(|name| fs::read(certificate(name)).unwrap())
            .collect();
        fs::write(&self.0, bundle).unwrap();
    }
}

impl Drop for CaFile {
    fn drop(&mut self) {
        // A file that cannot be removed is left to the operating system's temporary cleanup.
        let _removed = fs::remove_file(&self.0);
    }
}

/// The refusal that a failed call reports, panicking on a success or on another error.
fn refusal_of<T: std::fmt::Debug>(result: Result<T, TopicError>) -> Option<Refusal> {
    match result {
        Err(error @ TopicError::Unavailable(_)) => error.refusal(),
        other => panic!("expected Unavailable, got {other:?}"),
    }
}

#[tokio::test]
async fn a_topic_is_tailed_over_sasl_ssl_with_scram_and_a_private_ca() {
    let topic = TestTopic::create_on(Cluster::PrivateCa, "private-ca-tail", 1).await;
    topic.produce(&numbered("record", 3)).await;
    let mut tail = topic.readers().tail();
    let probe = topic.readers().probe();

    let watermarks = bounded(probe.watermarks()).await.unwrap();
    bounded(tail.seek(Cursor::START)).await.unwrap();
    let mut seen = Vec::new();
    for _ in 0..20 {
        seen.extend(bounded(tail.fetch()).await.unwrap().records);
        if seen.len() >= 3 {
            break;
        }
    }

    assert_eq!(watermarks.end, Cursor::new(3));
    assert_eq!(values(&seen), numbered("record", 3));
    drop((tail, probe));
    topic.delete().await;
    drop(topic);
}

#[tokio::test]
async fn a_ca_file_that_did_not_sign_the_broker_is_a_tls_refusal() {
    let other = certificate("other-ca.pem");
    let probe = KafkaTopic::new(trusting("notifications", &other)).probe();

    let result = bounded(probe.watermarks()).await;
    drop(probe);

    assert_eq!(refusal_of(result), Some(Refusal::Tls));
}

#[tokio::test]
async fn the_offset_at_a_time_with_a_ca_file_that_did_not_sign_the_broker_is_a_tls_refusal() {
    let other = certificate("other-ca.pem");
    let probe = KafkaTopic::new(trusting("notifications", &other)).probe();

    let result = bounded(probe.offset_at(std::time::SystemTime::UNIX_EPOCH)).await;
    drop(probe);

    assert_eq!(refusal_of(result), Some(Refusal::Tls));
}

#[tokio::test]
async fn the_public_roots_do_not_trust_the_private_authority() {
    let settings = KafkaSettings {
        tls_ca_file: None,
        ..Cluster::PrivateCa.settings("notifications")
    };
    let probe = KafkaTopic::new(settings).probe();

    let result = bounded(probe.watermarks()).await;
    drop(probe);

    assert_eq!(refusal_of(result), Some(Refusal::Tls));
}

#[tokio::test]
async fn a_missing_ca_file_is_a_tls_refusal() {
    let missing = std::env::temp_dir().join(format!("{}.pem", unique_name("missing-ca")));
    let probe = KafkaTopic::new(trusting("notifications", &missing)).probe();

    let result = bounded(probe.watermarks()).await;
    drop(probe);

    assert_eq!(refusal_of(result), Some(Refusal::Tls));
}

#[tokio::test]
async fn a_file_without_a_certificate_is_a_tls_refusal() {
    let file = CaFile::holding("empty-ca", "ca.pem");
    fs::write(&file.0, "not a certificate\n").unwrap();
    let probe = KafkaTopic::new(trusting("notifications", &file.0)).probe();

    let result = bounded(probe.watermarks()).await;
    drop(probe);

    assert_eq!(refusal_of(result), Some(Refusal::Tls));
}

#[rstest]
#[case::wrong_password(Some("not-the-password"), "notification-service")]
#[case::unknown_user(None, "no-such-user")]
#[tokio::test]
async fn wrong_credentials_are_a_credentials_refusal_and_never_a_tls_one(
    // `None` is the password of the test user.
    #[case] password: Option<&str>,
    #[case] username: &str,
) {
    let mut login = credentials(&password.map_or_else(tls_password, str::to_owned));
    username.clone_into(&mut login.username);
    let settings = KafkaSettings {
        security: KafkaSecurity::SaslSsl(login),
        ..Cluster::PrivateCa.settings("notifications")
    };
    let probe = KafkaTopic::new(settings).probe();

    let result = bounded(probe.watermarks()).await;
    drop(probe);

    assert_eq!(refusal_of(result), Some(Refusal::Credentials));
}

#[tokio::test]
async fn a_replaced_ca_file_is_picked_up_by_the_next_connection_without_a_restart() {
    let file = CaFile::holding("rotation", "other-ca.pem");
    let probe = KafkaTopic::new(trusting("notifications", &file.0)).probe();

    let before = bounded(probe.watermarks()).await;
    file.replace_with("ca.pem");
    let after = bounded(probe.watermarks()).await;
    drop(probe);

    assert_eq!(refusal_of(before), Some(Refusal::Tls));
    assert_eq!(after.unwrap().earliest, Cursor::START);
}

#[tokio::test]
async fn a_bundle_of_the_old_and_the_new_authority_trusts_the_broker_and_dropping_the_signer_does_not()
 {
    let file = CaFile::holding("bundle", "other-ca.pem");
    file.replace_with_bundle(&["other-ca.pem", "ca.pem"]);
    let with_both = KafkaTopic::new(trusting("notifications", &file.0)).probe();
    let renewed = bounded(with_both.watermarks()).await;
    drop(with_both);

    file.replace_with("other-ca.pem");
    let without_the_signer = KafkaTopic::new(trusting("notifications", &file.0)).probe();
    let dropped = bounded(without_the_signer.watermarks()).await;
    drop(without_the_signer);

    assert!(renewed.is_ok(), "{renewed:?}");
    assert_eq!(refusal_of(dropped), Some(Refusal::Tls));
}
