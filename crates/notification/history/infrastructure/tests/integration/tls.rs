//! The store over TLS with a private certificate authority, as the shared Valkey of the clusters
//! serves it: one shard in cluster mode, no plain port, and a user with the rules that the platform
//! gives to the history. The certificate is that of the TLS test broker (`make ensure-kafka`), whose
//! names include `localhost`; `other-ca.pem` is an unrelated authority.

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use history_domain::{
    CatchUpOutcome, CatchUpQuery, HistoryError, HistoryProgress as _, NotificationRepository as _,
    StoreOutcome, UnreadCount,
};
use history_infrastructure::kafka::ConsumerGroup;
use history_infrastructure::valkey::ValkeyProgress;
use history_infrastructure::{ValkeyLink, ValkeyNotificationRepository};
use test_support::clock::SettableClock;
use test_support::history::RecordingHistoryMetrics;

use crate::support::{
    bounded, certificate, fresh, id, notification, owner, valkey_floor, valkey_now,
};

/// The user of the history in the add-on `valkey` of bootstrap-infrastructure: its command rules on
/// the keys of this service. `platform` is the user that the test sets the node up with.
const USERS: &str = "user default off\n\
user platform on nopass ~* &* +@all\n\
user notification-service on >local-dev-only resetchannels ~nh:* -@all +@read +@write +hello +auth \
+ping +echo +quit +reset +select +command +client|id +client|getname +client|setname \
+client|setinfo +client|reply +client|no-touch +@transaction +@scripting -@admin -@dangerous -scan \
-randomkey -dbsize -function -script|flush -script|kill +info +cluster|slots +cluster|shards \
+cluster|nodes +cluster|info +cluster|myid +cluster|keyslot +readonly +readwrite\n";

/// How long a connect and a call may take.
const LIMIT: Duration = Duration::from_secs(5);

/// The output of `program`, which must succeed. A failure does not print the arguments: one of them is a password.
fn run(program: &str, arguments: &[&str]) -> Vec<u8> {
    let output = Command::new(program).args(arguments).output().unwrap();
    assert!(
        output.status.success(),
        "{program}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

/// A Valkey that serves TLS only, in a container of its own, and the directory of its files; the
/// drop removes both.
struct TlsValkey {
    name: String,
    port: u16,
    files: PathBuf,
}

impl TlsValkey {
    /// The node with the certificate of the test broker.
    fn start(port: u16) -> Self {
        let valkey = Self::prepare(port);
        valkey.take_certificate_of_the_broker();
        valkey.serve();
        valkey
    }

    /// The directory with the users, before the node has a certificate.
    fn prepare(port: u16) -> Self {
        let name = format!("history-it-tls-{port}");
        let files = std::env::temp_dir().join(fresh(&name));
        fs::create_dir_all(&files).unwrap();
        fs::write(files.join("users.acl"), USERS).unwrap();
        Self { name, port, files }
    }

    /// Writes the certificate of the test broker and its key for the node.
    fn take_certificate_of_the_broker(&self) {
        let keystore = certificate("server.p12");
        for (part, file) in [("-nokeys", "cert.pem"), ("-nocerts", "key.pem")] {
            let password = "pass:changeit";
            let export = [
                "pkcs12",
                "-in",
                &keystore,
                "-password",
                password,
                "-nodes",
                part,
            ];
            fs::write(self.files.join(file), run("openssl", &export)).unwrap();
        }
    }

    /// Makes an authority `old-ca.pem` and a certificate of it for the node.
    fn take_certificate_of_an_old_authority(&self) {
        let path = |file: &str| self.files.join(file).to_str().unwrap().to_owned();
        let (ca, ca_key) = (path("old-ca.pem"), path("old-ca.key"));
        let request = [
            "req", "-x509", "-nodes", "-days", "2", "-newkey", "rsa:2048",
        ];
        let mut authority = request.to_vec();
        authority.extend(["-subj", "/CN=old", "-out", &ca, "-keyout", &ca_key]);
        run("openssl", &authority);
        let (cert, key) = (path("cert.pem"), path("key.pem"));
        let mut leaf = request.to_vec();
        leaf.extend(["-subj", "/CN=localhost", "-out", &cert, "-keyout", &key]);
        leaf.extend(["-CA", &ca, "-CAkey", &ca_key]);
        leaf.extend(["-addext", "basicConstraints=critical,CA:FALSE"]);
        leaf.extend(["-addext", "subjectAltName=DNS:localhost"]);
        run("openssl", &leaf);
    }

    /// Hands the container the files that the directory holds now.
    fn copy_files(&self) {
        let source = format!("{}/.", self.files.to_str().unwrap());
        run("docker", &["cp", &source, &format!("{}:/tls", self.name)]);
    }

    /// Restarts the node with the files that the directory holds now; it keeps its slots.
    fn restart(&self) {
        self.copy_files();
        run("docker", &["restart", "--timeout", "2", &self.name]);
        self.until("cluster_state:ok", &["cluster", "info"]);
    }

    /// Creates the container, hands it the files and gives the node every slot.
    fn serve(&self) {
        let _removed = Command::new("docker")
            .args(["rm", "-fv", &self.name])
            .output();
        let image = run(
            "docker",
            &["ps", "--filter", "publish=7001", "--format", "{{.Image}}"],
        );
        let image = String::from_utf8(image).unwrap();
        let port = self.port.to_string();
        // The default derives from the plain port, which is off, so both nodes would take 10 000.
        let bus = self.port.saturating_add(10_000).to_string();
        let mut create = vec!["create", "--network", "host", "--name", &self.name];
        create.extend(["--entrypoint", "valkey-server", image.trim()]);
        create.extend(["--port", "0", "--tls-port", &port, "--bind", "127.0.0.1"]);
        create.extend(["--tls-cert-file", "/tls/cert.pem"]);
        create.extend(["--tls-key-file", "/tls/key.pem"]);
        create.extend(["--tls-ca-cert-file", "/tls/cert.pem"]);
        create.extend(["--tls-auth-clients", "no", "--aclfile", "/tls/users.acl"]);
        create.extend(["--cluster-enabled", "yes", "--save", ""]);
        create.extend(["--cluster-port", &bus]);
        create.extend(["--cluster-announce-hostname", "localhost"]);
        create.extend(["--cluster-preferred-endpoint-type", "hostname"]);
        run("docker", &create);
        self.copy_files();
        run("docker", &["start", &self.name]);
        self.until("PONG", &["ping"]);
        self.cli(&["cluster", "addslotsrange", "0", "16383"]);
        self.until("cluster_state:ok", &["cluster", "info"]);
    }

    fn cli(&self, arguments: &[&str]) -> String {
        let port = self.port.to_string();
        let mut full = vec!["exec", &self.name, "valkey-cli", "-p", &port];
        full.extend(["--tls", "--insecure", "--user", "platform", "--pass", "any"]);
        full.extend(arguments);
        let output = Command::new("docker").args(&full).output().unwrap();
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    fn until(&self, expected: &str, arguments: &[&str]) {
        for _ in 0..100 {
            if self.cli(arguments).contains(expected) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let logs = Command::new("docker")
            .args(["logs", "--tail", "20", &self.name])
            .output()
            .unwrap();
        panic!("{arguments:?} never answered {expected}: {logs:?}");
    }

    /// The link that trusts `ca_file`, or the public roots without one.
    fn link(&self, ca_file: Option<&PathBuf>) -> ValkeyLink {
        let user = "notification-service:local-dev-only";
        let urls = [format!("rediss://{user}@localhost:{}", self.port)];
        let link = ValkeyLink::new(&urls, LIMIT, LIMIT).unwrap();
        match ca_file {
            Some(path) => link.with_ca_file(path),
            None => link,
        }
    }

    /// The store on [`TlsValkey::link`].
    fn store(&self, ca_file: Option<&PathBuf>) -> ValkeyNotificationRepository {
        ValkeyNotificationRepository::new(
            self.link(ca_file),
            Duration::from_hours(1),
            10,
            Arc::new(SettableClock::at(valkey_now())),
            Arc::new(RecordingHistoryMetrics::new()),
        )
    }
}

impl Drop for TlsValkey {
    fn drop(&mut self) {
        let _removed = Command::new("docker")
            .args(["rm", "-fv", &self.name])
            .output();
        let _deleted = fs::remove_dir_all(&self.files);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_store_trusts_the_private_authority_of_its_file_and_reads_the_file_at_every_connect() {
    let valkey = TlsValkey::start(7_841);
    let ca = valkey.files.join("ca.pem");
    let owner = owner(&fresh("tls"));

    let public = bounded(valkey.store(None).unread_count(&owner)).await;
    let store = valkey.store(Some(&ca));
    let missing = bounded(store.unread_count(&owner)).await;
    fs::copy(certificate("other-ca.pem"), &ca).unwrap();
    let unrelated = bounded(store.unread_count(&owner)).await;
    fs::copy(certificate("ca.pem"), &ca).unwrap();
    let trusted = bounded(store.unread_count(&owner)).await;

    assert!(matches!(public, Err(HistoryError::Unavailable)));
    assert!(matches!(missing, Err(HistoryError::Unavailable)));
    assert!(matches!(unrelated, Err(HistoryError::Unavailable)));
    assert_eq!(trusted.unwrap(), UnreadCount::new(0));
}

/// The runbook of a new authority: the file gets both, then the node restarts with a certificate of
/// the new one. The store that is connected must follow without a restart of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connected_store_follows_a_renewed_authority_without_a_restart() {
    let valkey = TlsValkey::prepare(7_843);
    valkey.take_certificate_of_an_old_authority();
    valkey.serve();
    let ca = valkey.files.join("ca.pem");
    let old = fs::read_to_string(valkey.files.join("old-ca.pem")).unwrap();
    fs::write(&ca, &old).unwrap();
    let store = valkey.store(Some(&ca));
    let owner = owner(&fresh("renewed"));
    assert_eq!(
        bounded(store.unread_count(&owner)).await.unwrap(),
        UnreadCount::new(0)
    );

    let new = fs::read_to_string(certificate("ca.pem")).unwrap();
    fs::write(&ca, format!("{old}\n{new}")).unwrap();
    valkey.take_certificate_of_the_broker();
    valkey.restart();

    // The calls until the client gives the old connection up may fail; the store must come back.
    let mut answers = Vec::new();
    for _ in 0..5 {
        answers.push(bounded(store.unread_count(&owner)).await.is_ok());
    }
    assert!(answers.ends_with(&[true, true]), "{answers:?}");
}

/// Every call of the store and of the progress mark, as the user of the platform: a command that its
/// rules refuse is an error here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rules_of_the_platform_allow_every_call_of_the_store() {
    let valkey = TlsValkey::start(7_842);
    let ca = PathBuf::from(certificate("ca.pem"));
    let store = valkey.store(Some(&ca));
    let user = fresh("acl");
    let owner = owner(&user);
    let batch = [1, 2, 3].map(|n| notification(&user, n, "2026-12-01T11:30:00Z"));
    let query = CatchUpQuery {
        start: None,
        since: None,
        limit: 10,
        ensure_epoch: true,
    };
    let mark = ValkeyProgress::new(
        valkey.link(Some(&ca)),
        &ConsumerGroup::new(fresh("group")).unwrap(),
        Duration::from_hours(1),
        Duration::from_hours(1),
    );

    let stored = bounded(store.store(&batch, valkey_floor())).await.unwrap();
    let listed = bounded(store.list(&owner, None, 10)).await.unwrap();
    let marked = bounded(store.mark_read(&owner, id(1))).await.unwrap();
    let deleted = bounded(store.delete(&owner, id(2))).await.unwrap();
    let unread = bounded(store.unread_count(&owner)).await.unwrap();
    bounded(store.mark_all_read(&owner)).await.unwrap();
    bounded(store.digest(&owner)).await.unwrap();
    let caught_up = bounded(store.catch_up(&owner, query)).await.unwrap();
    bounded(mark.record(5)).await.unwrap();
    let processed = bounded(mark.processed()).await.unwrap();

    assert_eq!(stored, [StoreOutcome::Stored; 3]);
    assert_eq!(listed.items.len(), 3);
    assert_eq!((marked, deleted), (1, 1));
    assert_eq!(unread, UnreadCount::new(1));
    assert!(matches!(caught_up, CatchUpOutcome::Page(page) if page.items.len() == 2));
    assert_eq!(processed, Some(5));
}
