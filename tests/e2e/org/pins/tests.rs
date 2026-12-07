//! Tests of the pin checker: every rule of ADR 0033 D4 has its own test. Only the target `org_harness` includes
//! this file, so that the runner `e2e_org` has no code that only tests use.

use std::fmt::Write as _;
use std::path::Path;

use crate::pins::{PinError, check, check_directory, parse_compose, service_images};

const HEX: &str = "169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103ef8";
const DIGEST: &str = "sha256:169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103ef8";
const HEX_63: &str = "169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103ef";
const HEX_G: &str = "169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103efg";
const COMMIT_39: &str = "34205141fd91bdaffbca08249cbf7bd361e2a0b";
const COMMIT_G: &str = "g34205141fd91bdaffbca08249cbf7bd361e2a0b";
const COMMIT: &str = "834205141fd91bdaffbca08249cbf7bd361e2a0b";

fn compose(images: &[&str]) -> Vec<(String, String)> {
    let mut services = String::new();
    for (i, image) in images.iter().enumerate() {
        writeln!(services, "  s{i}:\n    image: {image}").expect("a string takes text");
    }
    vec![(
        "compose.test.yml".to_owned(),
        format!("services:\n{services}"),
    )]
}

fn lock_with(entries: &str) -> String {
    format!("[meta]\nbumped = \"2026-12-07\"\n\n{entries}")
}

fn gateway() -> String {
    lock_with(&format!(
        "[source.gateway]\nrepository = \"https://example.test/gateway.git\"\ncommit = \"{COMMIT}\"\n"
    ))
}

#[test]
fn an_empty_lock_and_no_compose_file_pass() {
    assert_eq!(check(&lock_with(""), &[]), Vec::new());
}

#[test]
fn a_pinned_literal_and_a_variable_of_the_lock_pass() {
    let literal = format!("valkey/valkey:9.2.1@{DIGEST}");
    let files = compose(&[&literal, "${ORG_E2E_GATEWAY_IMAGE}"]);
    assert_eq!(check(&gateway(), &files), Vec::new());
}

#[test]
fn the_latest_tag_is_rejected() {
    let reference = format!("valkey/valkey:latest@{DIGEST}");
    let errors = check(&lock_with(""), &compose(&[&reference]));
    assert!(
        matches!(errors.as_slice(), [PinError::FloatingTag { reference: r, .. }] if *r == reference)
    );
}

#[test]
fn a_reference_without_a_tag_is_rejected() {
    let errors = check(&lock_with(""), &compose(&["valkey/valkey"]));
    assert!(matches!(errors.as_slice(), [PinError::FloatingTag { .. }]));
}

#[test]
fn a_tag_with_an_empty_name_is_rejected() {
    let errors = check(&lock_with(""), &compose(&["\"valkey/valkey:\""]));
    assert!(matches!(errors.as_slice(), [PinError::FloatingTag { .. }]));
}

#[test]
fn a_registry_port_is_not_a_tag() {
    let errors = check(&lock_with(""), &compose(&["localhost:5000/valkey"]));
    assert!(matches!(errors.as_slice(), [PinError::FloatingTag { .. }]));
    let pinned = format!("localhost:5000/valkey:9@{DIGEST}");
    assert_eq!(check(&lock_with(""), &compose(&[&pinned])), Vec::new());
}

#[test]
fn a_tag_without_a_digest_is_rejected() {
    let errors = check(&lock_with(""), &compose(&["valkey/valkey:9.2.1"]));
    assert!(matches!(
        errors.as_slice(),
        [PinError::MissingDigest { .. }]
    ));
}

#[test]
fn a_digest_that_is_not_sha256_and_64_lower_case_hex_digits_is_rejected() {
    let bad = [
        "sha256:abc".to_owned(),
        format!("sha512:{HEX}"),
        format!("sha256:{}", HEX.to_uppercase()),
        format!("sha256:{HEX}0"),
        format!("sha256:{HEX_63}"),
        format!("sha256:{HEX_G}"),
    ];
    for digest in bad {
        let reference = format!("valkey/valkey:9@{digest}");
        let errors = check(&lock_with(""), &compose(&[&reference]));
        assert!(
            matches!(errors.as_slice(), [PinError::BadDigest { .. }]),
            "{digest}: {errors:?}"
        );
    }
}

#[test]
fn a_source_commit_that_is_not_40_lower_case_hex_digits_is_rejected() {
    for commit in [
        "8342051",
        COMMIT_39,
        COMMIT_G,
        &COMMIT.to_uppercase(),
        &format!("{COMMIT}0"),
    ] {
        let lock = lock_with(&format!(
            "[source.gateway]\nrepository = \"https://example.test/g.git\"\ncommit = \"{commit}\"\n"
        ));
        let errors = check(&lock, &compose(&["${ORG_E2E_GATEWAY_IMAGE}"]));
        assert_eq!(
            errors,
            vec![PinError::BadCommit {
                entry: "gateway".to_owned()
            }],
            "{commit}"
        );
    }
}

#[test]
fn a_source_without_a_commit_that_is_not_self_is_rejected() {
    let lock = lock_with("[source.gateway]\nrepository = \"https://example.test/g.git\"\n");
    let errors = check(&lock, &compose(&["${ORG_E2E_GATEWAY_IMAGE}"]));
    assert_eq!(
        errors,
        vec![PinError::BadCommit {
            entry: "gateway".to_owned()
        }]
    );
}

#[test]
fn a_source_without_a_repository_name_is_rejected() {
    let lock = lock_with(&format!(
        "[source.gateway]\nrepository = \" \"\ncommit = \"{COMMIT}\"\n"
    ));
    let errors = check(&lock, &compose(&["${ORG_E2E_GATEWAY_IMAGE}"]));
    assert_eq!(
        errors,
        vec![PinError::BadRepository {
            entry: "gateway".to_owned()
        }]
    );
}

#[test]
fn the_service_entry_is_built_from_self_and_defines_its_variable() {
    let lock = lock_with("[source.service]\nrepository = \"self\"\n");
    assert_eq!(
        check(&lock, &compose(&["${ORG_E2E_SERVICE_IMAGE}"])),
        Vec::new()
    );
}

#[test]
fn self_is_rejected_for_every_other_entry() {
    let lock = lock_with("[source.gateway]\nrepository = \"self\"\n");
    let errors = check(&lock, &compose(&["${ORG_E2E_GATEWAY_IMAGE}"]));
    assert_eq!(
        errors,
        vec![PinError::BadRepository {
            entry: "gateway".to_owned()
        }]
    );
}

#[test]
fn self_with_a_commit_is_rejected_for_the_service() {
    let lock = lock_with(&format!(
        "[source.service]\nrepository = \"self\"\ncommit = \"{COMMIT}\"\n"
    ));
    let errors = check(&lock, &compose(&["${ORG_E2E_SERVICE_IMAGE}"]));
    assert_eq!(
        errors,
        vec![PinError::BadRepository {
            entry: "service".to_owned()
        }]
    );
}

#[test]
fn a_variable_that_the_lock_does_not_define_is_rejected() {
    let errors = check(
        &gateway(),
        &compose(&["${ORG_E2E_GATEWAY_IMAGE}", "${ORG_E2E_OTHER_IMAGE}"]),
    );
    assert_eq!(
        errors,
        vec![PinError::UnknownVariable {
            file: "compose.test.yml".to_owned(),
            variable: "${ORG_E2E_OTHER_IMAGE}".to_owned()
        }]
    );
}

#[test]
fn a_variable_with_a_default_is_rejected() {
    let errors = check(
        &gateway(),
        &compose(&["${ORG_E2E_GATEWAY_IMAGE:-gateway:latest}"]),
    );
    assert!(matches!(
        errors.as_slice(),
        [
            PinError::UnknownVariable { .. },
            PinError::UnusedEntry { .. }
        ]
    ));
}

#[test]
fn the_variable_of_an_entry_is_its_upper_case_name() {
    let lock = lock_with(&format!(
        "[source.user_service]\nrepository = \"https://example.test/u.git\"\ncommit = \"{COMMIT}\"\n"
    ));
    assert_eq!(
        check(&lock, &compose(&["${ORG_E2E_USER_SERVICE_IMAGE}"])),
        Vec::new()
    );
}

#[test]
fn a_published_image_entry_is_checked_and_defines_its_variable() {
    let reference = format!("ghcr.io/example/gateway:1.0.0@{DIGEST}");
    let lock = lock_with(&format!("[image.gateway]\nref = \"{reference}\"\n"));
    assert_eq!(
        check(&lock, &compose(&["${ORG_E2E_GATEWAY_IMAGE}"])),
        Vec::new()
    );
    let floating = lock_with("[image.gateway]\nref = \"ghcr.io/example/gateway:latest\"\n");
    let errors = check(&floating, &compose(&["${ORG_E2E_GATEWAY_IMAGE}"]));
    assert!(
        matches!(errors.as_slice(), [PinError::FloatingTag { place, .. }] if place.contains("[image.gateway]"))
    );
}

#[test]
fn a_literal_reference_of_a_lock_image_counts_as_a_use() {
    let reference = format!("ghcr.io/example/gateway:1.0.0@{DIGEST}");
    let lock = lock_with(&format!("[image.gateway]\nref = \"{reference}\"\n"));
    assert_eq!(check(&lock, &compose(&[&reference])), Vec::new());
}

#[test]
fn a_lock_entry_that_no_compose_file_uses_is_rejected() {
    let errors = check(
        &gateway(),
        &compose(&[&format!("valkey/valkey:9@{DIGEST}")]),
    );
    assert_eq!(
        errors,
        vec![PinError::UnusedEntry {
            entry: "gateway".to_owned()
        }]
    );
    assert_eq!(
        check(&gateway(), &[]),
        vec![PinError::UnusedEntry {
            entry: "gateway".to_owned()
        }]
    );
}

#[test]
fn an_entry_defined_as_image_and_as_source_is_a_duplicate() {
    let reference = format!("ghcr.io/example/gateway:1.0.0@{DIGEST}");
    let lock = lock_with(&format!(
        "[image.gateway]\nref = \"{reference}\"\n\n[source.gateway]\nrepository = \"https://example.test/g.git\"\ncommit = \"{COMMIT}\"\n"
    ));
    let errors = check(&lock, &compose(&["${ORG_E2E_GATEWAY_IMAGE}"]));
    assert_eq!(
        errors,
        vec![PinError::Duplicate {
            entry: "gateway".to_owned()
        }]
    );
}

#[test]
fn an_entry_written_twice_is_a_duplicate() {
    let entry = format!(
        "[source.gateway]\nrepository = \"https://example.test/g.git\"\ncommit = \"{COMMIT}\"\n\n"
    );
    let errors = check(&lock_with(&format!("{entry}{entry}")), &[]);
    assert_eq!(
        errors,
        vec![PinError::Duplicate {
            entry: "gateway".to_owned()
        }]
    );
}

#[test]
fn an_entry_name_outside_lower_case_letters_digits_and_underscores_is_rejected() {
    for name in ["Gateway", "gate-way", "1gateway", "\"\""] {
        let lock = lock_with(&format!("[source.{name}]\nrepository = \"self\"\n"));
        let errors = check(&lock, &[]);
        assert!(
            matches!(errors.as_slice(), [PinError::InvalidName { .. }]),
            "{name}: {errors:?}"
        );
    }
}

#[test]
fn a_malformed_lock_is_rejected_whole() {
    for text in [
        "[source.gateway",
        "[unknown]\nkey = 1\n",
        "[meta]\nbumped = \"yesterday\"\n",
        "[source.gateway]\nrepository = 3\n",
    ] {
        let errors = check(text, &compose(&["valkey/valkey"]));
        assert!(
            matches!(errors.first(), Some(PinError::Malformed { .. })),
            "{text}: {errors:?}"
        );
    }
}

#[test]
fn a_compose_file_that_is_not_yaml_is_reported_with_its_name() {
    let files = vec![("compose.bad.yml".to_owned(), "services: [".to_owned())];
    let errors = check(&lock_with(""), &files);
    assert!(
        matches!(errors.as_slice(), [PinError::Unreadable { path, .. }] if path == "compose.bad.yml")
    );
}

#[test]
fn a_service_with_a_build_key_is_rejected() {
    let files = vec![(
        "compose.a.yml".to_owned(),
        "services:\n  built:\n    build: .\n    image: valkey/valkey:9@sha256:169567d6288e5f08aa141847c0c3e0864a32e727682ca6f052a20567c7103ef8\n".to_owned(),
    )];
    assert_eq!(
        check(&lock_with(""), &files),
        vec![PinError::BuildInCompose {
            file: "compose.a.yml".to_owned(),
            service: "built".to_owned()
        }]
    );
}

#[test]
fn a_service_without_an_image_and_a_file_without_services_are_ignored() {
    let files = vec![
        (
            "compose.a.yml".to_owned(),
            "services:\n  no-image:\n    command: [true]\n".to_owned(),
        ),
        (
            "compose.b.yml".to_owned(),
            "networks:\n  org: {}\n".to_owned(),
        ),
    ];
    assert_eq!(check(&lock_with(""), &files), Vec::new());
}

#[test]
fn an_image_that_a_service_takes_from_a_merge_key_is_checked() {
    let anchor = |image: &str| {
        vec![(
            "compose.merge.yml".to_owned(),
            format!(
                "x-node: &node\n  image: {image}\nservices:\n  a:\n    <<: *node\n    restart: 'no'\n"
            ),
        )]
    };
    let floating = check(&lock_with(""), &anchor("valkey/valkey:latest"));
    assert!(
        matches!(floating.as_slice(), [PinError::FloatingTag { reference, .. }] if reference == "valkey/valkey:latest"),
        "{floating:?}"
    );
    let undigested = check(&lock_with(""), &anchor("valkey/valkey:9.2.1"));
    assert!(
        matches!(undigested.as_slice(), [PinError::MissingDigest { .. }]),
        "{undigested:?}"
    );
    let pinned = check(
        &lock_with(""),
        &anchor(&format!("valkey/valkey:9.2.1@{DIGEST}")),
    );
    assert_eq!(pinned, Vec::new());
}

#[test]
fn an_anchor_that_merges_another_anchor_is_resolved() {
    let text =
        "x-a: &a\n  image: valkey/valkey:latest\nx-b: &b\n  <<: *a\nservices:\n  s:\n    <<: *b\n";
    let files = vec![("compose.nested.yml".to_owned(), text.to_owned())];
    let errors = check(&lock_with(""), &files);
    assert!(
        matches!(errors.as_slice(), [PinError::FloatingTag { .. }]),
        "{errors:?}"
    );
}

#[test]
fn every_violation_is_reported_with_its_place() {
    let errors = check(&gateway(), &compose(&["valkey/valkey:latest"]));
    let texts: Vec<String> = errors.iter().map(ToString::to_string).collect();
    assert_eq!(
        texts,
        vec![
            "compose.test.yml: `valkey/valkey:latest` has no tag or the tag latest".to_owned(),
            "images.lock: the entry `gateway` is used by no compose file".to_owned(),
        ]
    );
}

#[test]
fn the_pinned_references_of_the_root_compose_file_are_accepted() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker-compose.yml");
    let text = std::fs::read_to_string(root).expect("docker-compose.yml is readable");
    let document = parse_compose(&text).expect("docker-compose.yml is YAML");
    let images = service_images(&document);
    let literal: Vec<&str> = images
        .iter()
        .map(String::as_str)
        .filter(|image| !image.contains('$'))
        .collect();
    assert!(literal.len() >= 3, "{literal:?}");
    let files = compose(&literal);
    assert_eq!(check(&lock_with(""), &files), Vec::new());
}

#[test]
fn the_lock_and_the_compose_files_of_the_repository_pass() {
    let org = Path::new(env!("CARGO_MANIFEST_DIR")).join("org");
    assert_eq!(check_directory(&org), Ok(()));
}

#[test]
fn a_missing_compose_directory_is_reported_and_not_taken_for_no_files() {
    let dir = std::env::temp_dir().join(format!("org-pins-nodir-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temporary directory");
    std::fs::write(dir.join("images.lock"), lock_with("")).expect("lock");
    let errors = check_directory(&dir).expect_err("no compose directory");
    std::fs::remove_dir_all(&dir).expect("cleanup");
    assert!(
        matches!(errors.as_slice(), [PinError::Unreadable { path, .. }] if path.ends_with("compose")),
        "{errors:?}"
    );
}

#[test]
fn a_missing_lock_is_reported_with_its_path() {
    let missing = Path::new(env!("CARGO_MANIFEST_DIR")).join("org/does-not-exist");
    let errors = check_directory(&missing).expect_err("no lock");
    assert!(
        matches!(errors.as_slice(), [PinError::Unreadable { path, .. }] if path.contains("images.lock"))
    );
}

#[test]
fn a_directory_is_read_with_its_compose_files_in_name_order_and_other_files_ignored() {
    let dir = std::env::temp_dir().join(format!("org-pins-{}", std::process::id()));
    let compose = dir.join("compose");
    std::fs::create_dir_all(&compose).expect("temporary directory");
    std::fs::write(dir.join("images.lock"), gateway()).expect("lock");
    std::fs::write(
        compose.join("compose.b.yml"),
        "services:\n  b:\n    image: valkey/valkey\n",
    )
    .expect("file");
    std::fs::write(
        compose.join("compose.a.yml"),
        "services:\n  a:\n    image: ${ORG_E2E_GATEWAY_IMAGE}\n",
    )
    .expect("file");
    std::fs::write(
        compose.join("notes.yml"),
        "services:\n  c:\n    image: ignored\n",
    )
    .expect("file");
    let result = check_directory(&dir);
    std::fs::remove_dir_all(&dir).expect("cleanup");
    let errors = result.expect_err("compose.b.yml is floating");
    assert!(
        matches!(errors.as_slice(), [PinError::FloatingTag { place, .. }] if place == "compose.b.yml"),
        "{errors:?}"
    );
}
