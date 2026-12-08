//! The third-party reference of a repository, read from the compose files themselves (the pin source), so that a
//! tool that rewrites the references (Dependabot) in every file at once keeps the compose-text tests green. A test
//! compares a service with `agreed(repository)`; the digest is not copied into a test.

use crate::pins::literal_images;

const FILES: [(&str, &str); 5] = [
    ("compose.base.yml", include_str!("compose/compose.base.yml")),
    (
        "compose.kafka.yml",
        include_str!("compose/compose.kafka.yml"),
    ),
    (
        "compose.service.yml",
        include_str!("compose/compose.service.yml"),
    ),
    ("compose.iam.yml", include_str!("compose/compose.iam.yml")),
    (
        "compose.real-producers.yml",
        include_str!("compose/compose.real-producers.yml"),
    ),
];

/// `<repository>:<tag>@sha256:<64 hex>`: a tag and a digest.
pub(crate) fn assert_pinned(image: &str, repository: &str) {
    let rest = image
        .strip_prefix(repository)
        .and_then(|rest| rest.strip_prefix(':'))
        .unwrap_or_else(|| panic!("{image} is not an image of {repository}"));
    let (tag, digest) = rest
        .split_once("@sha256:")
        .unwrap_or_else(|| panic!("{image} has no digest"));
    assert!(
        !tag.is_empty() && tag != "latest",
        "{image} has no fixed tag"
    );
    assert!(
        digest.len() == 64 && digest.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
        "{image}: the digest is not 64 lower-case hex digits"
    );
}

/// The one reference that every compose file uses for `repository`; the files must agree, and the reference must be
/// pinned.
pub(crate) fn agreed(repository: &str) -> String {
    let files: Vec<(String, String)> = FILES
        .iter()
        .map(|(name, text)| ((*name).to_owned(), (*text).to_owned()))
        .collect();
    let mut found: Vec<(String, String)> = literal_images(&files)
        .into_iter()
        .filter(|(_, image)| image.starts_with(&format!("{repository}:")))
        .collect();
    found.sort();
    let (_, first) = found
        .first()
        .unwrap_or_else(|| panic!("no compose service runs {repository}"))
        .clone();
    assert_pinned(&first, repository);
    for (service, image) in &found {
        assert_eq!(
            image, &first,
            "{service} runs another {repository} than the others"
        );
    }
    first
}
