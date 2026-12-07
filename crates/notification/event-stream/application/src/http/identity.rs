//! The identity of a stream, read from the principal headers the API gateway sets (FR-5, D8).
//!
//! The gateway removes any `X-IAM-*` header a client sent and sets these four on every request it
//! admits, so they are trusted under the rule of ADR 0025 point 6. A value that does not follow
//! the rules is treated as absent, counted in `notification_iam_identity_headers_invalid_total`
//! and never answered with a 4xx: the gateway always sends valid values, and a refusal would only
//! break delivery. A value is never logged or labelled.

use axum::http::HeaderMap;
use axum::http::header::HeaderName;
use event_stream_domain::{IamHeader, IamMetrics, PolicyVersion, PrincipalText, StreamIdentity};

/// The subject of the principal.
pub const SUBJECT: HeaderName = HeaderName::from_static("x-iam-subject");

/// The kind of the subject: `user` or `service`.
pub const SUBJECT_KIND: HeaderName = HeaderName::from_static("x-iam-subject-kind");

/// The session of the principal.
pub const SESSION: HeaderName = HeaderName::from_static("x-iam-session");

/// The policy version of the gateway's snapshot that decided the request.
pub const POLICY_VERSION: HeaderName = HeaderName::from_static("x-iam-policy-version");

/// The four headers, in the order of the document.
const HEADERS: [HeaderName; 4] = [SUBJECT, SUBJECT_KIND, SESSION, POLICY_VERSION];

/// The kind of a subject: a `service` subject owns no user stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubjectKind {
    User,
    Service,
}

impl SubjectKind {
    /// The kind a header value names; `None` for any other text.
    fn parse(text: &str) -> Option<Self> {
        match text {
            "user" => Some(Self::User),
            "service" => Some(Self::Service),
            _other => None,
        }
    }
}

/// The principal headers of one request, carried from the transport to the code that registers
/// the stream (the GraphQL link carries them like `Last-Event-ID`).
#[derive(Debug, Clone, Default)]
pub struct IamHeaders(HeaderMap);

impl IamHeaders {
    /// The four principal headers of `headers`, every value of each; any other header is left
    /// out.
    #[must_use]
    pub fn of(headers: &HeaderMap) -> Self {
        let mut kept = HeaderMap::new();
        for name in HEADERS {
            for value in headers.get_all(&name) {
                kept.append(name.clone(), value.clone());
            }
        }
        Self(kept)
    }

    /// The identity the headers state; see [`stream_identity`].
    #[must_use]
    pub fn identity(&self, metrics: &dyn IamMetrics) -> StreamIdentity {
        stream_identity(&self.0, metrics)
    }
}

/// The identity of the stream that `headers` open.
///
/// The subject is kept only for the kind `user`; the session and the policy version are kept as
/// sent. Each header that is present and not valid is counted once in `metrics` and read as
/// absent; a missing header is absent and not counted.
#[must_use]
pub fn stream_identity(headers: &HeaderMap, metrics: &dyn IamMetrics) -> StreamIdentity {
    let subject = read(headers, &SUBJECT, IamHeader::Subject, metrics, principal);
    let kind = read(
        headers,
        &SUBJECT_KIND,
        IamHeader::SubjectKind,
        metrics,
        SubjectKind::parse,
    );
    let session = read(headers, &SESSION, IamHeader::Session, metrics, principal);
    let policy_version = read(
        headers,
        &POLICY_VERSION,
        IamHeader::PolicyVersion,
        metrics,
        |text| PolicyVersion::new(text).ok(),
    );
    StreamIdentity::new(
        subject.filter(|_subject| kind == Some(SubjectKind::User)),
        session,
        policy_version,
    )
}

/// 1 to 255 visible ASCII characters.
fn principal(text: &str) -> Option<PrincipalText> {
    PrincipalText::new(text.to_owned()).ok()
}

/// The value of the header `name` that `parse` accepts. A header that is present and has more
/// than one value, a value that is not text, or one that `parse` refuses is counted as invalid.
fn read<T>(
    headers: &HeaderMap,
    name: &HeaderName,
    which: IamHeader,
    metrics: &dyn IamMetrics,
    parse: impl FnOnce(&str) -> Option<T>,
) -> Option<T> {
    let mut values = headers.get_all(name).iter();
    let first = values.next()?;
    let parsed = if values.next().is_some() {
        None
    } else {
        first.to_str().ok().and_then(parse)
    };
    if parsed.is_none() {
        metrics.iam_header_invalid(which);
    }
    parsed
}

#[cfg(test)]
mod tests;
