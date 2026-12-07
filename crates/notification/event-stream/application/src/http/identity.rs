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

    /// The identity the headers state and the headers that were present and not valid; see
    /// [`read_identity`].
    #[must_use]
    pub fn read(&self) -> (StreamIdentity, InvalidHeaders) {
        read_identity(&self.0)
    }
}

/// The headers of a request that were present and not valid, in the order of the document.
///
/// Reading the identity counts nothing: a transport reports them with [`Self::report`] once the
/// request passed its checks, so a refused request counts no header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidHeaders(Vec<IamHeader>);

impl InvalidHeaders {
    /// Counts each invalid header once in `metrics`.
    pub fn report(&self, metrics: &dyn IamMetrics) {
        for header in &self.0 {
            metrics.iam_header_invalid(*header);
        }
    }
}

/// The identity of the stream that `headers` open, and the headers that were not valid.
///
/// The subject is kept only for the kind `user`, and the subject of a `service` is neither
/// checked nor reported, because it is discarded; the session and the policy version are kept as
/// sent. A header that is present and not valid is read as absent and listed once; a missing
/// header is absent and not listed. Nothing is counted here.
#[must_use]
pub fn read_identity(headers: &HeaderMap) -> (StreamIdentity, InvalidHeaders) {
    let (kind, kind_invalid) = read(headers, &SUBJECT_KIND, SubjectKind::parse);
    let (subject, subject_invalid) = if kind == Some(SubjectKind::Service) {
        (None, false)
    } else {
        read(headers, &SUBJECT, principal)
    };
    let (session, session_invalid) = read(headers, &SESSION, principal);
    let (policy_version, version_invalid) = read(headers, &POLICY_VERSION, |text| {
        PolicyVersion::new(text).ok()
    });
    let invalid = [
        (IamHeader::Subject, subject_invalid),
        (IamHeader::SubjectKind, kind_invalid),
        (IamHeader::Session, session_invalid),
        (IamHeader::PolicyVersion, version_invalid),
    ]
    .into_iter()
    .filter_map(|(header, invalid)| invalid.then_some(header))
    .collect();
    let identity = StreamIdentity::new(
        subject.filter(|_subject| kind == Some(SubjectKind::User)),
        session,
        policy_version,
    );
    (identity, InvalidHeaders(invalid))
}

/// The identity of `headers`, its invalid headers counted at once in `metrics`.
#[cfg(test)]
fn stream_identity(headers: &HeaderMap, metrics: &dyn IamMetrics) -> StreamIdentity {
    let (identity, invalid) = read_identity(headers);
    invalid.report(metrics);
    identity
}

/// 1 to 255 visible ASCII characters.
fn principal(text: &str) -> Option<PrincipalText> {
    PrincipalText::new(text.to_owned()).ok()
}

/// The value of the header `name` that `parse` accepts, and whether the header is present and
/// invalid: it has more than one value, a value that is not text, or one that `parse` refuses.
fn read<T>(
    headers: &HeaderMap,
    name: &HeaderName,
    parse: impl FnOnce(&str) -> Option<T>,
) -> (Option<T>, bool) {
    let mut values = headers.get_all(name).iter();
    let Some(first) = values.next() else {
        return (None, false);
    };
    let parsed = if values.next().is_some() {
        None
    } else {
        first.to_str().ok().and_then(parse)
    };
    let invalid = parsed.is_none();
    (parsed, invalid)
}

#[cfg(test)]
mod tests;
