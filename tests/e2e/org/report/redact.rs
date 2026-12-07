//! The redaction of the report (story 3.3b, D15): a token, the id of a user, the SCRAM password of the run and the
//! `data` member of an event never reach `report.json`, `report.md` or the step summary.
//!
//! `text` is for every field (a token and a secret are removed); `excerpt` is for the lines of a component's log,
//! which also lose every UUID and every `data` member (the ids of users and the payloads of events).

/// What replaces a token.
pub(crate) const TOKEN: &str = "[redacted-token]";
/// What replaces the password of the run.
pub(crate) const SECRET: &str = "[redacted-password]";
/// What replaces the id of a user.
pub(crate) const UUID: &str = "[redacted-id]";
/// What replaces the value of a `data` member.
pub(crate) const DATA: &str = "\"data\":\"[redacted-data]\"";

/// A secret shorter than this is not redacted: it would match inside ordinary words (the script uses placeholders
/// such as `none` and `check` where a run has no password).
pub(crate) const MIN_SECRET: usize = 8;

/// The secrets of a run, removed from every text.
#[derive(Debug, Clone, Default)]
pub(crate) struct Redactor {
    secrets: Vec<String>,
}

impl Redactor {
    /// A redactor for `secrets`; one shorter than `MIN_SECRET` is ignored (it would match everywhere).
    pub(crate) fn new(secrets: impl IntoIterator<Item = String>) -> Self {
        Self {
            secrets: secrets
                .into_iter()
                .filter(|secret| secret.trim().len() >= MIN_SECRET)
                .collect(),
        }
    }

    /// `input` without tokens and without the secrets of the run.
    pub(crate) fn text(&self, input: &str) -> String {
        let mut output = replace_with(input, token_length, TOKEN);
        for secret in &self.secrets {
            output = output.replace(secret.as_str(), SECRET);
        }
        output
    }

    /// `input` as a log excerpt: also without UUIDs and without `data` members.
    pub(crate) fn excerpt(&self, input: &str) -> String {
        let text = self.text(input);
        let text = replace_with(&text, data_length, DATA);
        replace_with(&text, uuid_length, UUID)
    }
}

/// Replaces every place where `length` finds a match, with `replacement`. `length` receives the rest of the text and
/// the byte before it, and returns the length of the match that starts there.
fn replace_with(
    input: &str,
    length: fn(&str, Option<u8>) -> Option<usize>,
    replacement: &str,
) -> String {
    let mut output = String::with_capacity(input.len());
    let mut skip_to = 0;
    for (index, character) in input.char_indices() {
        if index < skip_to {
            continue;
        }
        let before = index
            .checked_sub(1)
            .and_then(|at| input.as_bytes().get(at))
            .copied();
        match input.get(index..).and_then(|rest| length(rest, before)) {
            Some(size) if size > 0 => {
                output.push_str(replacement);
                skip_to = index.saturating_add(size);
            }
            _ => output.push(character),
        }
    }
    output
}

fn word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'
}

/// The length of the base64url run at the start of `text`.
fn run_length(text: &str) -> usize {
    text.bytes().take_while(|byte| word_byte(*byte)).count()
}

/// A JWT: `eyJ...`, then two more base64url segments, each after a dot.
fn token_length(text: &str, before: Option<u8>) -> Option<usize> {
    if !text.starts_with("eyJ") || before.is_some_and(word_byte) {
        return None;
    }
    let mut size = run_length(text);
    for _ in 0..2 {
        let rest = text.get(size..)?.strip_prefix('.')?;
        let segment = run_length(rest);
        if segment == 0 {
            return None;
        }
        size = size.saturating_add(1).saturating_add(segment);
    }
    Some(size)
}

/// A UUID in its textual form, not part of a longer word.
fn uuid_length(text: &str, before: Option<u8>) -> Option<usize> {
    const SHAPE: [usize; 4] = [8, 13, 18, 23];
    let bytes = text.as_bytes().get(..36)?;
    let shaped = bytes.iter().enumerate().all(|(at, byte)| {
        if SHAPE.contains(&at) {
            *byte == b'-'
        } else {
            byte.is_ascii_hexdigit()
        }
    });
    let after = text.as_bytes().get(36).copied();
    let alone = !before.is_some_and(word_byte) && !after.is_some_and(word_byte);
    (shaped && alone).then_some(36)
}

/// The end of the JSON value at the start of `text` (an object, an array, a string or a bare word).
fn value_length(text: &str) -> usize {
    let bytes = text.as_bytes();
    let (mut depth, mut quoted, mut escaped) = (0_usize, false, false);
    for (at, byte) in bytes.iter().enumerate() {
        if quoted {
            match (escaped, *byte) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => {
                    quoted = false;
                    if depth == 0 {
                        return at.saturating_add(1);
                    }
                }
                _ => {}
            }
            continue;
        }
        match *byte {
            b'"' => quoted = true,
            b'{' | b'[' => depth = depth.saturating_add(1),
            b'}' | b']' if depth > 0 => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return at.saturating_add(1);
                }
            }
            b',' | b'}' | b']' | b' ' | b'\n' if depth == 0 => return at,
            _ => {}
        }
    }
    bytes.len()
}

/// A `"data"` member: the key, the colon and the whole value.
fn data_length(text: &str, _before: Option<u8>) -> Option<usize> {
    let rest = text.strip_prefix("\"data\"")?;
    let after_space = rest.trim_start();
    let value = after_space.strip_prefix(':')?.trim_start();
    let consumed = text
        .len()
        .saturating_sub(value.len())
        .saturating_add(value_length(value));
    Some(consumed)
}
