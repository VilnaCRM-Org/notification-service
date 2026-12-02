//! The parameters of a notification: the few members of the event data the client needs to write
//! its sentence.

use std::collections::BTreeMap;
use std::fmt;

use crate::error::InvalidValue;

/// A scalar of the event data: a text of at most 256 characters, a JSON number or a boolean. The
/// value is never printed by `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct ParameterValue(Scalar);

#[derive(Clone, PartialEq, Eq)]
enum Scalar {
    Text(String),
    Number(String),
    Flag(bool),
}

/// A [`ParameterValue`] seen from outside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParameterKind<'a> {
    /// A text.
    Text(&'a str),
    /// A number, as the JSON text that wrote it.
    Number(&'a str),
    /// A boolean.
    Flag(bool),
}

impl ParameterValue {
    /// The most characters of a text.
    pub const MAX_TEXT_CHARS: usize = 256;

    /// A text value.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::ParameterText`] for a text of more than
    /// [`Self::MAX_TEXT_CHARS`] characters, and [`InvalidValue::ParameterChars`] for a text with a
    /// control character other than a tab, a line feed or a carriage return (a NUL would make
    /// PostgreSQL refuse the `jsonb` cast of the whole batch); the length is checked first.
    pub fn text(value: String) -> Result<Self, InvalidValue> {
        if value.chars().count() > Self::MAX_TEXT_CHARS {
            return Err(InvalidValue::ParameterText);
        }
        if value.chars().any(is_refused_control) {
            return Err(InvalidValue::ParameterChars);
        }
        Ok(Self(Scalar::Text(value)))
    }

    /// A number value, written as JSON writes it: `-?(0|[1-9][0-9]*)(.[0-9]+)?([eE][+-]?[0-9]+)?`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::ParameterNumber`] for any other text.
    pub fn number(text: String) -> Result<Self, InvalidValue> {
        if !is_json_number(text.as_bytes()) {
            return Err(InvalidValue::ParameterNumber);
        }
        Ok(Self(Scalar::Number(text)))
    }

    /// A boolean value.
    #[must_use]
    pub const fn flag(value: bool) -> Self {
        Self(Scalar::Flag(value))
    }

    /// The value and its kind.
    #[must_use]
    pub fn kind(&self) -> ParameterKind<'_> {
        match &self.0 {
            Scalar::Text(text) => ParameterKind::Text(text),
            Scalar::Number(text) => ParameterKind::Number(text),
            Scalar::Flag(value) => ParameterKind::Flag(*value),
        }
    }

    /// The value as a JSON scalar.
    fn write_json(&self, out: &mut String) {
        match &self.0 {
            Scalar::Text(text) => write_json_string(out, text),
            Scalar::Number(text) => out.push_str(text),
            Scalar::Flag(true) => out.push_str("true"),
            Scalar::Flag(false) => out.push_str("false"),
        }
    }
}

impl fmt::Debug for ParameterValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ParameterValue(..)")
    }
}

/// A JSON object of scalars of at most 4096 bytes written compactly. Names are
/// `^[a-z][A-Za-z0-9]{0,63}$`. Values are never printed by `Debug`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Parameters(BTreeMap<String, ParameterValue>);

impl Parameters {
    /// The most bytes of the compact JSON text.
    pub const MAX_BYTES: usize = 4096;

    /// The longest name, in characters.
    pub const MAX_NAME_CHARS: usize = 64;

    /// Validates the names and the size.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::ParameterName`] for a name outside the grammar and
    /// [`InvalidValue::ParametersSize`] when the compact JSON text is longer than
    /// [`Self::MAX_BYTES`]; the names are checked first.
    pub fn new(members: BTreeMap<String, ParameterValue>) -> Result<Self, InvalidValue> {
        if !members.keys().all(|name| is_name(name)) {
            return Err(InvalidValue::ParameterName);
        }
        let parameters = Self(members);
        if parameters.to_json().len() > Self::MAX_BYTES {
            return Err(InvalidValue::ParametersSize);
        }
        Ok(parameters)
    }

    /// Whether `name` is a parameter name: `^[a-z][A-Za-z0-9]{0,63}$`.
    #[must_use]
    pub fn is_name(name: &str) -> bool {
        is_name(name)
    }

    /// The members in the order of their names.
    pub fn members(&self) -> impl Iterator<Item = (&str, &ParameterValue)> {
        self.0.iter().map(|(name, value)| (name.as_str(), value))
    }

    /// The number of members.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there is no member.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The compact JSON object, members in the order of their names.
    #[must_use]
    pub fn to_json(&self) -> String {
        let mut out = String::from("{");
        for (position, (name, value)) in self.0.iter().enumerate() {
            if position > 0 {
                out.push(',');
            }
            write_json_string(&mut out, name);
            out.push(':');
            value.write_json(&mut out);
        }
        out.push('}');
        out
    }
}

impl fmt::Debug for Parameters {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Parameters({} members)", self.0.len())
    }
}

/// A control character that a text parameter refuses: every one but tab, line feed and carriage
/// return, the ordinary whitespace.
const fn is_refused_control(character: char) -> bool {
    character.is_control() && !matches!(character, '\t' | '\n' | '\r')
}

/// `^[a-z][A-Za-z0-9]{0,63}$`.
fn is_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes.next().is_some_and(|first| first.is_ascii_lowercase())
        && name.len() <= Parameters::MAX_NAME_CHARS
        && bytes.all(|byte| byte.is_ascii_alphanumeric())
}

/// The JSON number grammar of RFC 8259.
fn is_json_number(text: &[u8]) -> bool {
    let unsigned = text.strip_prefix(b"-").unwrap_or(text);
    let (integer, rest) = split_digits(unsigned);
    let integer_valid = match integer {
        [] => false,
        [b'0'] => true,
        [first, ..] => *first != b'0',
    };
    let (fraction_valid, rest) = rest.strip_prefix(b".").map_or((true, rest), |after_dot| {
        let (digits, rest) = split_digits(after_dot);
        (!digits.is_empty(), rest)
    });
    integer_valid && fraction_valid && is_exponent(rest)
}

/// Nothing, or `e` or `E`, an optional sign and one or more digits.
fn is_exponent(text: &[u8]) -> bool {
    let Some(after_e) = text.strip_prefix(b"e").or_else(|| text.strip_prefix(b"E")) else {
        return text.is_empty();
    };
    let unsigned = after_e
        .strip_prefix(b"+")
        .or_else(|| after_e.strip_prefix(b"-"))
        .unwrap_or(after_e);
    !unsigned.is_empty() && unsigned.iter().all(u8::is_ascii_digit)
}

/// The leading ASCII digits and what follows them.
fn split_digits(text: &[u8]) -> (&[u8], &[u8]) {
    let length = text.iter().take_while(|byte| byte.is_ascii_digit()).count();
    text.split_at(length)
}

/// A JSON string, as `serde_json` writes it: `"` and `\` escaped, the control characters as
/// `\b`, `\f`, `\n`, `\r`, `\t` or `\u00xx`, every other character as it is.
fn write_json_string(out: &mut String, text: &str) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if control < ' ' => push_unicode_escape(out, control),
            other => out.push(other),
        }
    }
    out.push('"');
}

/// `\u00xx` for a control character, the hex digits in lower case.
fn push_unicode_escape(out: &mut String, control: char) {
    let code = u32::from(control);
    out.push_str("\\u00");
    out.extend([code >> 4, code & 0xf].map(|nibble| char::from_digit(nibble, 16).unwrap_or('0')));
}

#[cfg(test)]
mod tests;
