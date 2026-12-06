//! Reads the answers of the scripts. Every function is pure and answers `None` for a value that is
//! not shaped as the script writes it, which the repository reports as a failed call.

use history_domain::{
    CatchUpItem, CatchUpOutcome, CatchUpPage, Digest, Epoch, HistoryCursor, Notification,
    NotificationId, OwnerId, StoreOutcome, StoredNotification, SyncCursor, UnreadCount,
};
use redis::Value;

use super::codec;

/// A page as the script answers it: the notifications that read back and how many bodies did not.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Page {
    /// The notifications, newest first.
    pub items: Vec<StoredNotification>,
    /// The number of bodies that the codec or the domain refused; they are left out.
    pub invalid: usize,
    /// The number of entries that the script answered, the refused bodies included.
    pub raw: usize,
    /// The score of the last entry that the script answered, the refused bodies included: the
    /// cursor from which the walk goes on. `None` for no entry or a score that is no integer.
    pub last_score: Option<i64>,
    /// The cursor of the highest key stored when the script read the page; `None` for an owner
    /// without an epoch.
    pub newest: Option<SyncCursor>,
}

/// An integer answer.
#[must_use]
pub const fn integer(value: &Value) -> Option<i64> {
    if let Value::Int(number) = value {
        Some(*number)
    } else {
        None
    }
}

const fn outcome(code: i64) -> Option<StoreOutcome> {
    match code {
        0 => Some(StoreOutcome::Stored),
        1 => Some(StoreOutcome::Duplicate),
        2 => Some(StoreOutcome::OverCap),
        3 => Some(StoreOutcome::Expired),
        _ => None,
    }
}

/// The outcomes of an ingest of `expected` notifications.
#[must_use]
pub fn outcomes(value: &Value, expected: usize) -> Option<Vec<StoreOutcome>> {
    let Value::Array(codes) = value else {
        return None;
    };
    if codes.len() != expected {
        return None;
    }
    codes
        .iter()
        .map(|code| integer(code).and_then(outcome))
        .collect()
}

/// The progress mark as `GET` answers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    /// The key does not exist.
    Missing,
    /// The key holds this position.
    At(u64),
}

/// The progress mark that `GET` answered, or `None` for anything else: a text that is no unsigned
/// integer and any other kind of answer.
#[must_use]
pub fn mark(value: &Value) -> Option<Mark> {
    if matches!(value, Value::Nil) {
        return Some(Mark::Missing);
    }
    let Value::BulkString(text) = value else {
        return None;
    };
    std::str::from_utf8(text).ok()?.parse().ok().map(Mark::At)
}

const fn bytes(value: &Value) -> Option<&[u8]> {
    if let Value::BulkString(bytes) = value {
        Some(bytes.as_slice())
    } else {
        None
    }
}

/// One entry of a page, read.
enum Entry {
    /// A notification.
    Valid(Box<StoredNotification>),
    /// A body that the codec or the domain refuses.
    Invalid,
}

/// One entry of a page: score, id, body, unread flag and arrival key (`0` for none). `None` is a shape that the script
/// never writes.
fn entry(owner: &OwnerId, quad: &[Value; 5]) -> Option<Entry> {
    let [score, id, body, unread, key] = quad;
    let score = std::str::from_utf8(bytes(score)?).ok()?;
    let id = std::str::from_utf8(bytes(id)?).ok()?;
    let body = bytes(body)?;
    let unread = bytes(unread)? == b"1";
    let key: u64 = std::str::from_utf8(bytes(key)?).ok()?.parse().ok()?;
    Some(
        stored(
            owner,
            &Row {
                score,
                id,
                body,
                unread,
                key,
            },
        )
        .map_or(Entry::Invalid, |item| Entry::Valid(Box::new(item))),
    )
}

/// The raw fields of one stored notification.
struct Row<'a> {
    score: &'a str,
    id: &'a str,
    body: &'a [u8],
    unread: bool,
    key: u64,
}

fn stored(owner: &OwnerId, row: &Row<'_>) -> Option<StoredNotification> {
    let body = codec::decode(row.body).ok()?;
    Some(StoredNotification {
        cursor: HistoryCursor::parse(row.score).ok()?,
        notification: Notification {
            id: NotificationId::parse(row.id).ok()?,
            owner: owner.clone(),
            type_code: body.type_code,
            occurred_at: body.occurred_at,
            parameters: body.parameters,
            read: !row.unread,
            event_id: Some(row.key).filter(|key| *key > 0),
            project_id: None,
        },
    })
}

/// The score of one entry of a page, as an integer.
fn raw_score(quad: &[Value; 5]) -> Option<i64> {
    std::str::from_utf8(bytes(&quad[0])?).ok()?.parse().ok()
}

/// The epoch that 16 hexadecimal digits write.
fn epoch_of(digits: &str) -> Option<Epoch> {
    u64::from_str_radix(digits, 16).ok().map(Epoch::new)
}

/// The page of `owner` in `value`.
#[must_use]
pub fn page(owner: &OwnerId, value: &Value) -> Option<Page> {
    let Value::Array(flat) = value else {
        return None;
    };
    let [epoch_value, high_value, entries @ ..] = flat.as_slice() else {
        return None;
    };
    let (quads, rest) = entries.as_chunks::<5>();
    if !rest.is_empty() {
        return None;
    }
    let mut page = Page {
        raw: quads.len(),
        last_score: quads.last().and_then(raw_score),
        newest: match text(epoch_value)? {
            "" => None,
            digits => {
                Some(SyncCursor::new(epoch_of(digits)?, text(high_value)?.parse().ok()?).ok()?)
            }
        },
        ..Page::default()
    };
    for quad in quads {
        match entry(owner, quad)? {
            Entry::Valid(item) => page.items.push(*item),
            Entry::Invalid => page.invalid = page.invalid.saturating_add(1),
        }
    }
    Some(page)
}

/// A catch-up as the script answers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatchUp {
    /// The outcome, without the notifications whose bodies were refused.
    pub outcome: CatchUpOutcome,
    /// The number of bodies that the codec or the domain refused; they are left out.
    pub invalid: usize,
}

fn text(value: &Value) -> Option<&str> {
    std::str::from_utf8(bytes(value)?).ok()
}

/// One six-tuple of a catch-up, read: the key of the entry, 0 for none, and what it holds.
struct Read {
    key: u64,
    entry: Content,
}

/// What a six-tuple of a catch-up holds.
enum Content {
    /// A notification.
    Item(Box<CatchUpItem>),
    /// A body that the codec or the domain refuses.
    Refused,
}

/// One six-tuple of a catch-up: key, id, body, project, score and unread flag. `None` is a shape
/// that the script never writes.
fn catch_up_item(owner: &OwnerId, six: &[Value; 6]) -> Option<Read> {
    let [key, id, body, project, score, unread] = six;
    let key: u64 = text(key)?.parse().ok()?;
    let project = match text(project)? {
        "" => None,
        name => Some(OwnerId::new(name.to_owned()).ok()?),
    };
    let stored = stored(
        owner,
        &Row {
            score: text(score)?,
            id: text(id)?,
            body: bytes(body)?,
            unread: bytes(unread)? == b"1",
            key,
        },
    );
    let entry = stored.map_or(Content::Refused, |stored| {
        Content::Item(Box::new(CatchUpItem {
            key: (key > 0).then_some(key),
            project_id: project,
            stored,
        }))
    });
    Some(Read { key, entry })
}

/// The catch-up of `owner` in `value`.
#[must_use]
pub fn catch_up(owner: &OwnerId, value: &Value) -> Option<CatchUp> {
    let Value::Array(flat) = value else {
        return None;
    };
    let [status, rest @ ..] = flat.as_slice() else {
        return None;
    };
    match integer(status)? {
        0 if rest.is_empty() => {
            return Some(CatchUp {
                outcome: CatchUpOutcome::CursorUnknown,
                invalid: 0,
            });
        }
        1 => {}
        _ => return None,
    }
    let [epoch_value, more, gap, entries @ ..] = rest else {
        return None;
    };
    let epoch = match text(epoch_value)? {
        "" => None,
        digits => Some(epoch_of(digits)?),
    };
    let (sixes, left) = entries.as_chunks::<6>();
    if !left.is_empty() {
        return None;
    }
    let mut items = Vec::new();
    let mut invalid = 0_usize;
    let mut last_key = None;
    for six in sixes {
        let read = catch_up_item(owner, six)?;
        last_key = Some(read.key);
        match read.entry {
            Content::Item(item) => items.push(*item),
            Content::Refused => invalid = invalid.saturating_add(1),
        }
    }
    Some(CatchUp {
        outcome: CatchUpOutcome::Page(CatchUpPage {
            items,
            last_key,
            more: flag(more)?,
            retention_gap: flag(gap)?,
            epoch,
        }),
        invalid,
    })
}

/// A flag the script writes as 0 or 1.
fn flag(value: &Value) -> Option<bool> {
    match integer(value)? {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// The digest in `value`: the epoch, the highest key, the floor and the revision as texts and the
/// unread count as an integer.
#[must_use]
pub fn digest(value: &Value) -> Option<Digest> {
    let Value::Array(flat) = value else {
        return None;
    };
    let [epoch_value, high, floor, revision, unread] = flat.as_slice() else {
        return None;
    };
    let number = |value: &Value| text(value)?.parse::<u64>().ok();
    Some(Digest {
        epoch: match text(epoch_value)? {
            "" => None,
            digits => Some(epoch_of(digits)?),
        },
        high: number(high)?,
        floor: number(floor)?,
        revision: number(revision)?,
        unread: UnreadCount::from_signed(integer(unread)?),
    })
}

#[cfg(test)]
mod tests;
