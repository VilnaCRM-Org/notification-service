//! The Lua scripts of the store (decision D20) and the requests that run them.
//!
//! Every script names the seven keys of one owner, so it runs on one node and never meets a
//! `CROSSSLOT` error. Every script starts with the same prelude: it removes the entries older than
//! `now - ttl`, with their bodies and unread marks. There is no sweep; a key that nobody touches
//! expires through the `PEXPIRE` of the last write. A score is an integer below 2^53, so it is exact
//! in a double, and it leaves a script only through `string.format('%d', ..)`.

use std::sync::LazyLock;

use history_domain::{CatchUpStart, Epoch};
use redis::Script;

use super::key::OwnerKeys;
use super::link::Request;

/// The prelude: `KEYS` are the ranking, the bodies, the unread set, the trim watermark, the arrival
/// keys, the projects and the meta hash; `ARGV[1]` is now and `ARGV[2]` the time to live, both in
/// milliseconds, `ARGV[3]` the cap and `ARGV[4]` the epoch candidate, 16 hexadecimal digits.
///
/// The meta hash `n` holds the epoch `e` of the arrival index, the highest key `h` ever stored, the
/// floor `f` and the revision `r`. It is created when the ranking or the arrival keys exist and it
/// does not, with `e` from the candidate and `h` from the top of the arrival keys, and it lives
/// `max(7 days, ttl + 1 day)`. When the arrival keys are gone while `h` is above `f`, the floor
/// takes `h`: what was there is not replayable any more.
///
/// Every removal of a live entry (the TTL prune and the cap trim; a tombstone is not live, and an
/// entry that the ingest stored in this very call was never visible) deletes it from the arrival set
/// and the projects, raises the floor `f` to its key and the revision `r` by one. A mark that flips,
/// a mark-all that clears and a delete that matches raise `r` by one.
///
/// After the prune the prelude reconciles the arrival set with the ranking (decision D3), so that
/// pods that still run the scripts of #17, which know only the first four keys, can share the owner:
/// a member of the ranking that the arrival set lacks is added with the score 0, and a member of the
/// arrival set that the ranking lacks is removed with its project, the floor rising to its key. Each
/// such member raises the revision by one. Both sets are read whole (each holds at most the cap of
/// members, a larger one is a set that the cap was lowered under) and a member is matched by its
/// score, so that a keyed member never gets the score 0. When it changed anything and the ranking
/// exists, the arrival keys and the projects take the `PEXPIRE` of the owner, as the ingest does.
///
/// The watermark is a hash that takes the `PEXPIRE` of the other keys. Its field `m` is the highest
/// score that was ever removed, by the cap or by this prune; its other fields are the ids that were
/// removed from the millisecond of `m`, so that a replay of one of them is refused (decision D8).
/// When a removal reaches a later millisecond, the ids of the earlier one are dropped. The hash never
/// holds more than the cap of ids: when one more would pass it, the whole millisecond is closed
/// instead, `m` is set to the last score of that millisecond and the ids are dropped, so that
/// everything at or below that millisecond is refused.
const PRELUDE: &str = "
local now = tonumber(ARGV[1])
local floor = (now - tonumber(ARGV[2])) * 2048
if floor < 0 then floor = 0 end
local below = '(' .. string.format('%d', floor)
local cap = tonumber(ARGV[3])
local life = math.max(604800000, tonumber(ARGV[2]) + 86400000)
local function create_epoch(high)
  redis.call('HSET', KEYS[7], 'e', ARGV[4], 'h', string.format('%d', high), 'f', '0', 'r', '0')
  redis.call('PEXPIRE', KEYS[7], life)
end
local function ensure_epoch()
  if redis.call('EXISTS', KEYS[7]) == 1 then return end
  local top = redis.call('ZREVRANGE', KEYS[5], 0, 0, 'WITHSCORES')
  local high = 0
  if #top > 0 then high = tonumber(top[2]) end
  create_epoch(high)
end
if redis.call('EXISTS', KEYS[1]) == 1 or redis.call('EXISTS', KEYS[5]) == 1 then ensure_epoch() end
if redis.call('EXISTS', KEYS[5]) == 0 and redis.call('EXISTS', KEYS[7]) == 1 then
  local meta = redis.call('HMGET', KEYS[7], 'h', 'f')
  if tonumber(meta[1]) > tonumber(meta[2]) then redis.call('HSET', KEYS[7], 'f', meta[1]) end
end
local fresh = {}
local function bump(times)
  if times <= 0 then return end
  ensure_epoch()
  redis.call('HINCRBY', KEYS[7], 'r', times)
  redis.call('PEXPIRE', KEYS[7], life)
end
local function lift(key)
  if key <= 0 then return end
  ensure_epoch()
  if key > tonumber(redis.call('HGET', KEYS[7], 'f')) then
    redis.call('HSET', KEYS[7], 'f', string.format('%d', key))
  end
end
local function forget(id)
  local body = redis.call('HGET', KEYS[2], id)
  local key = tonumber(redis.call('ZSCORE', KEYS[5], id)) or 0
  redis.call('HDEL', KEYS[2], id)
  redis.call('SREM', KEYS[3], id)
  redis.call('ZREM', KEYS[5], id)
  redis.call('HDEL', KEYS[6], id)
  if not body or body == '' or fresh[id] then return 0 end
  lift(key)
  return 1
end
local function raise(removed)
  local top = tonumber(removed[#removed])
  local current = tonumber(redis.call('HGET', KEYS[4], 'm'))
  local current_base = -1
  if current then current_base = current - current % 2048 end
  local top_base = top - top % 2048
  if top_base > current_base then
    redis.call('DEL', KEYS[4])
    current_base = top_base
  end
  if not current or top > current then redis.call('HSET', KEYS[4], 'm', string.format('%d', top)) end
  for r = 1, #removed, 2 do
    local score = tonumber(removed[r + 1])
    if score - score % 2048 == current_base then
      if redis.call('HLEN', KEYS[4]) > cap then
        redis.call('DEL', KEYS[4])
        redis.call('HSET', KEYS[4], 'm', string.format('%d', current_base + 2047))
        break
      end
      redis.call('HSET', KEYS[4], removed[r], '1')
    end
  end
  redis.call('PEXPIRE', KEYS[4], ARGV[2])
end
local stale = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', below, 'WITHSCORES')
local lost = 0
for i = 1, #stale, 2 do lost = lost + forget(stale[i]) end
if #stale > 0 then
  redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', below)
  raise(stale)
end
bump(lost)
local function reconcile()
  local members = redis.call('ZRANGE', KEYS[1], 0, -1)
  local indexed = redis.call('ZRANGE', KEYS[5], 0, -1, 'WITHSCORES')
  local stored, known = {}, {}
  for _, id in ipairs(members) do stored[id] = true end
  for i = 1, #indexed, 2 do known[indexed[i]] = true end
  local changed = 0
  local top = 0
  for i = 1, #indexed, 2 do
    if not stored[indexed[i]] then
      redis.call('ZREM', KEYS[5], indexed[i])
      redis.call('HDEL', KEYS[6], indexed[i])
      top = math.max(top, tonumber(indexed[i + 1]))
      changed = changed + 1
    end
  end
  for _, id in ipairs(members) do
    if not known[id] then
      redis.call('ZADD', KEYS[5], 'NX', 0, id)
      changed = changed + 1
    end
  end
  lift(top)
  bump(changed)
  if changed > 0 and redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('PEXPIRE', KEYS[5], ARGV[2])
    redis.call('PEXPIRE', KEYS[6], ARGV[2])
  end
end
if redis.call('EXISTS', KEYS[1]) == 1 or redis.call('EXISTS', KEYS[5]) == 1 then reconcile() end
";

/// A stored key below the highest key stored (`h`) is an overlapping consumer: the notification is
/// stored and the floor becomes `h + 1`, so every cursor at or below `h` reports a gap.
///
/// Ingest: `ARGV[5..]` are sextuples of id, base score, body, read flag, arrival key (0 for none)
/// and project (empty for none). One outcome per sextuple: 0 stored, 1 duplicate, 2 over the cap, 3 expired. An id that is not stored is over the
/// cap when its millisecond is before that of the watermark, or is that millisecond and the id was
/// removed there or the millisecond is closed: it is a replay of a trimmed notification. A stored one
/// that a later notification of the batch trimmed is over the cap too. A score is never moved once
/// it is given, so a cursor stays valid: when the tie-break of a millisecond is used up, a newcomer
/// of that millisecond is over the cap (at most 100 are kept, so over 1900 of its members were
/// trimmed already).
const INGEST_BODY: &str = "
local outcomes = {}
local newcomer = redis.call('EXISTS', KEYS[7]) == 0
local function refused(id, base)
  local mark = tonumber(redis.call('HGET', KEYS[4], 'm'))
  if not mark then return false end
  local mark_base = mark - mark % 2048
  if base ~= mark_base then return base < mark_base end
  return mark % 2048 == 2047 or redis.call('HEXISTS', KEYS[4], id) == 1
end
local function place(base)
  local top = redis.call('ZREVRANGEBYSCORE', KEYS[1], '(' .. string.format('%d', base + 2048),
    string.format('%d', base), 'WITHSCORES', 'LIMIT', 0, 1)
  if #top == 0 then return base end
  return tonumber(top[2]) + 1
end
local function trim()
  local excess = redis.call('ZCARD', KEYS[1]) - cap
  if excess <= 0 then return end
  local trimmed = redis.call('ZRANGE', KEYS[1], 0, excess - 1, 'WITHSCORES')
  local lost = 0
  for t = 1, #trimmed, 2 do
    redis.call('ZREM', KEYS[1], trimmed[t])
    lost = lost + forget(trimmed[t])
  end
  raise(trimmed)
  bump(lost)
end
local function store(id, base, body, read, key, project)
  local score = place(base)
  if score > base + 2047 then return 2 end
  redis.call('ZADD', KEYS[1], string.format('%d', score), id)
  redis.call('HSET', KEYS[2], id, body)
  redis.call('ZADD', KEYS[5], key, id)
  fresh[id] = true
  if project ~= '' then redis.call('HSET', KEYS[6], id, project) end
  if read == '0' then redis.call('SADD', KEYS[3], id) end
  trim()
  return 0
end
for i = 5, #ARGV, 6 do
  local id, base, body, read = ARGV[i], tonumber(ARGV[i + 1]), ARGV[i + 2], ARGV[i + 3]
  local outcome
  if base < floor then
    outcome = 3
  elseif redis.call('ZSCORE', KEYS[1], id) then
    outcome = 1
  elseif refused(id, base) then
    outcome = 2
  else
    outcome = store(id, base, body, read, ARGV[i + 4], ARGV[i + 5])
  end
  outcomes[#outcomes + 1] = outcome
end
local stored = false
local keys = {}
for i, outcome in ipairs(outcomes) do
  local at = 6 * i - 1
  if outcome == 0 and not redis.call('ZSCORE', KEYS[1], ARGV[at]) then
    outcomes[i] = 2
  elseif outcome == 0 then
    stored = true
    keys[#keys + 1] = tonumber(ARGV[at + 4])
  end
end
if stored then
  if newcomer then create_epoch(0) else ensure_epoch() end
  local high = tonumber(redis.call('HGET', KEYS[7], 'h'))
  local floor_key = tonumber(redis.call('HGET', KEYS[7], 'f'))
  for _, key in ipairs(keys) do
    if key > 0 then
      if key < high then floor_key = math.max(floor_key, high + 1) else high = key end
    end
  end
  redis.call('HSET', KEYS[7], 'h', string.format('%d', high), 'f', string.format('%d', floor_key))
  redis.call('HINCRBY', KEYS[7], 'r', 1)
  redis.call('PEXPIRE', KEYS[7], life)
end
for k = 1, 6 do redis.call('PEXPIRE', KEYS[k], ARGV[2]) end
return outcomes
";

/// Page: `ARGV[5]` is the cursor (empty for none) and `ARGV[6]` the limit. The answer starts with
/// the epoch (empty for none) and the highest key `h` of the meta hash, read after the prune and
/// the reconcile of the same call, and goes on with the entries score, id, body, unread flag and
/// arrival key (`0` for a notification without one) of the live notifications, newest first.
const PAGE_BODY: &str = "
local meta = redis.call('HMGET', KEYS[7], 'e', 'h')
local limit = tonumber(ARGV[6])
local high = '+inf'
if ARGV[5] ~= '' then high = '(' .. ARGV[5] end
local page = {meta[1] or '', meta[2] or '0'}
local found = 0
local offset = 0
while found < limit do
  local chunk = redis.call('ZREVRANGEBYSCORE', KEYS[1], high, '-inf', 'WITHSCORES', 'LIMIT', offset, 100)
  if #chunk == 0 then break end
  for i = 1, #chunk, 2 do
    local body = redis.call('HGET', KEYS[2], chunk[i])
    if body and body ~= '' and found < limit then
      found = found + 1
      page[#page + 1] = string.format('%d', tonumber(chunk[i + 1]))
      page[#page + 1] = chunk[i]
      page[#page + 1] = body
      page[#page + 1] = redis.call('SISMEMBER', KEYS[3], chunk[i]) == 1 and '1' or '0'
      page[#page + 1] = string.format('%d', tonumber(redis.call('ZSCORE', KEYS[5], chunk[i]) or '0'))
    end
  end
  offset = offset + 100
  if #chunk < 200 then break end
end
return page
";

/// Digest: the epoch (empty for none), the highest key, the floor and the revision of the meta hash
/// as texts, then the number of unread live notifications; an owner without a meta hash is all zero.
const DIGEST_BODY: &str = "
local meta = redis.call('HMGET', KEYS[7], 'e', 'h', 'f', 'r')
return {meta[1] or '', meta[2] or '0', meta[3] or '0', meta[4] or '0', redis.call('SCARD', KEYS[3])}
";

/// Count: the number of unread live notifications.
const COUNT_BODY: &str = "return redis.call('SCARD', KEYS[3])";

/// Mark: `ARGV[5]` is the id; 1 when the notification is live, else 0.
const MARK_BODY: &str = "
local body = redis.call('HGET', KEYS[2], ARGV[5])
if not body or body == '' then return 0 end
if redis.call('SREM', KEYS[3], ARGV[5]) == 1 then bump(1) end
return 1
";

/// Delete: `ARGV[5]` is the id; leaves the tombstone and answers 1, or 0 when it is not live.
const DELETE_BODY: &str = "
local body = redis.call('HGET', KEYS[2], ARGV[5])
if not body or body == '' then return 0 end
redis.call('HSET', KEYS[2], ARGV[5], '')
redis.call('SREM', KEYS[3], ARGV[5])
bump(1)
return 1
";

/// Mark-all: drops the unread set; the revision rises once when it held at least one.
const MARK_ALL_BODY: &str = "
if redis.call('SCARD', KEYS[3]) > 0 then
  redis.call('DEL', KEYS[3])
  bump(1)
end
return 1
";

/// Catch-up: `ARGV[5]` is the kind of the start (`none`, `origin` or `after`), `ARGV[6]` the epoch
/// and `ARGV[7]` the key of the cursor (`after` only, else empty and 0), `ARGV[8]` the `since` time
/// in milliseconds (empty for none), `ARGV[9]` the limit and `ARGV[10]` whether to create the epoch.
///
/// The answer is `{0}` for a cursor of another epoch than the owner's (also for an owner that has
/// none), else `{1, epoch, more, gap, ...}` followed by the six-tuples key, id, body, project, score
/// and unread flag of at most `limit` live notifications, oldest key first. `none` starts at the
/// score 0 and so lists the notifications without a key first; the other kinds start above the
/// score 0 or above the key. The walk goes up the arrival set in chunks of 100 and stops at the
/// first match beyond the limit, which only sets `more`. The gap is true while a live notification
/// without a key exists, when the floor is above the key of the cursor, and, with `since`, when
/// `since` is older than the time-to-live cutoff or not above the trim watermark.
const CATCH_UP_BODY: &str = "
if ARGV[10] == '1' then ensure_epoch() end
local kind = ARGV[5]
local epoch = redis.call('HGET', KEYS[7], 'e')
if kind == 'after' and epoch ~= ARGV[6] then return {0} end
local since = tonumber(ARGV[8])
local limit = tonumber(ARGV[9])
local gap = 0
if kind == 'after' and (tonumber(redis.call('HGET', KEYS[7], 'f')) or 0) > tonumber(ARGV[7]) then gap = 1 end
if since then
  if since < tonumber(ARGV[1]) - tonumber(ARGV[2]) then gap = 1 end
  local mark = tonumber(redis.call('HGET', KEYS[4], 'm'))
  if mark and mark >= since * 2048 then gap = 1 end
end
local seen = 0
while gap == 0 do
  local chunk = redis.call('ZRANGEBYSCORE', KEYS[5], 0, 0, 'LIMIT', seen, 100)
  if #chunk == 0 then break end
  for _, id in ipairs(chunk) do
    local body = redis.call('HGET', KEYS[2], id)
    if body and body ~= '' then gap = 1 end
  end
  seen = seen + 100
end
local low = '0'
if kind == 'origin' then low = '(0' elseif kind == 'after' then low = '(' .. ARGV[7] end
local items = {}
local found = 0
local more = 0
local offset = 0
local finished = false
while not finished do
  local chunk = redis.call('ZRANGEBYSCORE', KEYS[5], low, '+inf', 'WITHSCORES', 'LIMIT', offset, 100)
  for i = 1, #chunk, 2 do
    local id = chunk[i]
    local body = redis.call('HGET', KEYS[2], id)
    local score = redis.call('ZSCORE', KEYS[1], id)
    if not finished and body and body ~= '' and score and (not since or tonumber(score) >= since * 2048) then
      if found == limit then
        more = 1
        finished = true
      else
        found = found + 1
        items[#items + 1] = string.format('%d', tonumber(chunk[i + 1]))
        items[#items + 1] = id
        items[#items + 1] = body
        items[#items + 1] = redis.call('HGET', KEYS[6], id) or ''
        items[#items + 1] = string.format('%d', tonumber(score))
        items[#items + 1] = redis.call('SISMEMBER', KEYS[3], id) == 1 and '1' or '0'
      end
    end
  end
  offset = offset + 100
  if #chunk < 200 then finished = true end
end
local answer = {1, epoch or '', more, gap}
for _, value in ipairs(items) do answer[#answer + 1] = value end
return answer
";

/// Progress record: `KEYS[1]` is the mark, `ARGV[1]` the position and `ARGV[2]` the time to live in
/// milliseconds. It keeps the maximum and renews the expiry; it touches no other key and has no
/// prelude. A position is an integer below 2^53, so it is exact in a double. The answer is the mark.
const PROGRESS_BODY: &str = "
local current = tonumber(redis.call('GET', KEYS[1]))
local position = tonumber(ARGV[1])
if not current or position > current then
  redis.call('SET', KEYS[1], string.format('%d', position), 'PX', ARGV[2])
  return string.format('%d', position)
end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return string.format('%d', current)
";

/// A script: its text and the hash of its text.
struct Program {
    body: String,
    hash: Script,
}

impl Program {
    fn new(body: &str) -> Self {
        Self::bare(&format!("{PRELUDE}{body}"))
    }

    /// A script without the prelude, for the one that touches a single key of its own.
    fn bare(body: &str) -> Self {
        Self {
            hash: Script::new(body),
            body: body.to_owned(),
        }
    }
}

static INGEST: LazyLock<Program> = LazyLock::new(|| Program::new(INGEST_BODY));
static PAGE: LazyLock<Program> = LazyLock::new(|| Program::new(PAGE_BODY));
static DIGEST: LazyLock<Program> = LazyLock::new(|| Program::new(DIGEST_BODY));
static COUNT: LazyLock<Program> = LazyLock::new(|| Program::new(COUNT_BODY));
static MARK: LazyLock<Program> = LazyLock::new(|| Program::new(MARK_BODY));
static MARK_ALL: LazyLock<Program> = LazyLock::new(|| Program::new(MARK_ALL_BODY));
static DELETE: LazyLock<Program> = LazyLock::new(|| Program::new(DELETE_BODY));
static CATCH_UP: LazyLock<Program> = LazyLock::new(|| Program::new(CATCH_UP_BODY));
static PROGRESS: LazyLock<Program> = LazyLock::new(|| Program::bare(PROGRESS_BODY));

/// A call of a script, sent as `EVALSHA`, and as `EVAL` when the node does not know the script.
///
/// Both commands name the keys, so the cluster connection routes them to the node of the owner and to
/// that node only; the `SCRIPT LOAD` of the library would go to every master, and one paused master
/// would then hold up the first call of every script after a restart or a `SCRIPT FLUSH`.
pub struct Eval {
    program: &'static Program,
    keys: Vec<Vec<u8>>,
    args: Vec<Vec<u8>>,
}

impl std::fmt::Debug for Eval {
    /// Names the script only: the keys and the arguments hold owner ids.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Eval")
            .field("script", &self.program.hash.get_hash())
            .finish_non_exhaustive()
    }
}

impl Eval {
    const fn new(program: &'static Program) -> Self {
        Self {
            program,
            keys: Vec::new(),
            args: Vec::new(),
        }
    }

    fn key(&mut self, key: impl redis::ToRedisArgs) -> &mut Self {
        key.write_redis_args(&mut self.keys);
        self
    }

    fn arg(&mut self, arg: impl redis::ToRedisArgs) -> &mut Self {
        arg.write_redis_args(&mut self.args);
        self
    }

    fn command(&self, name: &str, script: &[u8]) -> redis::Cmd {
        let mut command = redis::cmd(name);
        command
            .arg(script)
            .arg(self.keys.len())
            .arg(self.keys.as_slice())
            .arg(self.args.as_slice());
        command
    }

    /// The call by the hash of the script.
    #[must_use]
    pub fn by_hash(&self) -> redis::Cmd {
        self.command("EVALSHA", self.program.hash.get_hash().as_bytes())
    }

    /// The call with the whole script, which also caches it on the node that runs it.
    #[must_use]
    pub fn by_body(&self) -> redis::Cmd {
        self.command("EVAL", self.program.body.as_bytes())
    }
}

/// One notification of an ingest: its id, base score, body and read flag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    /// The id, as the hyphenated text.
    pub id: String,
    /// The time of the event in milliseconds times 2048.
    pub base_score: u64,
    /// The encoded body.
    pub body: Vec<u8>,
    /// Whether the notification is read already.
    pub read: bool,
    /// The arrival key (the Kafka id), 0 when the notification has none.
    pub key: u64,
    /// The `projectId` of the notification, empty when it has none.
    pub project: String,
}

/// The clock and the policy that every script gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    /// Now in Unix milliseconds.
    pub now_ms: u64,
    /// The time to live in milliseconds.
    pub ttl_ms: u64,
    /// The most notifications an owner keeps.
    pub cap: u32,
    /// The epoch the script creates for the owner when it has none.
    pub epoch: Epoch,
}

fn invocation(program: &'static Program, keys: &OwnerKeys, window: Window) -> Eval {
    let mut invocation = Eval::new(program);
    invocation
        .key(&keys.ranking)
        .key(&keys.bodies)
        .key(&keys.unread)
        .key(&keys.watermark)
        .key(&keys.arrival)
        .key(&keys.projects)
        .key(&keys.meta)
        .arg(window.now_ms)
        .arg(window.ttl_ms)
        .arg(window.cap)
        .arg(window.epoch.to_string());
    invocation
}

/// The ingest of `items` into the history of an owner, keeping at most `window.cap`.
#[must_use]
pub fn ingest(keys: &OwnerKeys, window: Window, items: &[Item]) -> Request {
    let mut call = invocation(&INGEST, keys, window);
    for item in items {
        call.arg(&item.id)
            .arg(item.base_score)
            .arg(item.body.as_slice())
            .arg(if item.read { "1" } else { "0" })
            .arg(item.key)
            .arg(&item.project);
    }
    Request::Eval(call)
}

/// A page of at most `limit` live notifications below `before`.
#[must_use]
pub fn page(keys: &OwnerKeys, window: Window, before: Option<i64>, limit: u32) -> Request {
    let mut call = invocation(&PAGE, keys, window);
    call.arg(before.map_or_else(String::new, |score| score.to_string()))
        .arg(limit);
    Request::Eval(call)
}

/// The number of unread live notifications.
#[must_use]
pub fn count(keys: &OwnerKeys, window: Window) -> Request {
    Request::Eval(invocation(&COUNT, keys, window))
}

/// The digest of the owner.
#[must_use]
pub fn digest(keys: &OwnerKeys, window: Window) -> Request {
    Request::Eval(invocation(&DIGEST, keys, window))
}

/// Marks `id` read.
#[must_use]
pub fn mark(keys: &OwnerKeys, window: Window, id: &str) -> Request {
    let mut call = invocation(&MARK, keys, window);
    call.arg(id);
    Request::Eval(call)
}

/// Deletes `id`, leaving a tombstone.
#[must_use]
pub fn delete(keys: &OwnerKeys, window: Window, id: &str) -> Request {
    let mut call = invocation(&DELETE, keys, window);
    call.arg(id);
    Request::Eval(call)
}

/// What a catch-up asks of the owner's arrival set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Query {
    /// Where it starts; `None` starts below every key, notifications without one included.
    pub start: Option<CatchUpStart>,
    /// The earliest event time in Unix milliseconds, when one is asked.
    pub since_ms: Option<u64>,
    /// The most notifications of the page.
    pub limit: u32,
    /// Whether an owner without an epoch gets one.
    pub ensure_epoch: bool,
}

/// The notifications of the arrival set after the start of `query`, oldest key first.
#[must_use]
pub fn catch_up(keys: &OwnerKeys, window: Window, query: Query) -> Request {
    let mut call = invocation(&CATCH_UP, keys, window);
    let (kind, epoch, key) = match query.start {
        None => ("none", String::new(), 0),
        Some(CatchUpStart::Origin) => ("origin", String::new(), 0),
        Some(CatchUpStart::After(cursor)) => ("after", cursor.epoch().to_string(), cursor.key()),
    };
    call.arg(kind)
        .arg(epoch)
        .arg(key)
        .arg(query.since_ms.map_or_else(String::new, |ms| ms.to_string()))
        .arg(query.limit)
        .arg(if query.ensure_epoch { "1" } else { "0" });
    Request::Eval(call)
}

/// Records the position `up_to` in the mark `key`, keeping the highest, with the expiry `ttl_ms`.
#[must_use]
pub fn progress_record(key: &str, up_to: u64, ttl_ms: u64) -> Request {
    let mut call = Eval::new(&PROGRESS);
    call.key(key).arg(up_to).arg(ttl_ms);
    Request::Eval(call)
}

/// Reads the mark `key`, a single-key command.
#[must_use]
pub fn progress_read(key: &str) -> Request {
    let mut command = redis::cmd("GET");
    command.arg(key);
    Request::Command(command)
}

/// Marks everything read: drops the unread set and raises the revision when it held one.
#[must_use]
pub fn mark_all(keys: &OwnerKeys, window: Window) -> Request {
    Request::Eval(invocation(&MARK_ALL, keys, window))
}

/// The liveness probe.
#[must_use]
pub fn ping() -> Request {
    Request::Command(redis::cmd("PING"))
}
