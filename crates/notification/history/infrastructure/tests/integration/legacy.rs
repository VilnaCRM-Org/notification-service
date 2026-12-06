//! The Lua scripts of the unchanged #17 release (commit 8bdadf6), verbatim, to play the pods of a
//! rolling deploy that still run them: they know the four keys `z`, `b`, `u` and `w` only, so what
//! they store, trim, prune, mark or delete is found by the reconcile of the scripts of this change.
//! Every script is the prelude followed by its body; `ARGV[1..3]` are now, the time to live and the
//! cap, and the body arguments follow.

use redis::Value;

use crate::support::valkey_urls;

const LEGACY_PRELUDE: &str = "
local now = tonumber(ARGV[1])
local floor = (now - tonumber(ARGV[2])) * 2048
if floor < 0 then floor = 0 end
local below = '(' .. string.format('%d', floor)
local cap = tonumber(ARGV[3])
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
for i = 1, #stale, 2 do
  redis.call('HDEL', KEYS[2], stale[i])
  redis.call('SREM', KEYS[3], stale[i])
end
if #stale > 0 then
  redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', below)
  raise(stale)
end
";

const LEGACY_INGEST_BODY: &str = "
local outcomes = {}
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
  for t = 1, #trimmed, 2 do
    redis.call('ZREM', KEYS[1], trimmed[t])
    redis.call('HDEL', KEYS[2], trimmed[t])
    redis.call('SREM', KEYS[3], trimmed[t])
  end
  raise(trimmed)
end
local function store(id, base, body, read)
  local score = place(base)
  if score > base + 2047 then return 2 end
  redis.call('ZADD', KEYS[1], string.format('%d', score), id)
  redis.call('HSET', KEYS[2], id, body)
  if read == '0' then redis.call('SADD', KEYS[3], id) end
  trim()
  return 0
end
for i = 4, #ARGV, 4 do
  local id, base, body, read = ARGV[i], tonumber(ARGV[i + 1]), ARGV[i + 2], ARGV[i + 3]
  local outcome
  if base < floor then
    outcome = 3
  elseif redis.call('ZSCORE', KEYS[1], id) then
    outcome = 1
  elseif refused(id, base) then
    outcome = 2
  else
    outcome = store(id, base, body, read)
  end
  outcomes[#outcomes + 1] = outcome
end
for i, outcome in ipairs(outcomes) do
  if outcome == 0 and not redis.call('ZSCORE', KEYS[1], ARGV[4 * i]) then outcomes[i] = 2 end
end
for k = 1, 4 do redis.call('PEXPIRE', KEYS[k], ARGV[2]) end
return outcomes
";

const LEGACY_COUNT_BODY: &str = "return redis.call('SCARD', KEYS[3])";

const LEGACY_MARK_BODY: &str = "
local body = redis.call('HGET', KEYS[2], ARGV[4])
if not body or body == '' then return 0 end
redis.call('SREM', KEYS[3], ARGV[4])
return 1
";

const LEGACY_DELETE_BODY: &str = "
local body = redis.call('HGET', KEYS[2], ARGV[4])
if not body or body == '' then return 0 end
redis.call('HSET', KEYS[2], ARGV[4], '')
redis.call('SREM', KEYS[3], ARGV[4])
return 1
";

/// Which script of #17 to run.
#[derive(Clone, Copy)]
pub(crate) enum Legacy {
    Ingest,
    Count,
    Mark,
    Delete,
}

impl Legacy {
    fn body(self) -> &'static str {
        match self {
            Self::Ingest => LEGACY_INGEST_BODY,
            Self::Count => LEGACY_COUNT_BODY,
            Self::Mark => LEGACY_MARK_BODY,
            Self::Delete => LEGACY_DELETE_BODY,
        }
    }
}

/// Runs the script of #17 on the four keys of `user` with `now_ms`, the time to live of one day and
/// `cap`, then `args`.
pub(crate) async fn run(
    user: &str,
    script: Legacy,
    now_ms: u64,
    cap: u32,
    args: &[Vec<u8>],
) -> Value {
    let mut connection = redis::cluster::ClusterClient::new(valkey_urls())
        .unwrap()
        .get_async_connection()
        .await
        .unwrap();
    let mut command = redis::cmd("EVAL");
    command
        .arg(format!("{LEGACY_PRELUDE}{}", script.body()))
        .arg(4)
        .arg(format!("nh:{{{user}}}:z"))
        .arg(format!("nh:{{{user}}}:b"))
        .arg(format!("nh:{{{user}}}:u"))
        .arg(format!("nh:{{{user}}}:w"))
        .arg(now_ms)
        .arg(86_400_000_u64)
        .arg(cap);
    for arg in args {
        command.arg(arg.as_slice());
    }
    command.query_async(&mut connection).await.unwrap()
}
