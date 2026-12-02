"""Broker writers for an authorized upstream generation service.

Session IDs identify immutable answer generations, not users or reusable chat IDs.
Serialize ownership across producer replicas before calling this module. The load
generator is separate: its original protocol baseline remains reproducible.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import dataclass

from redis.exceptions import NoScriptError

DONE = b"__done__"
TEXT_PREFIX = b"~j:"
MAX_BATCH = 64
MAX_TOKEN_BYTES = 16 * 1024
MAX_SEQUENCE = 999_999
_ID = re.compile(r"(?:0|[1-9][0-9]{0,14})\Z")
_PREFIX = re.compile(r"[A-Za-z0-9:_-]{1,64}\Z")

# One cluster key. Classic Pub/Sub is only a hint; the adapter also reconciles.
# Explicit Redis stream IDs encode sequence + 1 and are opaque to SSE readers.
# A preflight checks every record, including retries, before appending new ones.
_APPEND = """
local c = redis.call('TIME')
local now = tonumber(c[1]) * 1000 + math.floor(tonumber(c[2]) / 1000)
local created = tonumber(ARGV[2])
local deadline = created + tonumber(ARGV[3])
if created > now + 5000 or now >= deadline then
  return redis.error_reply('SSE_GENERATION_EXPIRED')
end
local tail = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)
local gen = ARGV[2]
local function get(fields, k)
  for i = 1, #fields, 2 do
    if fields[i] == k then return fields[i+1] end
  end
  return nil
end
local last = -1
local finished = false
if #tail > 0 then
  local fields = tail[1][2]
  if get(fields, 'g') ~= gen then return redis.error_reply('SSE_GENERATION_CONFLICT') end
  last = tonumber(get(fields, 's'))
  finished = get(fields, 't') == '__done__'
end
local original_last = last
local results = {}
for i = 4, #ARGV, 3 do
  local seq = tonumber(ARGV[i])
  local id = (seq + 1) .. '-0'
  if seq <= original_last then
    local prior = redis.call('XRANGE', KEYS[1], id, id, 'COUNT', 1)
    if #prior == 0 or get(prior[1][2], 't') ~= ARGV[i+2]
       or get(prior[1][2], 'p') ~= ARGV[i+1] then
      return redis.error_reply('SSE_RETRY_MISMATCH')
    end
  elseif finished or seq ~= last + 1 then
    return redis.error_reply('SSE_SEQUENCE_CONFLICT')
  else
    last = seq
    finished = ARGV[i+2] == '__done__'
  end
  results[#results + 1] = id
end
for i = 4, #ARGV, 3 do
  local seq = tonumber(ARGV[i])
  if seq > original_last then
    redis.call('XADD', KEYS[1], (seq + 1) .. '-0', 's', ARGV[i], 'p', ARGV[i+1],
      't', ARGV[i+2], 'g', gen)
    if seq == 0 then redis.call('PEXPIREAT', KEYS[1], deadline) end
  end
end
if ARGV[1] ~= '' then redis.call('PUBLISH', ARGV[1], '') end
return results
"""
_SHA = hashlib.sha1(_APPEND.encode(), usedforsecurity=False).hexdigest()


@dataclass(frozen=True, slots=True)
class Event:
    sequence: int
    dispatch_ns: int
    text: bytes = b""
    done: bool = False

    def payload(self) -> bytes:
        if type(self.sequence) is not int or not 0 <= self.sequence <= MAX_SEQUENCE:
            raise ValueError("invalid sequence")
        if type(self.dispatch_ns) is not int or not 0 < self.dispatch_ns < 2**63:
            raise ValueError("invalid dispatch timestamp")
        if type(self.text) is not bytes or len(self.text) > MAX_TOKEN_BYTES:
            raise ValueError("invalid token bytes")
        if self.done and self.text:
            raise ValueError("DONE has no text")
        if self.done:
            return DONE
        # The stock SSE envelope is line-framed. A JSON string carries real
        # multiline LLM output losslessly without opening a new SSE frame.
        text = self.text.decode("utf-8", errors="strict")
        return TEXT_PREFIX + json.dumps(text, ensure_ascii=False).encode("utf-8")


def decode_token(payload: bytes) -> str:
    """Decode the text field from a production publisher SSE token frame."""
    if not payload.startswith(TEXT_PREFIX):
        raise ValueError("unsupported production text envelope")
    text = json.loads(payload[len(TEXT_PREFIX):])
    if not isinstance(text, str):
        raise ValueError("text envelope must contain a JSON string")
    return text


def _prepared(sid: str, events: tuple[Event, ...]):
    if not isinstance(sid, str) or not _ID.fullmatch(sid):
        raise ValueError("invalid generation ID")
    if not 1 <= len(events) <= MAX_BATCH:
        raise ValueError("invalid batch size")
    for i, event in enumerate(events):
        if i and (events[i - 1].done or event.sequence != events[i - 1].sequence + 1):
            raise ValueError("batch must be contiguous with DONE last")
    return [(event.sequence, event.dispatch_ns, event.payload()) for event in events]


async def append_valkey(
    client, sid: str, events: tuple[Event, ...], *, created_ms: int,
    retention_ms: int, notify: bool = True, key_prefix: str = "tok:",
    notify_prefix: str = "n:", timeout_s: float = 3,
):
    """Atomically append/notify, with exact retries until a fixed expiry.

    A retry must reuse identical immutable events and the creation timestamp.
    Starting at nonzero on a missing stream fails closed. After expiration, do
    not reuse the ID. A connection timeout is ambiguous, not proof of no append.
    The Redis ACL must allow EVALSHA/EVAL and the script's commands/channels.
    """
    records = _prepared(sid, events)
    if (type(created_ms) is not int or not 0 < created_ms < 10**13
            or type(retention_ms) is not int or not 1000 <= retention_ms <= 7 * 86400_000):
        raise ValueError("invalid generation lifetime")
    if not _PREFIX.fullmatch(key_prefix) or not _PREFIX.fullmatch(notify_prefix):
        raise ValueError("invalid broker prefix")
    if not 0 < timeout_s <= 30:
        raise ValueError("invalid publish timeout")
    args = [key_prefix + sid, notify_prefix + sid if notify else "", created_ms, retention_ms]
    for record in records:
        args.extend(record)
    async with asyncio.timeout(timeout_s):
        try:
            return await client.evalsha(_SHA, 1, *args)
        except NoScriptError:
            return await client.eval(_APPEND, 1, *args)


async def append_jetstream(
    js, sid: str, events: tuple[Event, ...], *, stream: str, timeout_s: float = 3,
):
    """Append in generation order with bounded, broker-window deduplication.

    The caller owns a single ordered producer for each generation and retries
    the same immutable payload within the configured stream duplicate window.
    JetStream deduplicates by ID, not by content. After the window, reconcile
    durable state instead of retrying blindly. Concurrent generations can run
    in parallel under a caller-managed concurrency bound.
    """
    records = _prepared(sid, events)
    if not stream or not 0 < timeout_s <= 30:
        raise ValueError("invalid stream or publish timeout")
    receipts = []
    async with asyncio.timeout(timeout_s):
        for seq, timestamp, payload in records:
            receipt = await js.publish(
                f"tok.{sid}", f"{seq}|{timestamp}|".encode() + payload,
                timeout=timeout_s, stream=stream,
                headers={"Nats-Msg-Id": f"{sid}:{seq}"},
            )
            receipts.append(receipt)
    return receipts
