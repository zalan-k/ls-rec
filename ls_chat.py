#!/usr/bin/env python3
"""
ls_chat.py - Convert chat captures to one schema, and merge them.

Formats in:
    irc_capture        ls_common.record_twitch_chat  (JSON array, us offsets)
    twitch_downloader  TwitchDownloaderCLI chatdownload
    ytdlp              yt-dlp live_chat, live and post-hoc

Every message gets `ts` (ms from the source's own zero) and, where the format
carries one, `abs_ms` (epoch ms). Merging is then a subtraction. Inputs are
never modified.

    python ls_chat.py convert FILE [-o OUT] [--stats]
    python ls_chat.py merge YT.json TW.json [-o OUT] [--ref youtube|twitch]
                                            [--zero twitch=2026-03-01T12:02:30]
"""

import argparse
import datetime
import gzip
import json
import os
import re
import statistics
import sys
import urllib.request
from dataclasses import dataclass
from typing import Optional

PROBE_BYTES = 16384
ZERO_SAMPLES = 200

# Renderers that are actual chat events. liveChatViewerEngagementMessageRenderer
# ("Live chat replay is on") heads every post-hoc download and is stamped with
# the DOWNLOAD time, so it must never contribute to a zero.
YT_MESSAGE_RENDERERS = (
    "liveChatTextMessageRenderer",
    "liveChatPaidMessageRenderer",
    "liveChatPaidStickerRenderer",
    "liveChatMembershipItemRenderer",
    "liveChatSponsorshipsGiftPurchaseAnnouncementRenderer",
    "liveChatSponsorshipsGiftRedemptionAnnouncementRenderer",
)

# Derived artifacts, not captures. ls_audit.scan_nas should skip these.
# Anything produced from a capture rather than being one. Old names are kept
# so files already on the NAS stay recognised.
DERIVED_SUFFIXES = (".chat.json", ".posthoc.json", ".live.json", ".merging",
                    ".archive", "merged-chat.json", ".meta.json",
                    # The audit's per-entry aggregate, `NNN_meta.json`. Listed
                    # SEPARATELY from `.meta.json` and without a leading dot,
                    # for the same reason `merged-chat.json` above has none:
                    # the separator is the entry number's underscore, so
                    # `744_meta.json` does not end in `.meta.json` and the
                    # recorder's entry would never match it. Without this line
                    # scan_nas reads the sidecar as a capture.
                    "_meta.json",
                    ".unified.json", ".merged.json", ".timings.json")


def is_derived(filename: str) -> bool:
    low = filename.lower()
    return any(low.endswith(s) for s in DERIVED_SUFFIXES)


# ── schema ────────────────────────────────────────────────────────────────

@dataclass
class Msg:
    type: str                       # chat superchat sub resub gift giftitem
                                    # raid pinned ban notice
    ts: int                         # ms from source zero
    abs_ms: Optional[int] = None    # epoch ms
    id: Optional[str] = None
    author: Optional[dict] = None   # {id, name, color?}
    badges: Optional[list] = None
    text: Optional[str] = None
    deleted: bool = False            # explicitly removed by a mod
    purged: bool = False             # author banned later, history struck
    amount: Optional[float] = None
    currency: Optional[str] = None
    tier: Optional[int] = None
    months: Optional[int] = None
    count: Optional[int] = None
    recipient: Optional[dict] = None
    viewers: Optional[int] = None
    pinned_by: Optional[str] = None
    user: Optional[dict] = None
    duration: Optional[int] = None
    # type='notice' only. `notice` is Twitch's own msg-id and `params` is
    # whatever msg-param-* arrived with it, key prefix stripped. Deliberately
    # untyped: the point of keeping an unrecognised notice is that nobody has
    # to have modelled it first, and a schema that insisted on modelling it
    # would be the same hole in a different shape.
    notice: Optional[str] = None
    params: Optional[dict] = None
    system_message: Optional[str] = None
    # YouTube's own card colours, where the source stated them. Only paid
    # messages and memberships carry these, so they cost nothing on the
    # ordinary line of chat.
    colors: Optional[dict] = None
    # type='giftitem', and type='superchat' where the superchat is a paid
    # STICKER: YouTube's paid item-gifts -- a flower, a bag of ketchup chips,
    # a birthday cake -- which are NOT a gifted membership. That is
    # type='gift', a different transaction with a different renderer, and
    # conflating the two would have the archive announce a subscription for a
    # dog treat.
    #
    # The value is the asset's key and nothing else. Its picture and its
    # description live in the converter's `gifts` registry, for the same
    # reason an emote carries a token rather than a URL.
    #
    # There is no amount here and there never will be: the dump states no
    # price. These are countable, not totalable, and a hardcoded jewel table
    # would be wrong within a year of being written.
    item: Optional[str] = None


_OPTIONAL = ("id", "author", "badges", "text", "amount", "currency", "tier",
             "months", "count", "recipient", "viewers", "pinned_by", "user",
             "duration", "notice", "params", "system_message", "colors",
             "item")


def serialize(m: Msg, origin: str = "") -> dict:
    d = {"origin": origin} if origin else {}
    d["type"] = m.type
    d["ts"] = m.ts
    if m.abs_ms is not None:
        d["abs_ms"] = m.abs_ms
    for k in _OPTIONAL:
        v = getattr(m, k)
        if v is not None and v != "" and v != []:
            d[k] = v
    if m.deleted:
        d["deleted"] = True
    if m.purged:
        d["purged"] = True
    return d


# A merged file's header is `metadata`, and merge() writes it before
# `messages` precisely so that it can be read on its own. 8 MB is a ceiling
# rather than an expectation: the header is kilobytes, and anything past this
# is a file whose shape we no longer recognise.
MERGED_HEAD_BYTES = 8 * 1024 * 1024


def read_header(path: str, max_bytes: int = MERGED_HEAD_BYTES) -> Optional[dict]:
    """A merged file's `metadata`, without reading the messages.

    cmd_merge_chat writes with indent=1, so the array opens on a line of its
    own and everything before it is the header — kilobytes at the front of a
    file that can be hundreds of megabytes. Read to that line, close the object
    by hand, parse.

    Returns None rather than raising, and rather than guessing: every caller
    of this would sooner record a gap than a value it inferred from a file it
    did not recognise.
    """
    try:
        buf, size = [], 0
        # The merged file is written compressed and the archive serves it that
        # way; the plain one is what entries merged before that still have.
        opener = (lambda: gzip.open(path, "rt", encoding="utf-8")) \
            if path.endswith(".gz") else (lambda: open(path, "r", encoding="utf-8"))
        with opener() as f:
            for line in f:
                if line.rstrip("\n") == ' "messages": [':
                    buf.append(' "messages": []}')
                    break
                size += len(line)
                if size > max_bytes:
                    return None
                buf.append(line)
            else:
                return None
        return json.loads("".join(buf))["metadata"]
    except Exception:
        return None


def emote_token(name: str) -> str:
    return f":{name}:"


def parse_tier(v) -> int:
    s = str(v or "").lower()
    if "3" in s or "three" in s:
        return 3
    if "2" in s or "two" in s:
        return 2
    return 1


def parse_amount(text: str) -> tuple[float, str]:
    """'$1,234.56' and '1.234,56 EUR' both parse. Decimal sep is whichever
    of . or , comes last."""
    if not text:
        return 0.0, ""
    m = re.search(r"[\d][\d.,\s\u00a0]*", text)
    if not m:
        return 0.0, text.strip()
    num = m.group().strip().replace(" ", "").replace("\u00a0", "")
    currency = text.replace(m.group(), "").strip()
    if num.rfind(",") > num.rfind("."):
        num = num.replace(".", "").replace(",", ".")
    else:
        num = num.replace(",", "")
    try:
        return float(num), currency
    except ValueError:
        return 0.0, currency


def parse_zero(value, ref: Optional[int] = None) -> int:
    """
    Parse a manually supplied zero into epoch ms. Accepted forms:

        1772366550000           epoch ms
        1772366550              epoch seconds (< 1e12 is read as seconds)
        2026-03-01T12:02:30     ISO 8601, local time unless offset given
        +150 / -8.3             seconds relative to the merge reference
    """
    v = str(value).strip()
    if not v:
        raise ValueError("empty zero value")

    if v[0] in "+-":
        if ref is None:
            raise ValueError(f"relative zero '{v}' needs a reference "
                             f"(not available for a single file)")
        return ref + int(round(float(v) * 1000))

    if re.fullmatch(r"\d+", v):
        n = int(v)
        return n if n >= 10 ** 12 else n * 1000

    try:
        dt = datetime.datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError(f"unparseable zero '{v}' "
                         f"(want epoch, ISO datetime, or +/-seconds)") from None
    return int(dt.timestamp() * 1000)


def parse_zero_args(values: Optional[list]) -> dict:
    """`platform=value` pairs into {platform: raw_value}."""
    out = {}
    for v in values or []:
        if "=" not in v:
            raise ValueError(f"bad --zero '{v}', want platform=value")
        plat, raw = v.split("=", 1)
        plat = plat.strip().lower()
        if plat not in ("youtube", "twitch"):
            raise ValueError(f"unknown platform '{plat}' in --zero")
        out[plat] = raw.strip()
    return out


# ── format detection ──────────────────────────────────────────────────────

IRC, TDC, YTDLP, UNKNOWN = "irc_capture", "twitch_downloader", "ytdlp", "unknown"


def detect_format(path: str) -> str:
    """Bounded probe: YT dumps run to hundreds of MB and TDC writes one
    minified line, so neither json.load nor readline is safe here."""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            probe = f.read(PROBE_BYTES)
    except OSError:
        return UNKNOWN
    head = probe.lstrip()
    if not head:
        return UNKNOWN
    # FileInfo only exists on newer TDC builds, so key off the payload.
    if head[0] == "{" and '"comments"' in probe and (
            '"streamer"' in probe or '"video"' in probe):
        return TDC
    if '"replayChatItemAction"' in probe or '"clickTrackingParams"' in probe:
        return YTDLP
    if '"message_type"' in probe or '"action_type"' in probe:
        return IRC
    return UNKNOWN


def peek_zero(path: str, max_lines: int = 20000) -> tuple[Optional[int], str]:
    """
    Derive a capture's zero from the head of the file, without parsing it all.

    Returns (epoch_ms, source). The source says what the zero *means*:
        yt:timestampUsec      depends on which program wrote the file — a
                              download's `videoOffsetTimeMsec` runs from the
                              video's start and gives the BROADCAST start, a
                              live capture's runs from where yt-dlp attached
                              and gives the RECORD start. This function cannot
                              tell them apart and does not try; see
                              `ls_witness.read_chat_zero`, whose caller
                              decides from the filename.
        tdc:created_at        broadcast start (VOD start)
        irc:tmi_sent_ts       record start (offsets are relative to the recorder)
        irc:time_in_seconds   broadcast start (a chat-downloader VOD pull)
    """
    fmt = detect_format(path)

    if fmt == TDC:
        # created_at sits in the header, ahead of the comments array
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                head = f.read(PROBE_BYTES * 4)
        except OSError:
            return None, "none"
        m = re.search(r'"created_at"\s*:\s*"([^"]+)"', head)
        if m:
            try:
                dt = datetime.datetime.fromisoformat(
                    m.group(1).replace("Z", "+00:00"))
                return int(dt.timestamp() * 1000), "tdc:created_at"
            except ValueError:
                pass
        return None, "none"

    if fmt not in (IRC, YTDLP):
        return None, "none"

    deltas: list[int] = []
    irc_src = "tmi_sent_ts"
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f):
                if i >= max_lines or len(deltas) >= ZERO_SAMPLES:
                    break
                line = line.strip().rstrip(",")
                if not line or line in ("[", "]"):
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if fmt == IRC:
                    a, rel = _irc_abs(obj), _irc_rel(obj)
                    if a is not None and rel is not None:
                        deltas.append(a - rel)
                        irc_src = _irc_zero_src(obj)
                else:
                    ts = YtdlpConverter._ts(obj)
                    # Post-hoc clamps videoOffsetTimeMsec to 0 for everything
                    # before the stream started, so an offset of 0 yields the
                    # message's own send time as the zero -- hours out.
                    if ts == 0:
                        continue
                    for act in (obj.get("replayChatItemAction") or {}).get("actions") or []:
                        item = (act.get("addChatItemAction") or {}).get("item") or {}
                        for key, r in item.items():
                            if key not in YT_MESSAGE_RENDERERS or not isinstance(r, dict):
                                continue
                            if r.get("timestampUsec"):
                                try:
                                    deltas.append(int(r["timestampUsec"]) // 1000 - ts)
                                except (TypeError, ValueError):
                                    pass
    except OSError:
        return None, "none"

    if not deltas:
        return None, "none"
    return (int(statistics.median(deltas)),
            f"irc:{irc_src}" if fmt == IRC else "yt:timestampUsec")


# ── base ──────────────────────────────────────────────────────────────────

class Converter:
    platform = "unknown"
    fmt = UNKNOWN

    def __init__(self):
        self.messages: list[Msg] = []
        # token -> {"id": ..., "url": ...}. `url` only where the id does not
        # determine it; see _emote().
        self.emotes: dict[str, dict] = {}
        # key -> {"title": ..., "url"|"icon"|"set"+"version": ...}; see _badge().
        self.badges: dict[str, dict] = {}
        # key -> {"url": ..., "alt": ...}; see _gift_asset().
        self.gifts: dict[str, dict] = {}
        self.deletions: dict[str, int] = {}
        self.bans: dict[str, int] = {}
        self.zero_ms: Optional[int] = None
        self.zero_src = "none"
        self.skipped = 0
        self.meta: dict = {}

    def convert(self, path: str):
        raise NotImplementedError

    def finalize(self):
        if self.zero_ms is not None:
            for m in self.messages:
                if m.abs_ms is None:
                    m.abs_ms = self.zero_ms + m.ts
        for m in self.messages:
            if m.id and m.id in self.deletions:
                m.deleted = True
            aid = (m.author or {}).get("id")
            # Both platforms strike the author's whole prior history on a ban.
            # Flagged separately from a mod deleting one message; nothing is
            # dropped either way.
            if aid and aid in self.bans and m.ts <= self.bans[aid]:
                m.purged = True
        self.messages.sort(key=lambda m: m.ts)

    def apply_zero(self, zero_ms: int, src: str = "manual"):
        """Set the zero and fill abs_ms wherever the format did not carry one.
        Messages that already have an absolute time keep it."""
        self.zero_ms = zero_ms
        self.zero_src = src
        for m in self.messages:
            if m.abs_ms is None:
                m.abs_ms = zero_ms + m.ts

    def _emote(self, tok: str, eid, url: Optional[str] = None):
        """Note where an emote's picture can be fetched from.

        Merging rather than assigning, because the same token arrives many
        times in one file and not every occurrence carries the same detail: a
        YouTube run without an `image` block would otherwise overwrite a good
        URL with nothing, and the loss would be invisible until a harvest
        months later came up empty.

        Twitch stores no URL on purpose. The id IS the address —
        static-cdn.jtvnw.net/emoticons/v2/<id>/... — so writing it out would be
        the same string in two places, and the one that rots is the copy.
        """
        cur = self.emotes.setdefault(tok, {})
        if eid:
            cur["id"] = str(eid)
        if url and not cur.get("url"):
            cur["url"] = url
        return cur

    def _badge(self, key: str, title: str, **rest):
        """Note a badge, and whatever this source knows about its picture.

        The three platforms know three different things, and none of them
        knows nothing:

          YouTube member badges carry the image URL inline (`url`), which is
            the only place it will ever exist once the raw dump is archived.
          YouTube's built-ins carry an `icon` type instead — MODERATOR, OWNER,
            VERIFIED — because they are the same three pictures on every
            channel and there is nothing to fetch.
          Twitch carries neither. Its badge images come from Helix, keyed by
            set and version, so those are recorded HERE rather than split back
            out of the joined key later — `sub-gifter_1` and `predictions_
            blue-1` do not come apart the same way, and a harvester guessing
            wrong just fetches nothing and says the badge is gone.

        Merged, not assigned, for the same reason _emote() merges.
        """
        cur = self.badges.setdefault(key, {})
        if title and not cur.get("title"):
            cur["title"] = title
        for k, v in rest.items():
            if v and not cur.get(k):
                cur[k] = v
        return cur

    def _gift_asset(self, key: str, url: Optional[str] = None,
                    alt: Optional[str] = None):
        """Note a gift's picture and what it is a picture OF.

        The third registry, and it exists for the same reason as the first
        two: a message that carried the address itself would repeat one string
        eight times in a single stream, and the copy is what rots.

        `alt` comes from the accessibility label, which is the only place the
        dump ever says what the picture shows -- there is no name field. It is
        worth keeping because a gift whose file has gone is still a readable
        row: "sent a gift: Image of a red flower" beats a dead <img>.

        Merged, not assigned, for the reason _emote() merges.
        """
        cur = self.gifts.setdefault(key, {})
        if url and not cur.get("url"):
            cur["url"] = url
        if alt and not cur.get("alt"):
            cur["alt"] = alt
        return cur

    def result(self) -> dict:
        return {
            "metadata": {
                "platform": self.platform,
                "format": self.fmt,
                "zero_ms": self.zero_ms,
                "zero_source": self.zero_src,
                "messages": len(self.messages),
                "skipped_lines": self.skipped,
                **self.meta,
                "emotes": self.emotes,
                "badges": self.badges,
                "gifts": self.gifts,
            },
            "messages": [serialize(m) for m in self.messages],
        }


# ── irc capture (ls_common.record_twitch_chat) ────────────────────────────

# The recorder's own rows are the shape chat-downloader emits, because that is
# what they were modelled on -- but the two do not agree on where the ABSOLUTE
# send time lives, and the merge places messages by nothing else. Three
# spellings are in circulation:
#
#   tmi_sent_ts          the recorder, milliseconds
#   original_timestamp   microseconds, with `timestamp` rebased to an offset
#   timestamp            microseconds, not rebased -- what chat-downloader
#                        writes today, from the VOD comment's createdAt or
#                        from tmi-sent-ts on a live pull
#
# Reading all three is what makes an offline rescue pull merge instead of being
# dropped whole for having no absolute time.

# A relative offset would have to run 31 years to reach this; an absolute one
# has been past it since 2001. Nothing real sits in between, so one constant
# separates the two readings of a field different tools fill differently.
ABS_US_FLOOR = 1_000_000_000_000_000


def _irc_rel(item: dict) -> Optional[int]:
    """
    Offset from the capture's zero in ms, or None where the file states none.

    None is not zero. An unrebased capture HAS no offset, and answering 0 for
    every row would hand _derive_zero the median of the message times and call
    it a record start. A VOD pull is the good case: `time_in_seconds` is the
    real content offset, so its zero comes out as the VOD start.
    """
    secs = item.get("time_in_seconds")
    if secs is not None:
        try:
            return int(float(secs) * 1000)
        except (TypeError, ValueError):
            pass
    try:
        us = int(item["timestamp"])
    except (KeyError, TypeError, ValueError):
        return None
    return None if us >= ABS_US_FLOOR else us // 1000


def _irc_zero_src(item: dict) -> str:
    """What a derived zero MEANS, which differs by where the offset came from:
    a content offset is measured from the broadcast, a recorder offset from
    the moment recording started."""
    return ("time_in_seconds" if item.get("time_in_seconds") is not None
            else "tmi_sent_ts")


def _irc_ts(item: dict) -> int:
    """Recorder writes microseconds; schema is milliseconds."""
    rel = _irc_rel(item)
    return 0 if rel is None else rel


def _irc_abs(item: dict) -> Optional[int]:
    v = item.get("tmi_sent_ts")
    if v is not None:
        try:
            return int(v)
        except (TypeError, ValueError):
            return None
    for key in ("original_timestamp", "timestamp"):
        try:
            us = int(item[key])
        except (KeyError, TypeError, ValueError):
            continue
        if us >= ABS_US_FLOOR:
            return us // 1000
    return None


class IrcConverter(Converter):
    platform, fmt = "twitch", IRC

    def __init__(self):
        super().__init__()
        # None means the capture predates the header, which is the same thing
        # as saying it predates the parser fix — so it saw PRIVMSG and nothing
        # else, and the absence of deletions in it means nothing at all.
        self.recorder = None

    def convert(self, path):
        items = self._load(path)
        for it in items:
            if it.get("message_type") == "_meta":
                self.recorder = it.get("recorder")
                self.meta["recorder"] = self.recorder
                break
        bombs = set()
        for it in items:
            mt = it.get("message_type")
            if mt == "delete_message" and it.get("target_message_id"):
                self.deletions[it["target_message_id"]] = _irc_ts(it)
            elif mt == "ban_user":
                tid = (it.get("author") or {}).get("target_id")
                if tid:
                    self.bans[tid] = _irc_ts(it)
            elif mt == "mystery_subscription_gift":
                o = it.get("origin_id") or it.get("msg_param_community_gift_id")
                if o:
                    bombs.add(o)
        for it in items:
            m = self._one(it, bombs)
            if m:
                self.messages.append(m)
        self._derive_zero(items)

    def _load(self, path) -> list[dict]:
        """Line-based so a capture truncated by a crash still parses."""
        out = []
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip().rstrip(",")
                if not line or line in ("[", "]"):
                    continue
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    self.skipped += 1
        return out

    def _derive_zero(self, items):
        deltas, src = [], "tmi_sent_ts"
        for it in items:
            a, rel = _irc_abs(it), _irc_rel(it)
            # A row with no offset of its own says nothing about the zero.
            if a is None or rel is None:
                continue
            deltas.append(a - rel)
            src = _irc_zero_src(it)
            if len(deltas) >= ZERO_SAMPLES:
                break
        if deltas:
            self.zero_ms = int(statistics.median(deltas))
            self.zero_src = src

    def _author(self, it) -> dict:
        a = it.get("author") or {}
        d = {"id": str(a.get("id", "")),
             "name": a.get("display_name") or a.get("name") or ""}
        # A live row carries the IRC `color` tag at the top level; a VOD
        # comment's commenter carries it nested, under either spelling.
        c = (it.get("colour") or it.get("color")
             or a.get("colour") or a.get("color"))
        if c:
            d["color"] = c
        return d

    def _badges(self, it) -> list:
        out = []
        for b in (it.get("author") or {}).get("badges") or []:
            name, version = b.get("name", ""), str(b.get("version", "1"))
            key = f"{name}_{version}"
            out.append(key)
            self._badge(key, b.get("title") or name, set=name, version=version)
        return out

    def _text(self, text, emotes) -> str:
        """Emote `locations` are byte offsets into the UTF-8 encoding (see
        ls_common._parse_irc_message), so splice on bytes, not codepoints."""
        if not text or not emotes:
            return text or ""
        raw = text.encode("utf-8")
        spans = []
        for e in emotes:
            for loc in e.get("locations") or []:
                m = re.match(r"(\d+)-(\d+)", str(loc))
                if m:
                    spans.append((int(m.group(1)), int(m.group(2)) + 1,
                                  e.get("name", ""), e.get("id", "")))
        for start, end, name, eid in sorted(spans, key=lambda x: -x[0]):
            if start > len(raw):
                continue
            tok = emote_token(name)
            raw = raw[:start] + tok.encode("utf-8") + raw[end:]
            self._emote(tok, eid)
        return raw.decode("utf-8", errors="replace")

    def _one(self, it, bombs) -> Optional[Msg]:
        mt = it.get("message_type")
        base = dict(ts=_irc_ts(it), abs_ms=_irc_abs(it), id=it.get("message_id"))

        if mt == "text_message":
            txt = self._text(it.get("message", ""), it.get("emotes"))
            kw = dict(author=self._author(it), badges=self._badges(it) or None,
                      text=txt)
            bits = it.get("bits") or 0
            if bits:
                return Msg(type="superchat", **base, **kw,
                           amount=float(bits), currency="bits")
            return Msg(type="chat", **base, **kw)

        if mt in ("subscription", "resubscription"):
            txt = self._text(it.get("message") or "", it.get("emotes"))
            return Msg(type="sub" if mt == "subscription" else "resub", **base,
                       author=self._author(it),
                       badges=self._badges(it) or None, text=txt or None,
                       tier=parse_tier(it.get("subscription_type")),
                       months=(it.get("cumulative_months")
                               if mt == "resubscription" else None))

        if mt == "mystery_subscription_gift":
            return Msg(type="gift", **base, author=self._author(it),
                       badges=self._badges(it) or None,
                       tier=parse_tier(it.get("subscription_type")),
                       count=it.get("mass_gift_count", 1))

        if mt == "subscription_gift":
            o = it.get("origin_id") or it.get("msg_param_community_gift_id")
            if o and o in bombs:
                return None                     # rolled up into the bomb
            return Msg(type="gift", **base, author=self._author(it),
                       badges=self._badges(it) or None,
                       tier=parse_tier(it.get("subscription_type")), count=1,
                       recipient={"id": str(it.get("gift_recipient_id", "")),
                                  "name": it.get("gift_recipient_display_name", "")})

        if mt == "raid":
            return Msg(type="raid", **base, author=self._author(it),
                       viewers=it.get("number_of_raiders", 0))

        if mt == "ban_user":
            a = it.get("author") or {}
            if not a.get("target_id"):
                return None
            return Msg(type="ban", **base,
                       user={"id": str(a["target_id"]), "name": a.get("name", "")},
                       duration=it.get("ban_duration"))

        # A notice the recorder did not have a name for. It kept the msg-id and
        # the params rather than dropping the line, and so does this.
        if mt == "notice":
            return Msg(type="notice", **base, author=self._author(it),
                       badges=self._badges(it) or None,
                       text=self._text(it.get("message") or "", it.get("emotes")) or None,
                       notice=it.get("notice"),
                       params=it.get("notice_params") or None,
                       system_message=it.get("system_message"))
        return None


# ── TwitchDownloaderCLI ───────────────────────────────────────────────────

# What a VOD comment's user_notice_params says it was. Twitch's GQL keeps the
# notices that CARRIED A MESSAGE and nothing else — a resub with words survives
# as a comment, a bare sub does not, and no msg-param-* comes with it. So the
# type is recoverable and its detail is not; months, tiers and recipients stay
# unset rather than being guessed.
#
# Anything unrecognised falls through to `chat`, because the body is real text
# whatever the notice was, and dropping it would lose more than mislabelling it.
TDC_NOTICE = {
    "sub": "sub", "resub": "resub",
    "subgift": "gift", "anonsubgift": "gift", "submysterygift": "gift",
    "raid": "raid",
}


class TdcConverter(Converter):
    platform, fmt = "twitch", TDC

    def convert(self, path):
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        video = data.get("video") or {}
        self.meta = {"channel": (data.get("streamer") or {}).get("name", ""),
                     "video_id": str(video.get("id", "")),
                     "title": video.get("title")}
        created = video.get("created_at")
        if created:
            try:
                dt = datetime.datetime.fromisoformat(
                    str(created).replace("Z", "+00:00"))
                self.zero_ms = int(dt.timestamp() * 1000)
                self.zero_src = "video.created_at"
            except ValueError:
                pass
        for c in data.get("comments") or []:
            self.messages.append(self._one(c))

    @staticmethod
    def _created(c) -> Optional[int]:
        """The comment's own absolute time.

        Better than offset + video zero, which is what this used to rely on
        entirely: `created_at` is what Twitch recorded, while the offset is
        measured against a VOD start that can sit seconds away from the
        broadcast's. Merging is a subtraction against absolute times, so the
        one the source actually knows is the one to carry."""
        v = c.get("created_at")
        if not v:
            return None
        try:
            dt = datetime.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        except ValueError:
            return None
        return int(dt.timestamp() * 1000)

    def _one(self, c) -> Msg:
        m = c.get("message") or {}
        cm = c.get("commenter") or {}
        author = {"id": str(cm.get("_id") or cm.get("id") or ""),
                  "name": cm.get("display_name") or cm.get("name") or ""}
        if m.get("user_color"):
            author["color"] = m["user_color"]

        badges = []
        for b in m.get("user_badges") or []:
            bid = b.get("_id") or b.get("id") or ""
            key = f"{bid}_{b.get('version', '1')}"
            badges.append(key)
            # Titled the same way the live recorder titles them, so a stream
            # merged from both sources does not carry two spellings of
            # `subscriber` for the renderer to reconcile.
            self._badge(key, bid.replace("-", " ").replace("_", " ").title(),
                        set=bid, version=str(b.get("version", "1")))

        parts = []
        for fr in m.get("fragments") or []:
            emo, text = fr.get("emoticon"), fr.get("text", "")
            if emo and emo.get("emoticon_id"):
                tok = emote_token(text.strip())
                parts.append(tok)
                self._emote(tok, emo["emoticon_id"])
            else:
                parts.append(text)

        kw = dict(ts=int(float(c.get("content_offset_seconds") or 0) * 1000),
                  abs_ms=self._created(c),
                  id=c.get("_id") or c.get("id"), author=author,
                  badges=badges or None, text="".join(parts))

        # A notice that came with words. TDC spells the key either way
        # depending on build, and Twitch's own field is msg-id.
        notice = m.get("user_notice_params") or {}
        msg_id = notice.get("msg_id") or notice.get("msg-id") or ""
        kind = TDC_NOTICE.get(str(msg_id).lower())
        if kind:
            return Msg(type=kind, **kw)

        bits = m.get("bits_spent") or 0
        if bits:
            return Msg(type="superchat", **kw, amount=float(bits), currency="bits")
        return Msg(type="chat", **kw)


# ── yt-dlp live_chat ──────────────────────────────────────────────────────

# What YouTube calls them, and what the renderer wants to call them. Only the
# keys actually present are kept: a membership card states two backgrounds and
# no author colour, and inventing the missing ones would be the archive
# claiming to know something it was not told.
_YT_COLORS = {
    "headerBackgroundColor": "header_bg",
    "headerTextColor": "header_text",
    "bodyBackgroundColor": "body_bg",
    "bodyTextColor": "body_text",
    "authorNameTextColor": "name",
}


def _yt_colors(r: dict) -> Optional[dict]:
    """The card's colours, as #RRGGBB.

    They arrive as unsigned ARGB integers — 4293271831 is 0xFFE62117, the red
    of a $100 card. The alpha is always opaque on these and is dropped rather
    than carried as a byte nobody reads.
    """
    out = {}
    for key, name in _YT_COLORS.items():
        v = r.get(key)
        if isinstance(v, int) and not isinstance(v, bool):
            out[name] = f"#{v & 0xFFFFFF:06X}"
    return out or None


def _yt_best(items) -> Optional[str]:
    """The largest URL in a list of `{url, width, height}`.

    Largest, because these are 24px and 48px and the archive keeps the file
    once — a picture can be scaled down later and cannot be scaled up. Chosen
    by area rather than by taking the last entry: the order is YouTube's
    convention, not a promise, and a convention is not worth betting two
    hundred entries of emotes and badges on.
    """
    best = max((t for t in items or [] if t.get("url")),
               key=lambda t: (t.get("width") or 0) * (t.get("height") or 0),
               default=None)
    return best.get("url") if best else None


def _yt_thumb(node) -> Optional[str]:
    """The largest URL in one of YouTube's `{thumbnails: [...]}` blocks."""
    return _yt_best(((node or {}).get("thumbnails")) or [])


# Not every gift is a .png. The animated ones — `six_seven.webp`,
# `cat_jammin.webp` — arrive as WebP, and a key that kept the extension would
# file one gift under two spellings and then have the harvester write a WebP
# out as `six_seven.webp.png`, which its own magic-byte check would reject.
_GIFT_EXT = (".png", ".webp", ".gif", ".jpg", ".jpeg")


def _gift_key(url: Optional[str]) -> Optional[str]:
    """A gift's asset name, which is the only stable identity it has.

    `.../gift/assets/one_of_a_kind.png=w320-h320` -> `one_of_a_kind`. The
    dump carries no id and no name for a gift; the filename is it. Kept whole
    where the name is odd (`silver_star_v2_320x320`) because it is an opaque
    key, not something to parse twice.

    The FORMAT is deliberately not recorded beside it: the registry keeps the
    URL, the URL states the extension, and a second copy of that is one more
    thing that can disagree with the first.
    """
    if not url:
        return None
    last = url.rsplit("/", 1)[-1].split("=", 1)[0]
    low = last.lower()
    for ext in _GIFT_EXT:
        if low.endswith(ext):
            return last[:-len(ext)] or None
    return last or None


def _gift_alt(label: Optional[str]) -> Optional[str]:
    """What the gift is a picture of, out of the accessibility label.

    `@someone sent a gift, Image of a red flower` — everything before the
    comma names the SENDER, so a registry keyed by gift cannot keep it: one
    flower would get a separate entry per person who sent one. A YouTube
    handle cannot contain a comma or a space, so the first `, ` is the seam.
    """
    if not label:
        return None
    head, sep, tail = label.partition(", ")
    return (tail if sep else head).strip() or None


def _yt_emote_url(e: dict) -> Optional[str]:
    return _yt_thumb(e.get("image"))


class YtdlpConverter(Converter):
    platform, fmt = "youtube", YTDLP

    def __init__(self):
        super().__init__()
        # `updateOrAddInteractivityWidgetAction` means exactly what it says:
        # one gift can arrive two or three times, at the same offset or
        # seconds apart, as YouTube re-states a widget still on screen. Three
        # rows where one flower was sent, unless they are collapsed here.
        #
        # merge() would also catch them on (platform, id) -- but `convert` is
        # a command in its own right and its output is an artifact, so the
        # count has to be right before it ever reaches a merge.
        self._widgets: set[str] = set()

    def convert(self, path):
        zeros = []
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    self.skipped += 1
                    continue
                ts = self._ts(obj)
                for act in (obj.get("replayChatItemAction") or {}).get("actions") or []:
                    m = self._action(act, ts)
                    if m:
                        self.messages.append(m)
                        # ts == 0 is the post-hoc clamp for pre-stream chat;
                        # abs_ms stays correct, the offset does not.
                        if (m.abs_ms is not None and ts != 0
                                and len(zeros) < ZERO_SAMPLES):
                            zeros.append(m.abs_ms - ts)
        if zeros:
            self.zero_ms = int(statistics.median(zeros))
            self.zero_src = "timestampUsec"

    @staticmethod
    def _ts(obj) -> int:
        raw = obj.get("videoOffsetTimeMsec")
        if raw is None:
            raw = (obj.get("replayChatItemAction") or {}).get("videoOffsetTimeMsec")
        try:
            return int(raw)
        except (TypeError, ValueError):
            return 0

    @staticmethod
    def _abs(r) -> Optional[int]:
        try:
            return int(r["timestampUsec"]) // 1000
        except (KeyError, TypeError, ValueError):
            return None

    def _action(self, act, ts) -> Optional[Msg]:
        if "addChatItemAction" in act:
            item = (act["addChatItemAction"] or {}).get("item") or {}
            for key, fn in (("liveChatTextMessageRenderer", self._chat),
                            ("liveChatPaidMessageRenderer", self._superchat),
                            # Listed in YT_MESSAGE_RENDERERS since the start, so
                            # a sticker has always been trusted to place a zero
                            # — and then had no handler here, so it was never
                            # emitted. Money that the archive counted and did
                            # not keep.
                            ("liveChatPaidStickerRenderer", self._sticker),
                            ("liveChatMembershipItemRenderer", self._member),
                            ("liveChatSponsorshipsGiftPurchaseAnnouncementRenderer",
                             self._gift),
                            ("liveChatSponsorshipsGiftRedemptionAnnouncementRenderer",
                             self._gift_redeem),
                            # ── A viewModel, not a Renderer ────────────────
                            # YouTube is moving these one at a time — the
                            # heart is a viewModel inside a renderer, the
                            # widget gift hides behind an elementRenderer,
                            # and a gift sticker arrives as this. The suffix
                            # is the only thing that changed; it is a gift
                            # message and it is in the chat item stream like
                            # any other. Measured on stream 832: the birthday
                            # cake came through here, through the ticker, and
                            # through nothing else — and this table only knew
                            # names ending in `Renderer`, so it was dropped.
                            ("giftMessageViewModel", self._gift_vm)):
                if key in item:
                    return fn(item[key], ts)
        elif "addBannerToLiveChatCommand" in act:
            return self._banner(act["addBannerToLiveChatCommand"] or {}, ts)
        # Two spellings for one event, the way remove*/mark*AsDeleted below
        # are two spellings for one deletion. A single stream carries both:
        # 17 of one and 4 of the other in the file this was written against,
        # with nothing to tell them apart but the key.
        elif ("updateOrAddInteractivityWidgetAction" in act
                or "addInteractivityWidgetAction" in act):
            key = ("updateOrAddInteractivityWidgetAction"
                   if "updateOrAddInteractivityWidgetAction" in act
                   else "addInteractivityWidgetAction")
            return self._widget((act[key] or {}).get("widgetRenderer") or {}, ts)
        # remove* is the live form, mark*AsDeleted the replay form. A
        # post-hoc download only ever carries the latter, so handling just
        # the live pair meant post-hoc conversions flagged zero deletions.
        elif "removeChatItemAction" in act or "markChatItemAsDeletedAction" in act:
            key = ("removeChatItemAction" if "removeChatItemAction" in act
                   else "markChatItemAsDeletedAction")
            t = (act[key] or {}).get("targetItemId")
            if t:
                self.deletions[t] = ts
        elif ("removeChatItemByAuthorAction" in act
                or "markChatItemsByAuthorAsDeletedAction" in act):
            key = ("removeChatItemByAuthorAction"
                   if "removeChatItemByAuthorAction" in act
                   else "markChatItemsByAuthorAsDeletedAction")
            c = (act[key] or {}).get("externalChannelId")
            if c:
                self.bans[c] = ts
        return None

    @staticmethod
    def _author(r) -> dict:
        n = (r.get("authorName") or {}).get("simpleText") or ""
        return {"id": r.get("authorExternalChannelId", ""),
                "name": n[1:] if n.startswith("@") else n}

    def _badges(self, r) -> list:
        out = []
        for b in r.get("authorBadges") or []:
            br = b.get("liveChatAuthorBadgeRenderer") or {}
            tip = br.get("tooltip") or ""
            if not tip:
                continue
            key = "yt_" + re.sub(r"[^a-z0-9]+", "_", tip.lower()).strip("_")
            out.append(key)
            # A member badge is a picture the channel uploaded and this dump is
            # the only thing that knows its address; a moderator badge is one of
            # three pictures YouTube draws everywhere and has no address at all.
            self._badge(key, tip,
                        url=_yt_thumb(br.get("customThumbnail")),
                        icon=((br.get("icon") or {}).get("iconType") or None))
        return out

    def _runs(self, runs) -> str:
        parts = []
        for r in runs or []:
            if "text" in r:
                parts.append(r["text"])
            elif "emoji" in r:
                e = r["emoji"]
                eid = e.get("emojiId", "")
                if e.get("isCustomEmoji"):
                    sc = e.get("shortcuts") or []
                    tok = emote_token(sc[0].strip(":") if sc else "emoji")
                    parts.append(tok)
                    # The URL is the whole point here. A YouTube emojiId is
                    # `<channelId>/<hash>` and there is no public formula that
                    # turns it into a picture — the address is only ever stated
                    # in the dump, right here, and this is the last moment it
                    # exists before the raws leave for deep storage.
                    self._emote(tok, eid, _yt_emote_url(e))
                else:
                    parts.append(eid)
        return "".join(parts)

    def _chat(self, r, ts) -> Msg:
        return Msg(type="chat", ts=ts, abs_ms=self._abs(r), id=r.get("id"),
                   author=self._author(r), badges=self._badges(r) or None,
                   text=self._runs((r.get("message") or {}).get("runs")))

    def _superchat(self, r, ts) -> Msg:
        amount, currency = parse_amount(
            (r.get("purchaseAmountText") or {}).get("simpleText", ""))
        # NO HEART, and it is not an omission. This used to read
        # `creatorHeartButton` -> `creatorHeartViewModel` -> `heartedHoverText`,
        # which is part of the BUTTON rather than of its state: it is the text
        # to show IF the message is hearted, and YouTube ships it on every paid
        # message whether she pressed it or not. So every superchat in the
        # archive claimed a heart it had no way of knowing about.
        #
        # There is nothing better to read. The viewmodel carries both icons,
        # both labels -- "Heart" and "Remove heart" -- and an
        # `engagementStateKey`, an opaque handle into the client's own
        # engagement store. The state lives behind that key and a chat dump
        # does not contain it. Measured on a real capture: 21 paid messages,
        # 21 with the button, 21 with the hover text, no `isHearted` anywhere.
        #
        # An archive that cannot know whether the heart was given says nothing
        # rather than saying yes every time.
        return Msg(type="superchat", ts=ts, abs_ms=self._abs(r), id=r.get("id"),
                   author=self._author(r), badges=self._badges(r) or None,
                   text=self._runs((r.get("message") or {}).get("runs")) or None,
                   amount=amount, currency=currency,
                   colors=_yt_colors(r))

    def _sticker(self, r, ts) -> Msg:
        """Two different products wearing one renderer.

        THE PAID STICKER states `purchaseAmountText`. It is a superchat whose
        body is a picture instead of words, and it stays one.

        THE GIFT STICKER states `purchaseText` instead — "Sent Happy
        Birthday" — and no money anywhere in the renderer. Measured on a real
        capture, not assumed: no `purchaseAmountText`, no flat colours, only
        a `backgroundGradient`. Filing that as a superchat produced a money
        row with no money in it, which is worse than saying nothing. It is a
        gift, so it gets the row gifts get.

        EITHER WAY THE PICTURE IS NOW KEPT, which it never was. It lives in
        the same `/gift/assets/` directory the widget gifts come from, so
        `_gift_key` reads it and the harvester already knows how to fetch it
        — this adds a caller, not a pipeline.
        """
        url = _yt_best((r.get("sticker") or {}).get("thumbnails") or [])
        # Protocol-relative, like the widget's attribution image.
        if url and url.startswith("//"):
            url = "https:" + url
        key = _gift_key(url)
        #  `["Sent ", "Happy Birthday"]` — the last run names the gift, and
        #  it is a better description than the filename because YouTube
        #  wrote it. No accessibility label is offered on this renderer.
        runs = (r.get("purchaseText") or {}).get("runs") or []
        name = (runs[-1].get("text") or "").strip() if runs else ""
        if key:
            self._gift_asset(key, url=url, alt=name or None)

        base = dict(ts=ts, abs_ms=self._abs(r), id=r.get("id"),
                    author=self._author(r), badges=self._badges(r) or None)
        amount, currency = parse_amount(
            (r.get("purchaseAmountText") or {}).get("simpleText", ""))
        if not amount:
            return Msg(type="giftitem", **base, item=key)
        return Msg(type="superchat", **base, text=None, item=key,
                   amount=amount, currency=currency, colors=_yt_colors(r))

    def _gift_vm(self, g, ts) -> Msg:
        """A gift sticker, in YouTube's newer viewModel spelling.

        The same transaction `_widget` files, with the pieces renamed:
        `giftImage` for the picture, `giftImageA11yLabel` for what it shows
        — in the very format `_gift_alt` already splits — and a plain
        `authorName` with the handle's `@` on it.

        WHAT IT DOES NOT CARRY is a channel id or a `timestampUsec`. Both are
        absent from the viewModel, not missed by this: the id simply is not
        there, and the clock is the line's own offset. `abs_ms` stays None
        rather than being reconstructed, which is the same answer the merge
        already counts under `unplaced_no_abs` — a made-up epoch would place
        the row confidently in the wrong second.
        """
        url = _yt_best(((g.get("giftImage") or {}).get("sources")) or [])
        if url and url.startswith("//"):
            url = "https:" + url
        key = _gift_key(url)
        if key:
            self._gift_asset(key, url=url,
                             alt=_gift_alt(g.get("giftImageA11yLabel")))
        name = ((g.get("authorName") or {}).get("content") or "").strip()
        return Msg(type="giftitem", ts=ts, abs_ms=self._abs(g), id=g.get("id"),
                   author={"id": "", "name": name[1:] if name.startswith("@")
                           else name},
                   item=key)

    def _member(self, r, ts) -> Msg:
        header = r.get("headerPrimaryText") or {}
        kw = dict(ts=ts, abs_ms=self._abs(r), id=r.get("id"),
                  author=self._author(r), badges=self._badges(r) or None, tier=1,
                  # ── THE WORDS, which this dropped for the life of the file ──
                  #
                  # A membership milestone card has a header the viewer did not
                  # write ("Member for 32 months") and a message they did. This
                  # read the header, counted the months out of it, and never
                  # looked at `message` at all -- so every milestone in every
                  # archive is a month count with the comment thrown away.
                  #
                  # Found from the other end: a reader went looking for a
                  # milestone they remembered and the text was nowhere in the
                  # merged file. Two of them, in fact, and both were this.
                  #
                  # `message` is the SAME key `_superchat` reads four methods
                  # up, which is the whole shape of the bug: one paid-message
                  # branch took the words and the other did not, and nothing
                  # compared them. The Twitch side carries text on its resub
                  # too, so this was the only road into the archive that lost
                  # what somebody actually said.
                  text=self._runs((r.get("message") or {}).get("runs")) or None,
                  # A membership card is two greens, and which two is the
                  # renderer's to say rather than ours to hardcode.
                  colors=_yt_colors(r))
        if header:
            text = "".join(x.get("text", "") for x in header.get("runs") or [])
            m = re.search(r"(\d+)", text)
            return Msg(type="resub", **kw, months=int(m.group(1)) if m else 1)
        return Msg(type="sub", **kw)

    def _gift(self, r, ts) -> Msg:
        header = (r.get("header") or {}).get(
            "liveChatSponsorshipsHeaderRenderer") or {}
        name = (header.get("authorName") or {}).get("simpleText") or ""
        primary = "".join(x.get("text", "")
                          for x in (header.get("primaryText") or {}).get("runs") or [])
        m = re.search(r"(\d+)", primary)
        return Msg(type="gift", ts=ts, abs_ms=self._abs(r), id=r.get("id"),
                   author={"id": r.get("authorExternalChannelId", ""),
                           "name": name[1:] if name.startswith("@") else name},
                   tier=1, count=int(m.group(1)) if m else 1)

    def _gift_redeem(self, r, ts) -> Msg:
        """
        The recipient side of a gifted membership. The renderer's author IS
        the recipient; the gifter is only a name inside the message runs, so
        it carries no id. Shaped like Twitch's subscription_gift for
        consistency: author = gifter, recipient = who received it.
        """
        runs = (r.get("message") or {}).get("runs") or []
        gifter = ""
        for run in reversed(runs):
            t = (run.get("text") or "").strip()
            if t and not t.lower().endswith("by") and "gifted" not in t.lower():
                gifter = t.lstrip("@")
                break
        return Msg(type="gift", ts=ts, abs_ms=self._abs(r), id=r.get("id"),
                   author={"id": "", "name": gifter} if gifter else None,
                   badges=self._badges(r) or None, tier=1, count=1,
                   recipient={"id": r.get("authorExternalChannelId", ""),
                              "name": self._author(r)["name"]})

    def _widget(self, renderer, ts) -> Optional[Msg]:
        """A gift — the paid item kind, not the membership kind.

        Everything this needs is stated except the time: there is no
        `timestampUsec` anywhere in a gift widget, so `abs_ms` stays None and
        finalize() fills it from the zero like any other source that cannot
        place itself. Which also means a gift can never CONTRIBUTE to the
        zero, and that is the right way round.

        Returns None for any widget that is not a gift. Polls and whatever
        else YouTube hangs off this action are not chat and are not money.
        """
        wr = renderer.get("interactivityWidgetRenderer") or {}
        content = wr.get("content") or {}
        g = content.get("giftAttributionItemViewModel")
        if not g:
            return None
        wid = g.get("id") or wr.get("id")
        if wid:
            if wid in self._widgets:
                return None
            self._widgets.add(wid)

        # The author's channel id is NOT on the view model; it is down in the
        # element renderer's compatibility block, which is the only part of
        # this shape that speaks the old chat vocabulary.
        compat = (content.get("elementRenderer") or {}).get(
            "compatibilityOptions") or {}
        name = (g.get("authorName") or {}).get("content") or ""

        url = _yt_best(((g.get("attributionImage") or {}).get("sources")) or [])
        # Protocol-relative, alone among YouTube's image URLs in this file.
        if url and url.startswith("//"):
            url = "https:" + url
        key = _gift_key(url)
        if key:
            self._gift_asset(key, url=url, alt=_gift_alt(g.get("giftA11yLabel")))

        return Msg(type="giftitem", ts=ts, abs_ms=self._abs(g), id=wid,
                   author={"id": compat.get("liveChatAuthorExternalChannelId", ""),
                           "name": name[1:] if name.startswith("@") else name},
                   item=key)

    def _banner(self, cmd, ts) -> Optional[Msg]:
        banner = (cmd.get("bannerRenderer") or {}).get("liveChatBannerRenderer") or {}
        header = (banner.get("header") or {}).get("liveChatBannerHeaderRenderer") or {}
        contents = banner.get("contents") or {}

        if (header.get("icon") or {}).get("iconType") != "KEEP":
            redirect = contents.get("liveChatBannerRedirectRenderer")
            if not redirect:
                return None
            raider = ""
            for run in (redirect.get("bannerMessage") or {}).get("runs") or []:
                if run.get("text", "").startswith("@"):
                    raider = run["text"][1:]
                    break
            return Msg(type="raid", ts=ts,
                       author={"id": "", "name": raider} if raider else None)

        pinned_by = ""
        for run in (header.get("text") or {}).get("runs") or []:
            t = run.get("text", "")
            if t.startswith("@"):
                pinned_by = t[1:]
                break
            if "Pinned by" not in t:
                pinned_by = t

        r = contents.get("liveChatTextMessageRenderer")
        if not r:
            return Msg(type="pinned", ts=ts, pinned_by=pinned_by or None)
        return Msg(type="pinned", ts=ts, abs_ms=self._abs(r), id=r.get("id"),
                   author=self._author(r), badges=self._badges(r) or None,
                   text=self._runs((r.get("message") or {}).get("runs")),
                   pinned_by=pinned_by or None)


# ── entry point ───────────────────────────────────────────────────────────

CONVERTERS = {IRC: IrcConverter, TDC: TdcConverter, YTDLP: YtdlpConverter}


def convert_file(path: str, zero_ms: Optional[int] = None) -> Converter:
    fmt = detect_format(path)
    cls = CONVERTERS.get(fmt)
    if cls is None:
        raise ValueError(f"Unrecognised chat format: {os.path.basename(path)}")
    c = cls()
    c.convert(path)
    c.finalize()
    if zero_ms is not None:
        c.apply_zero(zero_ms)
    return c


# ── merge ─────────────────────────────────────────────────────────────────

def _fold(into: dict, src: dict) -> None:
    """Combine two dictionaries of records, keeping whatever is already known.

    dict.update() would let whichever converter happened to run second decide
    everything, and they do not know the same things: one YouTube stream can
    arrive as a live dump and a post-hoc one, and only the live dump reliably
    carries emote and badge images. Losing a URL that way is invisible until a
    harvest months later comes up empty.
    """
    for key, rec in src.items():
        cur = into.setdefault(key, {})
        for k, v in rec.items():
            if v and not cur.get(k):
                cur[k] = v


# How far apart two recordings of one message may be and still be one
# message. tmi-sent-ts and the VOD comment's created_at are the same instant
# recorded by two systems; a couple of seconds covers the disagreement without
# swallowing a person saying the same thing twice, which takes longer than that
# even when they are spamming.
SAME_WORDS_MS = 5000


def _same_words(said: dict, platform: str, m) -> bool:
    """Have we already got this message from the other source?

    Author, words and roughly when — the only three things a live capture and
    a post-hoc download agree about. Messages with no text are exempt: a bare
    sub notice has nothing to compare, and two of them a second apart are two
    people subscribing."""
    if not m.text:
        return False
    key = (platform, ((m.author or {}).get("id") or ""), m.text)
    for prev in said.get(key, ()):
        if abs(prev - m.abs_ms) <= SAME_WORDS_MS:
            return True
    said.setdefault(key, []).append(m.abs_ms)
    return False


# ── third-party emote libraries ───────────────────────────────────────────
#
# 7TV and BTTV are separate services with separate sets, and this channel runs
# both. Their emotes are BARE WORDS -- `ok` in a message IS the picture, which
# is what the extensions do in live chat and therefore what an archive of that
# chat has to reproduce. They cannot live in `emotes`: every key there is
# `:name:` and the reader's scan begins at a colon.
#
# FETCHED AT MERGE AND WRITTEN DOWN, because neither API carries history. Both
# answer with the set as it stands today, and 7TV's per-emote `timestamp` is
# the emote's own creation date rather than the day this channel enabled it --
# hers predate her `linked_at` by eight months. So the only honest record of
# what was live during a stream is the one taken when that stream is merged.

SEVENTV_USER = "https://api.7tv.app/v3/users/twitch/{id}"
BTTV_USER = "https://api.betterttv.net/3/cached/users/twitch/{id}"


def _get_json(url: str, timeout: int = 15):
    req = urllib.request.Request(url, headers={"accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read())
    except Exception:
        return None


def seventv_words(user_id: str) -> dict:
    """7TV's set for a Twitch id. The set rides along in the user response."""
    d = _get_json(SEVENTV_USER.format(id=user_id))
    out: dict[str, dict] = {}
    for e in ((d or {}).get("emote_set") or {}).get("emotes") or []:
        name = str(e.get("name") or "")
        #  `flags & 1` is zero-width: an overlay that is not a word of its own.
        if not name or (e.get("flags") or 0) & 1:
            continue
        out[name] = {"id": str(e.get("id") or ""),
                     "animated": bool((e.get("data") or {}).get("animated"))}
    return out


def bttv_words(user_id: str) -> dict:
    """BTTV's set. `sharedEmotes` are live in the channel too, so both lists."""
    d = _get_json(BTTV_USER.format(id=user_id))
    out: dict[str, dict] = {}
    for e in ((d or {}).get("channelEmotes") or []) + ((d or {}).get("sharedEmotes") or []):
        code = str(e.get("code") or "")
        if not code:
            continue
        out[code] = {"id": str(e.get("id") or ""),
                     "animated": bool(e.get("animated"))}
    return out


def third_party_words(user_id) -> dict:
    """Both libraries, nested by provider, and the codes they disagree about.

    NESTED FOR THE REASON `emotes` IS: the id namespaces differ and each
    provider's CDN path is built differently, so a reader needs the origin to
    resolve one. `clash` is written down rather than settled here -- which
    picture a viewer saw depends on which extension they were running, and a
    merge guessing at that would be inventing the answer rather than keeping
    it. The reader states its own order and this says when it mattered.

    An unreachable API is an empty provider, not a failed merge: the chat is
    the thing being saved and it is complete without this.
    """
    uid = str(user_id or "").strip()
    if not uid:
        return {}
    seven, bttv = seventv_words(uid), bttv_words(uid)
    out: dict = {}
    if seven:
        out["7tv"] = seven
    if bttv:
        out["bttv"] = bttv
    clash = sorted(set(seven) & set(bttv))
    if clash:
        out["clash"] = clash
    return out


def merge(paths: list[str], ref="youtube", zeros: Optional[dict] = None,
          fallback_zeros: Optional[dict] = None,
          words: Optional[dict] = None) -> dict:
    """
    Merge converted sources onto one timeline, tagging each message `origin`.

    `ts` in the output is ms from the reference zero; `abs_ms` is preserved.
    `ref` is a platform name or an epoch-ms int.
    `zeros` maps platform -> a manual zero (see parse_zero), which supplies an
    absolute reference to a capture that has none. Absolute forms are applied
    before the reference is chosen so they can serve as it; relative ones
    (+/-seconds) are applied after, since they are measured against it.

    `fallback_zeros` is the same shape but applies only where the file carried
    no zero of its own, so a caller can offer known values without overriding
    what the capture actually says.

    `words` is the third-party emote libraries as `third_party_words` returns
    them, passed in rather than fetched here so the merge stays something a
    test can run without a network.
    """
    zeros = zeros or {}
    convs = [convert_file(p) for p in paths]

    for plat, val in (fallback_zeros or {}).items():
        # An explicit zero wins outright. Applying the fallback first would
        # fill abs_ms, and apply_zero only fills gaps, so the explicit value
        # would silently fail to move anything.
        if plat in zeros:
            continue
        for c in convs:
            if c.platform == plat and c.zero_ms is None:
                c.apply_zero(parse_zero(val), src="cache")
    by_plat = {}
    for c in convs:
        by_plat.setdefault(c.platform, []).append(c)

    unknown = set(zeros) - set(by_plat)
    if unknown:
        raise ValueError(f"--zero given for {', '.join(sorted(unknown))} "
                         f"but no such source was loaded")

    deferred = {}
    for plat, raw in zeros.items():
        if str(raw).strip()[:1] in "+-":
            deferred[plat] = raw
        else:
            for c in by_plat[plat]:
                c.apply_zero(parse_zero(raw))

    if isinstance(ref, int):
        ref_ms, ref_src = ref, "explicit"
    else:
        ref_ms = next((c.zero_ms for c in convs
                       if c.platform == ref and c.zero_ms), None)
        ref_src = ref
        if ref_ms is None:
            ref_ms = min((c.zero_ms for c in convs if c.zero_ms), default=None)
            ref_src = f"earliest (no {ref} zero)"
    if ref_ms is None:
        raise ValueError("no source has an absolute reference; cannot merge. "
                         "Supply one with --zero PLATFORM=<epoch|ISO>")

    for plat, raw in deferred.items():
        for c in by_plat[plat]:
            c.apply_zero(parse_zero(raw, ref=ref_ms))
    ref = ref_ms

    # Which platforms arrived in more than one FORMAT. Two yt-dlp dumps share
    # YouTube's message ids and dedupe perfectly on them; a live IRC capture and
    # a TwitchDownloader download of the same hour share nothing but the words.
    # So the second, weaker check is armed only where it is needed, and a
    # platform captured one way keeps the old exact behaviour.
    fmts = {}
    for c in convs:
        fmts.setdefault(c.platform, set()).add(c.fmt)
    mixed = {p for p, f in fmts.items() if len(f) > 1}

    out, seen, dupes, unplaced = [], set(), 0, 0
    said = {}                    # (platform, author, text) -> [abs_ms, ...]
    #  WHAT EACH SOURCE ACTUALLY CONTRIBUTED.
    #
    #  Accumulated here, as the messages are appended, because `out` cannot
    #  answer it: a merged record carries its `origin` platform and not the
    #  file it came from. Reading it back off `out` and keying by platform —
    #  which is what this did — gave every source row of a platform the whole
    #  platform's figure, and `media_report` sums those rows because one
    #  platform legitimately contributes two sources: a live dump and a
    #  post-hoc pull of the same broadcast. Entry #778: 1,286 YouTube messages
    #  in a 2,190-message file, reported as 2,572 against Twitch's 904.
    #
    #  WHO GETS CREDIT FOR A SHARED MESSAGE IS THE ORDER `paths` CAME IN —
    #  dedupe keeps the first copy, so a live capture listed before a replay
    #  pull keeps everything they both saw and the pull's figure is what it
    #  added. That is the useful way round, and it is the caller's to choose.
    #
    #  `kept` is always present, so an old file that cannot answer stays
    #  distinguishable from a source that contributed nothing. The span keys
    #  are not: there is no first message to name when nothing was kept.
    mine: list[dict] = [{"kept": 0} for _ in convs]
    for c, got in zip(convs, mine):
        for m in c.messages:
            if m.abs_ms is None:
                unplaced += 1
                continue
            if m.id and (c.platform, m.id) in seen:
                dupes += 1
                continue
            if c.platform in mixed and _same_words(said, c.platform, m):
                dupes += 1
                continue
            if m.id:
                seen.add((c.platform, m.id))
            d = serialize(m, origin=c.platform)
            # Neither of these travels in a merged file.
            #
            # `ts` is abs_ms minus a zero that is sitting in the metadata three
            # lines away, so it is the same number written twice. `id` is a
            # dedupe key that has finished its work by the time it gets here —
            # and being random, it is the one field gzip cannot compress, which
            # made it a fifth of the bytes on the wire for nothing.
            #
            # Between them, 1.19 MB becomes 0.71, and 242 KB gzipped becomes
            # 116. Re-merging from the captures is what recovers either.
            d.pop("ts", None)
            d.pop("id", None)
            out.append(d)
            got["kept"] += 1
            lo, hi = got.get("first_abs_ms"), got.get("last_abs_ms")
            if lo is None or m.abs_ms < lo:
                got["first_abs_ms"] = m.abs_ms
            if hi is None or m.abs_ms > hi:
                got["last_abs_ms"] = m.abs_ms
    out.sort(key=lambda d: d["abs_ms"])

    emotes: dict[str, dict] = {}
    badges: dict[str, dict] = {}
    gifts: dict[str, dict] = {}
    for c in convs:
        # Nested by platform: the ID namespaces differ, so a renderer needs
        # the origin to resolve one. Also fewer bytes than prefixed keys.
        #
        # Per token rather than dict.update(), for the reason _emote() merges:
        # one YouTube stream can arrive as a live dump and a post-hoc one, and
        # only the live dump reliably carries emote images. update() would let
        # whichever converter happened to run second decide, silently.
        _fold(emotes.setdefault(c.platform, {}), c.emotes)
        _fold(badges.setdefault(c.platform, {}), c.badges)
        _fold(gifts.setdefault(c.platform, {}), c.gifts)

    # complete > unknown > none: if any source for a platform could see
    # moderation, that platform's history is as good as its best source.
    rank = {"none": 0, "unknown": 1, "complete": 2}
    moderation = {}
    for c in convs:
        if c.fmt == YTDLP:
            # Both the live and the post-hoc dumps carry
            # markChatItemAsDeletedAction, so YouTube has always had this.
            v = "complete"
        elif c.fmt == TDC:
            # Twitch's VOD comments are comments. A deleted message is simply
            # absent, which is indistinguishable from never having been sent.
            v = "none"
        else:
            v = "complete" if (getattr(c, "recorder", None) or 0) >= 2 else "unknown"
        if rank[v] > rank.get(moderation.get(c.platform, "none"), 0):
            moderation[c.platform] = v
        moderation.setdefault(c.platform, v)

    return {
        "metadata": {
            "merged": True,
            # 1 carried `ts` and `id` per message. 2 does not, and says what it
            # knows about moderation. A reader can tell them apart by this or,
            # failing that, by whether a message has an `id`.
            "version": 2,
            "zero_epoch_ms": ref,
            "zero_source": ref_src,
            # Per platform, because it is a property of how that platform was
            # captured — and the difference between "nothing was deleted" and
            # "this log cannot say" is exactly the kind of claim this archive
            # refuses to fudge elsewhere.
            #
            #   complete  the source records deletions and bans
            #   none      it cannot: a VOD download has no moderation history
            #   unknown   a live Twitch capture from before the recorder could
            #             see CLEARCHAT and CLEARMSG at all
            "moderation": moderation,
            "messages": len(out),
            # When the first and last message landed, so a reader can place the
            # log against a stream — and decide whether to fetch it at all —
            # without opening the array. Absolute, like the messages: the zero
            # is three lines up and subtracting it here would just be the same
            # number written a third way.
            "first_abs_ms": out[0]["abs_ms"] if out else None,
            "last_abs_ms": out[-1]["abs_ms"] if out else None,
            "duplicates_removed": dupes,
            "unplaced_no_abs": unplaced,
            "sources": [{"file": os.path.basename(p), "platform": c.platform,
                         "format": c.fmt, "messages": len(c.messages),
                         "zero_ms": c.zero_ms, "zero_source": c.zero_src,
                         "skipped_lines": c.skipped,
                         #  `messages` above is the converter's own count,
                         #  taken before the merge, so it includes what was
                         #  deduped away and what had no absolute time to be
                         #  placed by. `kept` and the span beside it are this
                         #  file's share of the merge. Entry #775 had YouTube
                         #  covering 1:02 of a 5:50 broadcast and Twitch
                         #  covering all of it, and the archive could only say
                         #  "folded into the merged file" about both.
                         **got}
                        for p, c, got in zip(paths, convs, mine)],
            "emotes": emotes,
            #  Bare words, by provider. Absent when nobody asked for them or
            #  neither API answered -- a reader keys on its presence.
            **({"words": words} if words else {}),
            "badges": badges,
            "gifts": gifts,
        },
        "messages": out,
    }


def main():
    ap = argparse.ArgumentParser(description="Chat capture converter / merger.")
    sub = ap.add_subparsers(dest="cmd", required=True)

    pc = sub.add_parser("convert", help="one capture to the unified schema")
    pc.add_argument("input")
    pc.add_argument("-o", "--output")
    pc.add_argument("--zero", metavar="VALUE",
                    help="define this capture's zero: epoch ms, epoch s, "
                         "or ISO datetime")
    pc.add_argument("--stats", action="store_true", help="report only")

    pm = sub.add_parser("merge", help="several captures onto one timeline")
    pm.add_argument("inputs", nargs="+")
    pm.add_argument("-o", "--output")
    pm.add_argument("--ref", default="youtube",
                    help="reference timeline: youtube | twitch | epoch ms")
    pm.add_argument("--zero", action="append", metavar="PLATFORM=VALUE",
                    help="define a source's zero when the file has none: "
                         "epoch, ISO datetime, or +/-seconds from the "
                         "reference. Repeatable.")
    pm.add_argument("--stats", action="store_true", help="report only")

    args = ap.parse_args()
    paths = [args.input] if args.cmd == "convert" else args.inputs
    for p in paths:
        if not os.path.exists(p):
            sys.exit(f"  Not found: {p}")

    if args.cmd == "merge":
        ref = int(args.ref) if args.ref.lstrip("-").isdigit() else args.ref
        try:
            res = merge(args.inputs, ref=ref, zeros=parse_zero_args(args.zero))
        except (ValueError, json.JSONDecodeError) as e:
            sys.exit(f"  {e}")
        md = res["metadata"]
        for s_ in md["sources"]:
            z = (f"{datetime.datetime.fromtimestamp(s_['zero_ms'] / 1000):%H:%M:%S}"
                 if s_["zero_ms"] else "UNKNOWN")
            print(f"  {s_['platform']:<8} {s_['messages']:>7,}  zero {z} "
                  f"({s_['zero_source']})  {s_['file']}")
        when = datetime.datetime.fromtimestamp(md["zero_epoch_ms"] / 1000)
        print(f"  zero      {when:%Y-%m-%d %H:%M:%S} via {md['zero_source']}")
        print(f"  merged    {md['messages']:,}")
        if md["duplicates_removed"]:
            print(f"  dupes     {md['duplicates_removed']:,}")
        if md["unplaced_no_abs"]:
            print(f"  UNPLACED  {md['unplaced_no_abs']:,} (no absolute time, omitted)")
        if res["messages"]:
            z = md["zero_epoch_ms"]
            lo = res["messages"][0]["abs_ms"] - z
            hi = res["messages"][-1]["abs_ms"] - z
            print(f"  range     {lo / 1000:.0f}s to {hi / 1000:.0f}s")
        for plat, how in sorted(md["moderation"].items()):
            if how != "complete":
                print(f"  MODERATION {plat}: {how}"
                      + ("  (a VOD download has none)" if how == "none"
                         else "  (capture predates the recorder fix)"))
        if args.stats:
            return
        out = args.output or os.path.splitext(args.inputs[0])[0] + ".merged.json"
        with open(out, "w", encoding="utf-8") as f:
            json.dump(res, f, ensure_ascii=False, indent=1)
        print(f"  written   {out}")
        return

    try:
        zero = parse_zero(args.zero) if args.zero else None
        c = convert_file(args.input, zero_ms=zero)
    except (ValueError, json.JSONDecodeError) as e:
        sys.exit(f"  {e}")

    res = c.result()
    md, msgs = res["metadata"], res["messages"]
    counts: dict[str, int] = {}
    for m in msgs:
        counts[m["type"]] = counts.get(m["type"], 0) + 1

    print(f"  format    {md['format']} ({md['platform']})")
    print(f"  messages  {md['messages']:,}"
          + (f"   skipped {md['skipped_lines']}" if md["skipped_lines"] else ""))
    if md["zero_ms"]:
        when = datetime.datetime.fromtimestamp(md["zero_ms"] / 1000)
        print(f"  zero      {when:%Y-%m-%d %H:%M:%S} via {md['zero_source']}")
    else:
        print("  zero      UNKNOWN - no absolute reference in file")
    print(f"  absolute  {sum(1 for m in msgs if 'abs_ms' in m):,}/{len(msgs):,}")
    for k in sorted(counts):
        print(f"    {k:<10} {counts[k]:>7,}")

    if args.stats:
        return
    out = args.output or os.path.splitext(args.input)[0] + ".chat.json"
    with open(out, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(f"  written   {out}")


if __name__ == "__main__":
    main()
