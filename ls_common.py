"""
ls_common - Shared infrastructure for the ls-rec toolset.

Config loading, yt-dlp command building, Twitch Helix API, VOD cache,
Obsidian entry helpers, Twitch IRC chat recorder, and utilities.
"""

import datetime, glob, json, logging, os, re, socket, subprocess, time
import urllib.parse, urllib.request
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
CACHE_PATH = os.path.join(SCRIPT_DIR, ".vod_cache.json")

VIDEO_EXTS = (".mp4", ".mkv", ".webm", ".ts", ".flv", ".mov")


# ═══════════════════════════════════════════════════════════════════════════
#  CONFIG
# ═══════════════════════════════════════════════════════════════════════════

_DEFAULTS: dict[str, Any] = {
    "check_interval":    60,
    "check_interval_youtube": 600,   # from-start recovers the detection gap
    "check_interval_twitch":  60,    # no from-start; every minute matters
    "yt_anon_retry_after": 86400,    # bot flags last ~24h
    "cooldown_duration": 30,
    "dual_stream_cycle": 10,
    "cookies_browser":   "firefox",
    # ── tenma archive ────────────────────────────────────────────────────
    # Both blank disables the whole thing; nothing is posted and no outbox is
    # written. The prefix is where nas_path sits inside TENMA_MEDIA_ROOT.
    "archive_url":          "",
    "archive_token":        "",
    "archive_media_prefix": "raws/",
    # ── clipping (ls-rec dl / mark) ──────────────────────────────────────
    # Clips are cut with `-c copy` from the file already on disk, so the
    # only real cost of being generous is disk. Both of these exist because
    # you notice a funny moment *after* it lands: the lead buys back your
    # reaction time, the stream's own latency, and the keyframe snap that
    # `-c copy` forces (up to one GOP, ~2s on Twitch).
    "clip_lead_s":    60,     # head start before the requested instant
    "clip_length_s":  180,    # default clip length
    "clips_dir":      "",     # blank -> <output>/clips
}

_REQUIRED = (
    "obsidian", "obsidian_vault", "shellcmd_id",
    "nas_path", "output",
    "youtube_handle", "twitch_user",
)


def load_config(path: str | None = None) -> dict[str, Any]:
    """Load config.json, apply defaults, validate required keys."""
    path = path or os.path.join(SCRIPT_DIR, "config.json")
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"config.json not found at {path}. "
            "Copy config.example.json and fill in the values."
        )
    with open(path) as f:
        raw = json.load(f)
    cfg = dict(_DEFAULTS)
    cfg.update(raw)
    missing = [k for k in _REQUIRED if not cfg.get(k)]
    if missing:
        raise ValueError(f"config.json missing required keys: {missing}")
    return cfg


# ═══════════════════════════════════════════════════════════════════════════
#  YT-DLP
# ═══════════════════════════════════════════════════════════════════════════
#
#  Functions that build yt-dlp command lines. The binary path and cookie
#  args are resolved from config so callers never construct their own argv.

def _ytdlp_base(config: dict, cookies: bool = True) -> list[str]:
    venv = config.get("venv")
    binary = os.path.join(venv, "bin", "yt-dlp") if venv else "yt-dlp"
    base = [binary]
    if cookies:
        base += ["--cookies-from-browser", config.get("cookies_browser", "firefox")]
    return base


_log = logging.getLogger("ls-rec")

# ── YouTube anonymous access ──────────────────────────────────────────────
#
# Anonymous is the preferred mode: cookies + --live-from-start is the config
# associated with mid-recording segment breakage. Cookies are a fallback for
# when YouTube bot-checks, time-boxed so it cannot become permanent. State is
# in-memory only -- a restart just costs one probe.

_yt_anon_blocked_until = 0.0


def _is_offline(text: str) -> bool:
    return any(m in (text or "").lower() for m in ("not currently live", "this live event will begin", "premieres in", "is offline"))

def _is_geo(text: str) -> bool:
    """Not here, as opposed to not anywhere.

    A geo-block says "video unavailable" in the same breath as a takedown does,
    and this recorder sits in one country for its whole life — so the two are
    indistinguishable from the outside and only the second sentence separates
    them. Checked first, and its answer is "say nothing", because a video that
    is fine everywhere but here has not died.
    """
    t = (text or "").lower()
    return any(m in t for m in (
        "in your country", "in your location", "from your location",
        "available in your", "not available in",
    ))


def _is_gone(text: str) -> bool:
    """The video is not coming back, as opposed to the probe not working.

    Deliberately narrow. Everything not matched here stays `failed`, because
    the cost of the two mistakes is not symmetric: a takedown noticed a week
    late is a stale badge, and a bot check read as a takedown marks a VOD dead
    that is sitting there perfectly fine. When in doubt, say nothing.
    """
    if _is_geo(text):
        return False
    t = (text or "").lower()
    return any(m in t for m in (
        # YouTube
        "video unavailable", "has been removed", "is private",
        "private video", "account associated with this video has been terminated",
        "removed by the uploader", "no longer available",
        # Twitch
        "does not exist", "unable to find video", "video does not exist",
    ))


def _is_bot_check(text: str) -> bool:
    return any(m in (text or "").lower() for m in ("sign in to confirm", "not a bot", "login_required"))

def _is_youtube(url: str) -> bool:
    return "youtube.com" in url or "youtu.be" in url


def youtube_anon_blocked() -> bool:
    return time.time() < _yt_anon_blocked_until


def _mark_anon_blocked(config: dict, reason: str = ""):
    global _yt_anon_blocked_until
    first = not youtube_anon_blocked()
    retry = int(config.get("yt_anon_retry_after", 86400))
    _yt_anon_blocked_until = time.time() + retry
    if first:
        _log.warning("YouTube bot-checked; using cookies for %.0fh. Expect "
                     "segment restarts until this clears. %s",
                     retry / 3600, (reason or "").strip()[-200:])


def _mark_anon_ok():
    global _yt_anon_blocked_until
    if youtube_anon_blocked():
        _log.info("YouTube anonymous access restored")
    _yt_anon_blocked_until = 0.0


def _probe_once(config: dict, url: str, cookies: bool,
                playlist_items: str | None,
                timeout: int) -> tuple[dict | None, str, bool]:
    """Returns (data, error, blocked). `blocked` means extraction was denied
    rather than merely failing, so the caller should try cookies."""
    cmd = _ytdlp_base(config, cookies=cookies) + ["--dump-json",
                                                  "--ignore-no-formats-error"]
    if playlist_items:
        cmd += ["--playlist-items", playlist_items]
    cmd.append(url)
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return None, "probe timed out", False
    except FileNotFoundError:
        return None, "yt-dlp not found", False
    if r.returncode != 0 or not r.stdout.strip():
        return None, r.stderr or "no output", _is_bot_check(r.stderr)
    try:
        data = json.loads(r.stdout.strip().split("\n", 1)[0])
    except json.JSONDecodeError:
        return None, "unparseable json", False
    # --ignore-no-formats-error exits 0 with a stub when extraction is
    # blocked, making a bot-checked extractor look like an offline channel.
    # Do NOT also require a missing title: on a bot check yt-dlp still
    # recovers one from the page ("falling back to title from initial
    # data"), which let the stub through as a valid "not live" answer.
    # A liveness probe that cannot report liveness is a failure.
    # On a channel /live URL with --playlist-items, yt-dlp suppresses the
    # error entirely: exit 0, empty stderr, and a stub carrying a real title
    # scraped from the page. The missing live_status is the ONLY signal, so
    # it counts as blocked in its own right -- there is no message to match.
    if data.get("live_status") is None and data.get("is_live") is None:
        return None, (r.stderr.strip() or
                      "stub: title but no live_status (extraction denied)"), True
    return data, "", False


def ytdlp_probe(config: dict, url: str, *,
                playlist_items: str | None = None,
                timeout: int = 30, with_reason: bool = False):
    """
    Probe URL for metadata. Twitch always cookied (ad-free); YouTube tries
    anonymous first and only falls back to cookies on a bot check.

    with_reason returns (data, reason) where reason is ok | offline | failed.
    "Offline" is an ANSWER, not a failure: bare None for both leaves a caller
    unable to tell "the stream ended" from "the probe broke", and one that
    guesses "still live" rotates a recording into a finished broadcast.
    """
    def out(data, reason):
        return (data, reason) if with_reason else data

    if not _is_youtube(url):
        data, err, _ = _probe_once(config, url, True, playlist_items, timeout)
        if data is not None:
            return out(data, "ok")
        # Already cookied — there is no better attempt to escalate to, so the
        # wording is as good an answer as this is ever going to get.
        if _is_gone(err):
            return out(None, "gone")
        if _is_offline(err):
            return out(None, "offline")
        _log.warning("Probe failed: %s", err.strip()[-200:])
        return out(None, "failed")

    if not youtube_anon_blocked():
        data, err, blocked = _probe_once(config, url, False,
                                         playlist_items, timeout)
        if data is not None:
            _mark_anon_ok()
            return out(data, "ok")
        if not blocked:
            # An anonymous probe is the one that gets the degraded answer, so
            # "it's gone" is not believed from it — it falls through to the
            # cookied attempt below and that one decides. One extra yt-dlp call,
            # only ever on a video that already looks dead.
            if _is_gone(err):
                pass
            elif _is_offline(err):
                return out(None, "offline")
            else:
                _log.warning("YouTube probe failed: %s", err.strip()[-200:])
                return out(None, "failed")
        else:
            _mark_anon_blocked(config, err)

    data, err, _ = _probe_once(config, url, True, playlist_items, timeout)
    if data is not None:
        return out(data, "ok")
    if _is_gone(err):
        return out(None, "gone")
    if _is_offline(err):
        return out(None, "offline")
    _log.warning("YouTube probe failed with cookies too: %s",
                 err.strip()[-200:])
    return out(None, "failed")


def ytdlp_dump_playlist(config: dict, url: str, playlist_items: str, *,
                        timeout: int = 300) -> list[dict]:
    """Dump multiple playlist entries as parsed dicts."""
    cmd = _ytdlp_base(config) + [
        "--dump-json", "--playlist-items", playlist_items, url,
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except (subprocess.TimeoutExpired, FileNotFoundError):
        return []
    entries = []
    for line in (r.stdout or "").strip().split("\n"):
        if not line.strip():
            continue
        try:
            entries.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return entries

def ytdlp_live_cmd(config: dict, url: str, platform: str, output_template: str,
                   from_start: bool = True) -> list[str]:
    common = [
        "--no-progress",
        "--retry-sleep",      "linear=1:5",
        "--retry-sleep",      "fragment:linear=1:10",
        "--socket-timeout",   "15",
    ]

    if platform == "youtube":
        fmt = "bestvideo[ext=mp4][vcodec^=avc1]+bestaudio[ext=m4a]/bestvideo+bestaudio/best"
        extra = [
            "--format",                fmt,
            "-o",                      output_template,
            "--merge-output-format",   "mp4"
        ]
        if from_start:
            extra = ["--live-from-start"] + extra
    
    else:  # twitch
        fmt = "best"
        extra = [
            "--no-part",
            "--format",                fmt,
            "-o",                      output_template,
            "--concurrent-fragments",  "4",
            "--fragment-retries",      "3",
        ]

    # Twitch: cookies (ad-free). YouTube: anonymous unless bot-checked.
    cookies = (platform != "youtube") or youtube_anon_blocked()
    return _ytdlp_base(config, cookies=cookies) + extra + common + [url]


def ytdlp_vod_cmd(config: dict, url: str, output_template: str) -> list[str]:
    """Build command for post-hoc VOD download."""
    cmd = _ytdlp_base(config) + [
        "--format",
        "bestvideo[ext=mp4][vcodec^=avc1]+bestaudio[ext=m4a]/best[ext=mp4]/best",
        "-o", output_template,
        "--no-part", "--no-mtime",
        "--concurrent-fragments", "16",
    ]
    if "twitch.tv" in url:
        cmd += ["--remux-video", "mp4"]
    cmd.append(url)
    return cmd


def ytdlp_chat_cmd(config: dict, url: str, output_template: str) -> list[str]:
    # Same rule as video; chat stayed cookied while video went anonymous.
    cookies = (not _is_youtube(url)) or youtube_anon_blocked()
    return _ytdlp_base(config, cookies=cookies) + [
        "--skip-download", "--ignore-no-formats-error",
        "--no-progress",
        "--write-subs", "--sub-langs", "live_chat",
        "-o", output_template, url,
    ]

def stream_start_epoch(data: dict) -> int | None:
    for key in ("release_timestamp", "timestamp"):
        v = data.get(key)
        if isinstance(v, (int, float)) and v > 0:
            return int(v)
    return None

# ═══════════════════════════════════════════════════════════════════════════
#  TWITCH HELIX API
# ═══════════════════════════════════════════════════════════════════════════

def twitch_get_token(config: dict) -> str | None:
    cid = config.get("twitch_client_id")
    secret = config.get("twitch_client_secret")
    if not (cid and secret):
        return None
    data = urllib.parse.urlencode({
        "client_id": cid, "client_secret": secret,
        "grant_type": "client_credentials",
    }).encode()
    req = urllib.request.Request(
        "https://id.twitch.tv/oauth2/token", data=data, method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read())["access_token"]
    except Exception:
        return None


# Why the last Helix call came back with nothing. None means it went fine.
#
# This exists because every failure below used to be indistinguishable from
# "she has no VODs": no credentials, no user id and an HTTP error all returned
# an empty list in silence. Downstream, ls-audit read that as "Twitch has not
# published the VOD yet" and quietly kept a broadcast id — so an entry showed a
# watch link that 404s and nothing anywhere said the archive had never
# successfully asked. On the live Pi NOT ONE of 261 Twitch rows carried a
# `stream_id`, which is what a refresh that has never worked looks like.
twitch_last_error: str | None = None


def twitch_list_vods(config: dict, limit: int = 100) -> list[dict]:
    """Fetch recent VODs via Twitch Helix API. Sets `twitch_last_error`."""
    global twitch_last_error
    twitch_last_error = None
    if not (config.get("twitch_client_id") and config.get("twitch_client_secret")):
        twitch_last_error = "twitch_client_id / twitch_client_secret are not set"
        return []
    token = twitch_get_token(config)
    if not token:
        twitch_last_error = ("Twitch refused the client credentials — the id or "
                             "secret is wrong, or has been rotated")
        return []
    user_id = config.get("twitch_user_id")
    if not user_id:
        twitch_last_error = "twitch_user_id is not set, so there is no channel to ask about"
        return []
    headers = {
        "Client-ID": config["twitch_client_id"],
        "Authorization": f"Bearer {token}",
    }
    vods: list[dict] = []
    cursor = None
    fetched = 0
    while fetched < limit:
        batch = min(100, limit - fetched)
        url = (f"https://api.twitch.tv/helix/videos"
               f"?user_id={user_id}&type=archive&first={batch}")
        if cursor:
            url += f"&after={cursor}"
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read())
        except Exception as e:
            # Named, and only when nothing at all came back: a failure on page
            # three of four is a short answer, not a broken one.
            if not vods:
                twitch_last_error = f"Helix did not answer: {e}"
            break
        videos = data.get("data", [])
        if not videos:
            break
        vods.extend(videos)
        fetched += len(videos)
        cursor = data.get("pagination", {}).get("cursor")
        if not cursor:
            break
    return vods


def parse_twitch_duration(dur_str: str | None) -> int | None:
    """Parse Twitch duration string like '3h24m18s' into seconds."""
    if not dur_str:
        return None
    total = 0
    for m in re.finditer(r"(\d+)([hms])", dur_str):
        val, unit = int(m.group(1)), m.group(2)
        total += val * {"h": 3600, "m": 60, "s": 1}[unit]
    return total or None


# ═══════════════════════════════════════════════════════════════════════════
#  VOD CACHE
# ═══════════════════════════════════════════════════════════════════════════
#
#  Flat list of VOD entries, one per video:
#    { id, platform, title, start_time, channel, duration, obsidian_index? }
#
#  Stored on disk as {"vods": [...]}.
#  Migrates transparently from legacy {"youtube": [...], "twitch": [...]}.

def load_cache(path: str | None = None) -> list[dict]:
    path = path or CACHE_PATH
    if not os.path.exists(path):
        return []
    try:
        with open(path) as f:
            raw = json.load(f)
    except (json.JSONDecodeError, IOError):
        return []

    # Current format
    if isinstance(raw, dict) and "vods" in raw:
        return raw["vods"]

    # Legacy: {"youtube": [...], "twitch": [...]} or nested variants
    if isinstance(raw, dict):
        vods: list[dict] = []
        for platform in ("youtube", "twitch"):
            entries = raw.get(platform, [])
            if isinstance(entries, dict):
                entries = entries.get("streams", entries.get("vods", []))
            if isinstance(entries, list):
                for e in entries:
                    if e.get("id"):
                        e.setdefault("platform", platform)
                        vods.append(e)
        return vods

    if isinstance(raw, list):
        return raw
    return []


def save_cache(cache: list[dict], path: str | None = None) -> None:
    """tmp + rename, the same as _write_lines_atomic does for the vault.

    This was a plain truncate-and-write, which is the one shape that can lose
    the whole file: there are about ten call sites, one of them inside the
    audit JOB handler, so a write can land while the recorder is mid-stream and
    nothing anywhere takes a lock. A torn write leaves every VOD this archive
    has ever learned about as half a line of JSON, and load_cache answers an
    unparseable file with `[]` -- silently, by design, because every caller's
    next move is better than a crash. Which means the loss would show up as
    "the audit cannot find any platform start", days later, on every entry.
    Not a lock, and not a claim to be one: two writers still interleave and the
    last one wins. What this removes is the window where NEITHER wins.
    """
    path = path or CACHE_PATH
    tmp = f"{path}.tmp"
    with open(tmp, "w") as f:
        json.dump({"vods": cache}, f, indent=2)
    os.replace(tmp, path)


def upsert_vod(cache: list[dict], vod: dict) -> dict:
    """Insert or update by (id, platform). None values are skipped."""
    vid, plat = vod["id"], vod["platform"]
    for existing in cache:
        if existing["id"] == vid and existing.get("platform") == plat:
            existing.update({k: v for k, v in vod.items() if v is not None})
            return existing
    # Filter on insert too, not just update. Without this a first-write entry
    # keeps its None keys, so `"key" in vod` is a false positive for callers
    # probing whether a value was ever captured.
    vod = {k: v for k, v in vod.items() if v is not None}
    cache.append(vod)
    return vod


def find_vod(cache: list[dict], video_id: str,
             platform: str | None = None) -> dict | None:
    for v in cache:
        if v["id"] == video_id:
            if platform is None or v.get("platform") == platform:
                return v
    return None


def is_broadcast_row(v: dict) -> bool:
    """Is this cache row a live BROADCAST rather than a published video?

    Only Twitch can answer yes. There, the recorder catches the channel live
    and yt-dlp hands it the stream id, so the row it writes is keyed by an id
    that will never be a VOD — the VOD is minted when the broadcast ends and
    carries a different number. On YouTube the live video and the VOD are one
    id and one row, so nothing there is ever a broadcast row.

    This exists because `find_vod` matches on the id alone, which made the
    recorder's own row indistinguishable from a real VOD — and that is the row
    that most needs correcting. It is asked at READ time rather than fixed by
    a migration, so a cache written before the mark existed answers correctly
    without anybody running anything.
    """
    if str(v.get("platform")) != "twitch":
        return False
    if v.get("id_is") == "stream":
        return True
    # Rows written before `id_is` existed, which is every row already in a
    # cache the day this shipped.
    #
    # `record_start_epoch_ms` is the whole test, and it is exact: only the
    # recorder can know when IT started writing, and `refresh_twitch_cache`
    # has never written that key. `url` is the belt to its braces — Helix
    # always sends one — and it matters only if a Helix refresh ever lands on
    # the same id, which it cannot today because a VOD and its broadcast are
    # numbered differently.
    #
    # DURATION IS NOT PART OF THIS, and an earlier version of this function
    # said it was. The recorder fills `duration` in on its own row when the
    # stream ends, so every one of the thirty broadcast rows in the live cache
    # carried one and every one of them answered "not a broadcast" — the fix
    # shipped and changed nothing. Measured against the real file, not
    # reasoned about.
    return bool(v.get("record_start_epoch_ms")) and not v.get("url")


# Where an offline chat pull goes: BESIDE the live capture, never over it.
#
# A live capture and a download of the same VOD are two captures of one video,
# and `scan_nas` returns every capture it finds for a platform precisely so the
# merge can union them. That union is the point: the VOD keeps messages the
# live capture dropped, and the live capture keeps the two things the VOD
# cannot have — messages deleted after being seen, and the record that they
# were. Writing the pull to the canonical name threw one side away, and on
# Twitch it was the irreplaceable side.
#
# The tag sits AFTER the `[id] @ stamp` that scan_nas reads, so the pull counts
# as a capture of the same video, on the same entry, by the same rules. It also
# says on the face of the file that its moderation history is missing, which is
# true and worth being able to see in a folder listing.
def frame_zero(from_start: bool, stream_start: float | None,
               fallback: float) -> tuple[float, int]:
    """The wall time of media t=0 in a file about to be written, and how well
    it is known.

    ONE RULE, TWO CALLERS, and they used to disagree. Under
    `--live-from-start` yt-dlp rebuilds the stream from its beginning, so the
    file OPENS at the broadcast start; otherwise it opens at the live edge,
    which is the moment the process was spawned. The recorder's clip timebase
    worked this out correctly for itself and the packet it sent the archive did
    not -- so `capture.local_start_wall`, which is defined as this number, was
    filled with the spawn time. YouTube is polled every ten minutes, so on
    those entries the column was that far late and every seek computed from it
    landed that far early. 9m29s on a real one.

    The precision moves with the answer. A spawn time is this machine reading
    its own clock, good to the second. A broadcast start rests on the live
    probe AND on yt-dlp opening at the first fragment it can still fetch, so it
    is given five seconds of slack rather than a confidence nobody has.

    `fallback` is used whenever the broadcast start is unknown, including on a
    from-start pull -- in which case the answer is WRONG by the poll interval
    and nothing here can do better. Being wrong and saying "to the second" is
    the one combination worth avoiding, so the precision stays 1 only because
    that is what the fallback itself is worth.
    """
    if from_start and stream_start:
        return float(stream_start), 5
    return float(fallback), 1


OFFLINE_PULL_TAG = " (offline pull)"


def offline_pull_name(safe_title: str) -> str:
    """Filename for an offline chat pull of `safe_title`'s video."""
    return f"{safe_title}{OFFLINE_PULL_TAG}.json"


# ── the timings sidecar ───────────────────────────────────────────────────
#
# Two programs write these and they are not the same kind of object, which is
# the whole reason this lives in one place.
#
#   written_by: recorder   a claim made AT THE TIME by the only party present.
#                          Immutable: it said what it said. The broadcast start
#                          in it is the one number nothing can re-derive later —
#                          the live probe's payload is discarded after the call,
#                          and on Twitch it is gone for good once the stream
#                          ends. This is its local durable copy, which is why it
#                          is written whether or not the archive accepted
#                          anything, and especially when the archive refused.
#
#   written_by: audit      a DERIVATION from files, caches and logs, possibly
#                          years later. Worth nothing as evidence — it is the
#                          audit's own earlier conclusion — and refreshable,
#                          because its inputs move: a chat backfill, a merge, a
#                          corrected id. Reading one back as a witness is
#                          circular; it can only ever agree with last time.
#
# Same filename either way, opposite weight, so the stamp is not decoration.
# `.meta.json` is already in ls_chat.DERIVED_SUFFIXES, so these are invisible
# to scan_nas and to the merge and cannot be mistaken for a capture.

META_VERSION = 1


def meta_name(stem: str) -> str:
    """Sidecar filename for the recording called `stem`."""
    return f"{stem}.meta.json"


def entry_meta_name(index: int) -> str:
    """Sidecar filename for the AUDIT's per-entry aggregate.

    Not `meta_name` of anything, and that is the point. `meta_name` names a
    file after a RECORDING, which is right for the recorder's sidecar — one
    per capture, describing that capture. The audit's document is a different
    shape: one per ENTRY, holding every platform at once.

    It used to borrow a recording's name anyway, picking whichever platform
    came first: a dual stream got the YouTube title on a document describing
    both, sitting beside two capture stems that looked like its siblings and
    were not. Worse, the name was a function of WHAT WAS FOUND — move or
    retitle those files and the next refresh wrote a differently named file
    and orphaned the old one, leaving two aggregates for one entry with
    nothing to say which was current.

    `NNN_meta.json` matches `NNN_merged-chat.json.gz`, the other per-entry
    derivation, and cannot collide with a recorder sidecar: those keep the
    `[id] @ date_time` the filename carries.
    """
    return f"{int(index):03d}_meta.json"


def write_meta(path: str, doc: dict, *, by: str) -> dict:
    """Stamp a sidecar and put it down atomically. Returns what was written.

    tmp-then-rename because this is a durable record of something
    unrepeatable: a half-written sidecar from an interrupted write would be a
    file that parses as nothing and reads as "the recorder never said".
    """
    if by not in ("recorder", "audit"):
        raise ValueError(f"a sidecar is written by the recorder or the audit, not {by!r}")
    stamped = {"meta_version": META_VERSION, "written_by": by,
               "written_at": int(datetime.datetime.now().timestamp()), **doc}
    tmp = f"{path}.part"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(stamped, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    return stamped


def read_meta(path: str) -> dict | None:
    """A sidecar, or None if it is absent or unreadable.

    Unreadable reads as absent on purpose: every caller's next move is to write
    a fresh one, and a file that cannot be parsed is not evidence of anything.
    """
    try:
        with open(path, encoding="utf-8") as f:
            doc = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None
    return doc if isinstance(doc, dict) else None


def meta_is_recorder(doc: dict | None) -> bool:
    """Is this a contemporaneous claim rather than a derivation?

    Absent `written_by` means audit-written: every sidecar that existed before
    this stamp did was written by `cmd_timings`, and guessing the other way
    would promote the whole back catalogue to evidence in one line.
    """
    return bool(doc) and doc.get("written_by") == "recorder"


def find_confirmed_vod(cache: list[dict], video_id: str,
                       platform: str | None = None) -> dict | None:
    """`find_vod`, but a broadcast row does not count as knowing the id.

    The difference matters in exactly one place and it is load-bearing there:
    "do we already know this id, or should we ask Helix" must not be answered
    yes by the row that made the id wrong in the first place.
    """
    v = find_vod(cache, video_id, platform)
    return None if (v is not None and is_broadcast_row(v)) else v


def find_vod_by_date(cache: list[dict], platform: str,
                     target_date: datetime.datetime,
                     window_hours: float = 1,
                     claim_index: int | None = None) -> dict | None:
    window = datetime.timedelta(hours=window_hours)
    best, best_delta = None, None
    for v in cache:
        if v.get("platform") != platform:
            continue
        idx = v.get("obsidian_index")
        if claim_index is not None and idx is not None and idx != claim_index:
            continue
        st = v.get("start_time", "")
        if not st:
            continue
        try:
            vdt = (datetime.datetime.fromisoformat(st.replace("Z", "+00:00"))
                   .replace(tzinfo=None))
        except ValueError:
            continue
        delta = abs(vdt - target_date)
        if delta <= window and (best_delta is None or delta < best_delta):
            best, best_delta = v, delta
    return best


def refresh_youtube_cache(config: dict, cache: list[dict], *,
                          full: bool = False) -> bool:
    """Refresh YouTube VODs in cache via yt-dlp."""
    count = 10 if full else 5
    url = f"https://www.youtube.com/{config['youtube_handle']}/streams"
    entries = ytdlp_dump_playlist(config, url, f"1:{count}")
    if not entries:
        return False
    for data in entries:
        vid = data.get("id")
        if not vid:
            continue
        # Through stream_start_epoch, which prefers `release_timestamp` and
        # falls back to `timestamp`. Reading release_timestamp alone is how a
        # VOD that carries only `timestamp` collapses to midnight of its upload day: the
        # second-precision answer is sitting in the same dict, unread. Entry
        # 379 is the case — `timestamp` present, and nothing used it, so the
        # only surviving witness to its start was the download time baked into
        # its filename, 35 hours after the broadcast.
        #
        # `fromtimestamp` stays LOCAL on purpose. The filename convention is a
        # wall clock in the recorder's own offset, and the archive parses it
        # back as wall time in `tz_offset_min` — `05:47` only resolves to
        # 1760525220 because the two agree. UTC here would shift every name.
        start_ts = stream_start_epoch(data)
        upload_date = data.get("upload_date", "")
        if start_ts:
            start_time = datetime.datetime.fromtimestamp(start_ts).isoformat()
        elif upload_date:
            start_time = datetime.datetime.strptime(upload_date, "%Y%m%d").isoformat()
        else:
            continue
        upsert_vod(cache, {
            "id":         vid,
            "platform":   "youtube",
            "title":      data.get("title", "Unknown"),
            "start_time": start_time,
            "channel":    data.get("channel") or config["youtube_handle"],
            "duration":   data.get("duration"),
            # The field `broadcast_started_at` is actually read from. Without it a VOD
            # the LIVE recorder never saw has no broadcast start at all — ls_rec.py is
            # the only other writer — so the audit falls back to the record start, which
            # is parsed out of the filename. On a backfilled VOD that filename holds the
            # DOWNLOAD time: entry 379 showed 05:47 as its broadcast start, 35 hours
            # after the broadcast, and no amount of correcting the archive would shift
            # it, because this was the thing nothing ever wrote.
            # It is also the YouTube zero that the chat merge falls back to — see
            # _chat_zero_fallbacks — so one missing key moved both the start and the
            # chat axis. None is skipped by upsert_vod, so an absent epoch stays absent
            # rather than being written as a guess.
            "stream_start_epoch_ms": start_ts * 1000 if start_ts else None,
        })
    return True


def refresh_twitch_cache(config: dict, cache: list[dict], *,
                         full: bool = False) -> bool:
    """Refresh Twitch VODs in cache via Helix API."""
    limit = 200 if full else 100
    vods = twitch_list_vods(config, limit=limit)
    if not vods:
        return False
    for v in vods:
        upsert_vod(cache, {
            "id":         v["id"],
            "platform":   "twitch",
            "title":      v["title"],
            "start_time": v["created_at"],
            "channel":    config.get("twitch_user", ""),
            "duration":   parse_twitch_duration(v.get("duration")),
            # The BROADCAST this VOD is a recording of, and the reason the two
            # ids in this codebase kept disagreeing. Twitch has always sent it
            # and we always dropped it.
            #
            # The recorder only ever sees the stream id — it catches the channel
            # live, and the VOD does not exist until the broadcast ends — so
            # this column is the only thing that can say "that broadcast became
            # this video". Helix will not let you QUERY by it (there is no
            # ?stream_id= filter and there never has been), which is exactly why
            # it has to be stored on the way past rather than asked for later.
            #
            # Null on uploads and highlights, which were never a live broadcast.
            # upsert_vod drops None, so those simply have no key.
            "stream_id":  v.get("stream_id"),
            # Twitch's own canonical link, rather than one assembled from
            # guesses about the path. See build_stream_url.
            "url":        v.get("url"),
        })
    return True


# ═══════════════════════════════════════════════════════════════════════════
#  OBSIDIAN HELPERS
# ═══════════════════════════════════════════════════════════════════════════
#
#  Read/write helpers for the Obsidian livestream log file. Used by the
#  recorder (creates new entries) and ls-audit (rebuilds them). All regex
#  surface area lives here so there's one place to touch.

def extract_video_id_from_url(url: str) -> tuple[str | None, str | None]:
    """Extract (video_id, platform) from a YouTube or Twitch URL.

    Three Twitch spellings, because this archive has written all three:
        twitch.tv/videos/123            the canonical one Twitch itself uses
        twitch.tv/tenma/video/123       what build_stream_url used to make
        twitch.tv/tenma/videos/123      what the recorder used to make
    Only the first is written now; the other two still have to PARSE, because
    years of Obsidian entries hold them and those entries are the input.

    The optional `v` handles yt-dlp's VOD ids, which come through as `v123`.
    """
    if not url:
        return None, None
    m = re.search(r"(?:youtube\.com/watch\?v=|youtu\.be/)([a-zA-Z0-9_-]{11})", url)
    if m:
        return m.group(1), "youtube"
    m = re.search(r"twitch\.tv/(?:[^/]+/)?videos?/v?(\d+)", url)
    if m:
        return m.group(1), "twitch"
    return None, None


def build_stream_url(config: dict, platform: str, video_id: str) -> str:
    """The canonical watch URL for a video id.

    Twitch's own form is `twitch.tv/videos/<id>` with no channel segment — it
    is what Helix returns in `url` and what the site redirects everything else
    to. This used to build `twitch.tv/<user>/video/<id>` while the recorder
    built `twitch.tv/<user>/videos/<id>`, and since ls-audit re-derives the URL
    through here on every pass, the two spellings meant every single archive
    push proposed the same cosmetic rewrite forever. One builder, one spelling,
    and the diff goes quiet.

    `config` is unused for Twitch now and kept only because every call site
    passes it; the YouTube branch has never needed it either.
    """
    if platform == "youtube":
        return f"https://www.youtube.com/watch?v={video_id}"
    return f"https://www.twitch.tv/videos/{str(video_id).lstrip('v')}"


def probe_vod_row(config: dict, platform: str, video_id: str) -> dict | None:
    """Ask the PLATFORM about one id, in the cache's own shape. Or None.

    The cache is fed in bulk: `refresh_youtube_cache` reads the last five or
    ten streams off a channel page, `refresh_twitch_cache` takes a Helix page.
    Both are the wrong shape for the question the audit actually asks, which is
    about one id at a time and most often about an id that was never on this
    channel at all \u2014 a guest appearance, a collab, a stream hosted by somebody
    else. Those are never in the cache, however often it is refreshed, so
    `find_vod` returned None and the two checks that depend on a platform
    answer reported "not in the cache" and "assignment cannot be checked".

    That is a BLIND SPOT dressed as a cached miss, and it was worst on exactly
    the entries a person had just made by hand.

    So: one id, one probe, in the shape `find_vod` returns, with the fields
    `is_broadcast_row`, `_platform_findings` and `_assignment_findings` read.
    `start_time` is local wall time like the bulk writers produce it, because
    the archive parses that convention back out of filenames and a UTC string
    here would shift every comparison.

    Returns None for a probe that could not get an answer \u2014 offline, gone,
    failed, all three. The caller must not treat that as "the id is wrong":
    it is the same silence as a cache miss, and it is reported as one.
    """
    if not video_id:
        return None
    url = build_stream_url(config, platform, video_id)
    data, why = ytdlp_probe(config, url, timeout=30, with_reason=True)
    if not data:
        _log.info("probe_vod_row: %s %s -> %s", platform, video_id, why)
        return None
    start_ts = stream_start_epoch(data)
    upload_date = str(data.get("upload_date") or "")
    if start_ts:
        start_time = datetime.datetime.fromtimestamp(start_ts).isoformat()
    elif upload_date:
        try:
            start_time = datetime.datetime.strptime(
                upload_date, "%Y%m%d").isoformat()
        except ValueError:
            start_time = None
    else:
        start_time = None
    row = {
        "id": str(data.get("id") or video_id),
        "platform": platform,
        "title": data.get("title") or "Unknown",
        "start_time": start_time,
        "channel": data.get("channel") or data.get("uploader"),
        "duration": data.get("duration"),
        "stream_start_epoch_ms": start_ts * 1000 if start_ts else None,
        # WHERE THIS CAME FROM, on the row, because a probed row and a bulk
        # row are not equally trustworthy about the same field and a reader
        # with only the row in hand cannot otherwise tell. Nothing branches on
        # it today; it is here so a finding can say "asked Twitch just now".
        "probed_at": int(time.time()),
    }
    # `id_is` only where it can be ANSWERED. A Twitch probe of a broadcast id
    # fails -- there is no video at twitch.tv/videos/<stream id> -- so a row
    # that came back at all is a published video, and saying so is what stops
    # `is_broadcast_row` falling through to its pre-`id_is` heuristic and
    # reading a probed row's missing `record_start_epoch_ms` as a verdict.
    if platform == "twitch":
        row["id_is"] = "video"
    return row


def vod_witness(config: dict, cache: list[dict], platform: str,
                video_id: str) -> tuple[dict | None, str | None]:
    """(row, "cache" | "live" | None) -- what the platform says about this id.

    The cache first, because a sweep over two hundred entries must not be two
    hundred round trips, and then the platform itself for an id the cache has
    never heard of. A live answer is folded into the cache so the rest of the
    run, and the rest of the sweep, asks once.

    The pair this returns is the whole of the arrangement the audit now runs
    on: the cache may say what a platform thinks ABOUT an id, and may no
    longer say WHICH id an entry has. Those were one mechanism and the second
    half of it is what let a renumbered vault note carry one stream's video
    onto another stream's row.
    """
    row = find_vod(cache, video_id, platform)
    if row is not None:
        return row, "cache"
    row = probe_vod_row(config, platform, video_id)
    if row is None:
        return None, None
    return upsert_vod(cache, row), "live"


def find_vod_by_stream_id(cache: list[dict], stream_id: str,
                          platform: str = "twitch") -> dict | None:
    """The VOD a live broadcast turned into, or None.

    The inverse of the recorder's blind spot. It probes the channel while she
    is live, so yt-dlp hands it the STREAM id; the VOD is minted when the
    broadcast ends and carries a different number entirely. This is the only
    join between them, and it only works because refresh_twitch_cache now
    keeps `stream_id`.
    """
    if not stream_id:
        return None
    want = str(stream_id).lstrip("v")
    for v in cache:
        if v.get("platform") != platform:
            continue
        if str(v.get("stream_id") or "").lstrip("v") == want:
            return v
    return None


def twitch_correct_id(cache: list[dict], video_id: str) -> tuple[str, bool]:
    """(video_id, was_a_stream_id).

    Asks the cache rather than guessing from shape. A stream id is longer than
    a VOD id today, and a rule built on that would be a rule that breaks
    silently the year Twitch's counters roll over. "Some VOD claims this
    broadcast" is a fact; "twelve digits" is a coincidence.
    """
    if not video_id:
        return video_id, False
    vod = find_vod_by_stream_id(cache, video_id)
    if vod and vod.get("id") and str(vod["id"]) != str(video_id):
        return str(vod["id"]), True
    return video_id, False


def build_shell_cmd(config: dict, filename: str) -> str:
    """Build an obsidian://shell-commands URI for opening a file in the vault."""
    encoded = urllib.parse.quote(filename, safe="")
    return (f"obsidian://shell-commands/?vault={config['obsidian_vault']}"
            f"&execute={config['shellcmd_id']}&_arg0=raws/{encoded}")


def obsidian_next_index(config: dict) -> int:
    """Get the next available index from the Obsidian log file."""
    path = config["obsidian"]
    if not os.path.exists(path):
        return 1
    try:
        with open(path, "r", encoding="utf-8") as f:
            content = f.read()
        matches = re.findall(r"\*\*(\d{3})\*\*", content)
        return max(int(m) for m in matches) + 1 if matches else 1
    except Exception:
        return 1


def obsidian_create_entry(config: dict, index: int, platform: str,
                          title: str, url: str) -> bool:
    """Create a new entry prepended to the top of the obsidian file."""
    obs_path = config["obsidian"]
    if not os.path.exists(os.path.dirname(obs_path)):
        return False

    now = datetime.datetime.now()
    offset = now.astimezone().utcoffset()
    tz = f"GMT{int(offset.total_seconds() / 3600):+d}" if offset else "GMT+0"
    date_str = now.strftime(f"%Y.%m.%d %H:%M ({tz})")

    yt = f"[📁]() [📄]() [ {title} ]({url})" if platform == "youtube" else ""
    tw = f"[📁]() [📄]() [ {title} ]({url})" if platform == "twitch" else ""

    try:
        try:
            with open(obs_path, "r", encoding="utf-8") as f:
                content = f.read()
        except FileNotFoundError:
            content = ""

        entry = (
            f"- [ ] **{index:03d}** : {date_str}  #stream\n"
            f"\t`YT` {yt}\n"
            f"\t`TW` {tw}\n"
            f"\t- [ ] \n"
            f"---\n"
        )
        with open(obs_path, "w", encoding="utf-8") as f:
            f.write(entry + content)
        return True
    except Exception:
        return False


def obsidian_update_entry(config: dict, index: int, platform: str, *,
                          title: str | None = None,
                          url: str | None = None,
                          stream_title: str | None = None,
                          duration_seconds: float | None = None,
                          video_ext: str = ".mp4") -> bool:
    """Update platform line, file paths, or duration in an existing entry."""
    obs_path = config["obsidian"]
    if not os.path.exists(obs_path):
        return False
    try:
        tag = "YT" if platform == "youtube" else "TW"
        with open(obs_path, "r", encoding="utf-8") as f:
            content = f.read()

        # Update title/url on platform line
        if title and url:
            pattern = rf"(\t`{tag}` )[^\n]*\n"
            replacement = f"\\1[📁]() [📄]() [ {title} ]({url})\n"
            content = re.sub(pattern, replacement, content, count=1)

        # Update file links (📁 video, 📄 chat)
        if stream_title:
            shell_base = (
                f"obsidian://shell-commands/?vault={config['obsidian_vault']}"
                f"&execute={config['shellcmd_id']}&_arg0=raws/"
            )
            encoded = urllib.parse.quote(stream_title, safe="")
            ext = video_ext if video_ext.startswith(".") else f".{video_ext or 'mp4'}"
            pattern = rf"(\t`{tag}` )\[📁\]\(\) \[📄\]\(\)"
            replacement = (
                f"\\1[📁]({shell_base}{encoded}{ext}) "
                f"[📄]({shell_base}{encoded}.json)"
            )
            content = re.sub(pattern, replacement, content, count=1)

        # Update duration (keep the longer value)
        if duration_seconds is not None:
            idx_str = f"{index:03d}"
            h, rem = divmod(int(duration_seconds), 3600)
            m, s = divmod(rem, 60)
            new_dur = f"[{h:02d}:{m:02d}:{s:02d}]"

            existing = re.search(
                rf"\*\*{idx_str}\*\*.*?\[(\d{{2}}):(\d{{2}}):(\d{{2}})\]", content,
            )
            if existing:
                existing_secs = (int(existing.group(1)) * 3600
                                 + int(existing.group(2)) * 60
                                 + int(existing.group(3)))
                if duration_seconds > existing_secs:
                    content = re.sub(
                        rf"(\*\*{idx_str}\*\*.*?)\[\d{{2}}:\d{{2}}:\d{{2}}\]",
                        rf"\1{new_dur}", content, count=1,
                    )
            else:
                content = re.sub(
                    rf"(\*\*{idx_str}\*\*.*?)\s+#stream",
                    rf"\1 {new_dur}  #stream", content, count=1,
                )

        with open(obs_path, "w", encoding="utf-8") as f:
            f.write(content)
        return True
    except Exception:
        return False


def obsidian_parse_entry(config: dict, index: int) -> dict:
    """Minimal parse of entry #index — extracts only what's worth preserving.

    Returns dict with: found, checkbox, date_str, date_obj, tz_str,
    duration_str, yt_id, tw_id, no_yt, no_tw, notes.
    """
    result: dict[str, Any] = {
        "found": False, "checkbox": "[ ]",
        "date_str": None, "date_obj": None, "tz_str": None,
        "duration_str": None,
        "yt_id": None, "tw_id": None,
        "no_yt": False, "no_tw": False,
        "yt_video_x": False, "yt_chat_x": False,
        "tw_video_x": False, "tw_chat_x": False,
        "notes": [],
    }
    obs_path = config["obsidian"]
    if not os.path.exists(obs_path):
        return result

    with open(obs_path, "r", encoding="utf-8") as f:
        lines = f.readlines()

    idx_str = f"{int(index):03d}"
    header_re = re.compile(rf"\*\*{idx_str}\*\*\s*:")
    start = None
    for i, line in enumerate(lines):
        if header_re.search(line):
            start = i
            break
    if start is None:
        return result

    result["found"] = True
    header = lines[start]

    cb = re.search(r"\[([ x])\]", header)
    if cb:
        result["checkbox"] = f"[{cb.group(1)}]"

    dm = re.search(r"(\d{4}\.\d{2}\.\d{2}\s+\d{2}:\d{2})", header)
    if dm:
        result["date_str"] = dm.group(1)
        try:
            result["date_obj"] = datetime.datetime.strptime(
                dm.group(1), "%Y.%m.%d %H:%M",
            )
        except ValueError:
            pass

    tz = re.search(r"(\(GMT[^)]*\))", header)
    if tz:
        result["tz_str"] = tz.group(1)

    dur = re.search(r"\[(\d{2}:\d{2}:\d{2})\]", header)
    if dur:
        result["duration_str"] = dur.group(1)

    i = start + 1
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if stripped == "---" or re.match(r"^-\s*\[.\]\s*\*\*\d+\*\*", line):
            break

        m_tag = re.match(r"^\t`(YT|TW)`\s*(.*)$", line)
        if m_tag:
            pfx  = "yt" if m_tag.group(1) == "YT" else "tw"
            rest = m_tag.group(2).strip()
            if re.fullmatch(r"[×✗✘]", rest):
                result[f"no_{pfx}"] = True
            else:
                if "📁.×" in rest:
                    result[f"{pfx}_video_x"] = True
                if "📄.×" in rest:
                    result[f"{pfx}_chat_x"] = True
                for u in re.findall(r"\]\(([^)]+)\)", rest):
                    vid, plat = extract_video_id_from_url(u)
                    if vid and ((plat == "youtube" and pfx == "yt")
                                or (plat == "twitch" and pfx == "tw")):
                        result[f"{pfx}_id"] = vid
                        break
        else:
            result["notes"].append(line)
        i += 1

    return result

def _write_lines_atomic(path: str, lines: list[str]):
    """tmp + rename. The daemon writes this file from several places and
    Obsidian keeps it open; a torn write loses a whole stream's notes."""
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.writelines(lines)
    os.replace(tmp, path)


def _find_entry_block(lines: list[str], index: int) -> tuple[int, int] | None:
    """(start, end) line indices of entry #index. end is exclusive."""
    header_re = re.compile(rf"\*\*{int(index):03d}\*\*\s*:")
    start = None
    for i, line in enumerate(lines):
        if header_re.search(line):
            start = i
            break
    if start is None:
        return None
    end = start + 1
    while end < len(lines):
        if (lines[end].strip() == "---"
                or re.match(r"^-\s*\[.\]\s*\*\*\d+\*\*", lines[end])):
            break
        end += 1
    return start, end


def obsidian_write_entry(config: dict, index: int,
                         new_lines: list[str]) -> bool:
    """Replace entry #index in the Obsidian file with new_lines."""
    obs_path = config["obsidian"]
    if not os.path.exists(obs_path):
        return False

    with open(obs_path, "r", encoding="utf-8") as f:
        lines = f.readlines()

    block = _find_entry_block(lines, index)
    if block is None:
        return False
    start, end = block

    lines[start:end] = [(l if l.endswith("\n") else l + "\n") for l in new_lines]
    _write_lines_atomic(obs_path, lines)
    return True


_NOTE_LINE_RE = re.compile(r"^\s*-\s*\[[ xX]\]\s*(?P<text>.*?)\s*$")


def obsidian_entry_notes(config: dict, index: int) -> list[str]:
    """Checkbox note texts under entry #index, in file order."""
    obs_path = config["obsidian"]
    if not os.path.exists(obs_path):
        return []
    try:
        with open(obs_path, "r", encoding="utf-8") as f:
            lines = f.readlines()
        block = _find_entry_block(lines, index)
        if block is None:
            return []
        start, end = block
        out = []
        for line in lines[start + 1:end]:
            if re.match(r"^\t`(YT|TW)`", line):
                continue
            m = _NOTE_LINE_RE.match(line)
            if m and m.group("text"):
                out.append(m.group("text"))
        return out
    except Exception:
        return []


def obsidian_replace_note(config: dict, index: int, old: str, new: str) -> bool:
    """Swap one note's text inside entry #index.

    Re-reads the file on every call rather than holding a parsed copy, so a
    worker clearing notes one at a time cannot stomp an edit you made in
    Obsidian between two of them.
    """
    obs_path = config["obsidian"]
    if not os.path.exists(obs_path):
        return False
    try:
        with open(obs_path, "r", encoding="utf-8") as f:
            lines = f.readlines()
        block = _find_entry_block(lines, index)
        if block is None:
            return False
        start, end = block
        for i in range(start + 1, end):
            m = _NOTE_LINE_RE.match(lines[i])
            if m and m.group("text") == old:
                lines[i] = lines[i].replace(old, new, 1)
                _write_lines_atomic(obs_path, lines)
                return True
        return False
    except Exception:
        return False


def obsidian_append_note(config: dict, index: int, text: str) -> bool:
    """Append a checkbox note to entry #index.

    Reuses the blank `- [ ]` the entry template ships with, so the first note
    does not leave an empty checkbox hanging above it.
    """
    obs_path = config["obsidian"]
    if not os.path.exists(obs_path):
        return False
    try:
        with open(obs_path, "r", encoding="utf-8") as f:
            lines = f.readlines()
        block = _find_entry_block(lines, index)
        if block is None:
            return False
        start, end = block
        note = f"\t- [ ] {text}\n"

        for i in range(end - 1, start, -1):
            if re.fullmatch(r"\t-\s*\[ \]\s*", lines[i].rstrip("\n")):
                lines[i] = note
                break
        else:
            lines.insert(end, note)
        _write_lines_atomic(obs_path, lines)
        return True
    except Exception:
        return False


# ═══════════════════════════════════════════════════════════════════════════
#  TWITCH IRC CHAT RECORDER
# ═══════════════════════════════════════════════════════════════════════════
#
#  Connects to Twitch anonymous IRC, parses tagged messages, and writes a
#  JSON array to disk. Runs until stop_event is set or the connection drops.

# Bumped when the recorder's coverage changes, never for a bug fix that does
# not. 1 was PRIVMSG only — everything else was dropped by the parser before
# the command was read. 2 sees USERNOTICE, CLEARCHAT and CLEARMSG.
#  3: the capture reconnects, so a file can carry `_gap` entries. A v2 file
#  that is short is short for an unknown reason; a v3 file that is short says
#  so in the file, which is the whole difference.
CHAT_RECORDER_VERSION = 3

CHAT_RECONNECT_BACKOFF = (1, 2, 4, 8, 15, 30, 60)
#  Twitch PINGs an idle connection about every five minutes. Nothing at all
#  for this long means the socket is dead whatever it claims: a NAT or a load
#  balancer that drops a connection without a FIN leaves a half-open socket
#  that answers every recv with a timeout, for ever, in silence.
CHAT_SILENCE_S = 600


def _twitch_irc_connect(channel: str):
    """A joined, tagged IRC socket. Raises if it cannot get one."""
    sock = socket.socket()
    sock.settimeout(5.0)
    sock.connect(("irc.chat.twitch.tv", 6667))
    sock.send(b"CAP REQ :twitch.tv/tags twitch.tv/commands\r\n")
    sock.send(f"NICK justinfan{int(time.time()) % 99999}\r\n".encode())
    sock.send(f"JOIN #{channel.lower()}\r\n".encode())
    return sock


def _irc_command(line: str) -> str:
    """The command word, whether or not the line carries tags or a prefix."""
    parts = line.split(" ")
    if parts and parts[0].startswith("@"):
        parts = parts[1:]
    if parts and parts[0].startswith(":"):
        parts = parts[1:]
    return parts[0].upper() if parts else ""


def record_twitch_chat(channel: str, stream_start_ms: int, output_path: str,
                       stop_event, logger=None) -> None:
    """Block and record Twitch chat to a JSON file.

    IT RECONNECTS, AND IT USED NOT TO. One `break` on any exception ended the
    capture for good, and the file was still closed properly — so what came
    home was valid JSON, just short, with nothing anywhere saying the socket
    had died an hour in. Twitch drops long-lived anonymous connections as a
    matter of routine and sends `RECONNECT` before maintenance; neither was
    survivable.

    THE TWO SILENT DEATHS ARE THE POINT. `recv` on a closed socket returns
    b"" and does NOT raise, so the old loop spun on an empty buffer for ever,
    at full tilt, recording nothing. A half-open socket — dropped with no FIN
    — answers every recv with a timeout instead, which the old loop treated
    as "nothing to read" and also rode out for ever. Neither produced a log
    line, which is why the recorder log of a cut-off capture looks perfect.

    A GAP IS WRITTEN WHERE IT HAPPENED. `_gap` carries how long was missed,
    so a short chat can be told from a quiet one by anything that reads the
    file. Readers skip an unrecognised `message_type` the way they skip
    `_meta`.
    """
    attempt = 0
    with open(output_path, "w", encoding="utf-8") as f:
        f.write("[\n")
        # A header line, so a reader can tell what this capture was ABLE
        # to see. Every capture written before this existed is missing all
        # of its USERNOTICE and CLEARCHAT/CLEARMSG traffic, and nothing in
        # the file says so — an archive that cannot tell "nothing was
        # deleted" from "this recorder could not see deletions" will state
        # the first when it means the second.
        #
        # Shaped as a message with a type nothing handles, so every older
        # reader skips it exactly the way it skips a PING.
        json.dump({"message_type": "_meta", "recorder": CHAT_RECORDER_VERSION,
                   "channel": channel.lower(),
                   "started_ms": int(stream_start_ms)}, f)
        f.write(",\n")
        first = True
        reconnects = 0
        down_since = None

        while not stop_event.is_set():
            sock = None
            try:
                sock = _twitch_irc_connect(channel)
            except Exception as e:                      # noqa: BLE001
                if logger:
                    logger.warning(f"Twitch IRC connect failed for #{channel}: {e}")
                if not _chat_wait(stop_event, CHAT_RECONNECT_BACKOFF[
                        min(attempt, len(CHAT_RECONNECT_BACKOFF) - 1)]):
                    break
                attempt += 1
                continue

            if logger:
                logger.info(f"{'Rec' if reconnects else 'C'}onnected to Twitch"
                            f" IRC for #{channel}"
                            + (f" (reconnect {reconnects})" if reconnects else ""))
            #  A CONNECTION THAT STAYS UP IS WHAT RESETS THE BACKOFF, not one
            #  that is merely made: a socket that is accepted and dropped a
            #  second later would otherwise reconnect in a tight loop for ever.
            attempt = 0
            if down_since is not None:
                lost = int(time.time() * 1000) - down_since
                now_ms = int(time.time() * 1000)
                if not first:
                    f.write(",\n")
                json.dump({"message_type": "_gap",
                           "ts": int((now_ms - stream_start_ms) * 1000),
                           "abs_ms": now_ms, "lost_ms": lost,
                           "reconnects": reconnects,
                           "reason": "the connection to Twitch chat dropped"}, f)
                first = False
                f.flush()
                if logger:
                    logger.warning(
                        f"Twitch chat was down {lost / 1000:.0f}s for #{channel};"
                        f" the gap is written into the capture")
                down_since = None

            why, first = _twitch_irc_pump(sock, f, first, stop_event,
                                          stream_start_ms)
            try:
                sock.close()
            except Exception:
                pass
            if stop_event.is_set():
                break
            #  Only now is it down: the pump returned because the connection
            #  ended, and the clock on the gap starts there rather than at the
            #  last message, which may have been an hour before in a quiet chat.
            down_since = int(time.time() * 1000)
            reconnects += 1
            if logger:
                logger.warning(f"Twitch IRC for #{channel} ended ({why});"
                               f" reconnecting ({reconnects})")
            if not _chat_wait(stop_event, CHAT_RECONNECT_BACKOFF[0]):
                break

        f.write("\n]")
    if logger:
        logger.info(f"Chat recording finished: {os.path.basename(output_path)}"
                    + (f" ({reconnects} reconnect"
                       f"{'' if reconnects == 1 else 's'})" if reconnects else ""))


def _chat_wait(stop_event, seconds: float) -> bool:
    """Sleep, but answer a stop inside a second. False means stop."""
    end = time.time() + seconds
    while time.time() < end:
        if stop_event.is_set():
            return False
        time.sleep(min(1.0, end - time.time()))
    return not stop_event.is_set()


def _twitch_irc_pump(sock, f, first: bool, stop_event, stream_start_ms: int):
    """Read until the connection ends. Returns `(why, first)`.

    Everything that ends a connection is a RETURN, never a break out of the
    function that owns the file: the caller reconnects and goes on writing
    into the same array.
    """
    buf = ""
    last_rx = time.time()
    while not stop_event.is_set():
        try:
            chunk = sock.recv(4096)
        except socket.timeout:
            #  SILENCE IS NOT HEALTH. Twitch PINGs an idle connection; nothing
            #  at all for ten minutes is a socket that was dropped without a
            #  FIN, which answers every recv this way for ever.
            if time.time() - last_rx > CHAT_SILENCE_S:
                return "silent for ten minutes", first
            continue
        except Exception as e:                          # noqa: BLE001
            return f"recv error: {e}", first
        #  b"" IS A CLOSED CONNECTION AND NOT AN EMPTY READ. It does not
        #  raise, so the old loop added it to the buffer and went round again,
        #  for ever, at full tilt.
        if not chunk:
            return "the other end closed it", first
        last_rx = time.time()
        buf += chunk.decode("utf-8", errors="replace")
        while "\r\n" in buf:
            line, buf = buf.split("\r\n", 1)
            cmd = _irc_command(line)
            if cmd == "PING":
                try:
                    sock.send(b"PONG :tmi.twitch.tv\r\n")
                except Exception as e:                  # noqa: BLE001
                    return f"could not answer a PING: {e}", first
                continue
            #  TWITCH ASKS FOR THIS before it takes a server out, and the old
            #  loop dropped it on the floor: it is not a PING and the message
            #  regex wants tags, so it matched nothing and the close that
            #  followed arrived as one of the two silences above.
            if cmd == "RECONNECT":
                return "Twitch asked us to reconnect", first
            msg = _parse_irc_message(line, stream_start_ms)
            if msg:
                if not first:
                    f.write(",\n")
                json.dump(msg, f, ensure_ascii=False)
                first = False
    return "stopped", first


# One line off the wire. The prefix is OPTIONAL, and that is the whole point:
#
#     @tags :nick!nick@nick.tmi.twitch.tv PRIVMSG #chan :hello
#     @tags :tmi.twitch.tv USERNOTICE #chan :thanks for 6 months
#     @tags :tmi.twitch.tv CLEARMSG #chan :the deleted text
#     @tags :tmi.twitch.tv CLEARCHAT #chan :someone
#
# Only PRIVMSG carries `nick!user@host`. The previous pattern required it, so
# every USERNOTICE and both CLEAR* commands failed to match and were dropped
# here — which is why the sub, resub, gift, raid, ban and delete handlers
# below have never been reached. The channel is optional too: a chat-wide
# CLEARCHAT and a bare NOTICE both arrive without one.
_IRC_LINE = re.compile(
    r"@(?P<tags>[^ ]+) "
    r":(?:(?P<user>[^! ]+)![^ ]+|[^ ]+) "
    r"(?P<cmd>[A-Z]+)"
    r"(?: #(?P<chan>[^ ]+))?"
    r"(?: :(?P<msg>.*))?$"
)

# IRCv3 tag values escape five characters. The old code handled two of them
# with chained str.replace, which is wrong twice over: it left `\\` and the two
# line breaks encoded, and chaining can un-escape an escape it just produced.
# One left-to-right pass, which is what the spec describes.
_TAG_UNESCAPE = {":": ";", "s": " ", "r": "\r", "n": "\n", "\\": "\\"}


def _untag(v: str) -> str:
    if "\\" not in v:
        return v
    out, i = [], 0
    while i < len(v):
        if v[i] == "\\" and i + 1 < len(v):
            # An undefined escape drops the backslash and keeps the character,
            # which is what the spec says to do with one.
            out.append(_TAG_UNESCAPE.get(v[i + 1], v[i + 1]))
            i += 2
        else:
            out.append(v[i])
            i += 1
    return "".join(out)


def _parse_irc_message(line: str, stream_start_ms: int) -> dict | None:
    """Parse a single tagged IRC line into a chat message dict."""
    if not line.startswith("@"):
        return None

    match = _IRC_LINE.match(line)
    if not match:
        return None

    # Parse key=value tags
    tags: dict[str, str] = {}
    for tag in match.group("tags").split(";"):
        if "=" in tag:
            k, v = tag.split("=", 1)
            tags[k] = _untag(v)

    cmd = match.group("cmd")
    # A command sent by the server has no nick in the prefix. USERNOTICE names
    # the person in `login`; CLEARMSG names the author of the message it is
    # deleting the same way. Falling back to display-name last, because it is
    # the only one that can contain non-ASCII.
    username = (match.group("user") or tags.get("login")
                or tags.get("display-name") or "")
    message = match.group("msg") or ""
    # Absolute & relative timestamps (ms)
    sent_ms = int(tags.get("tmi-sent-ts", time.time() * 1000))
    ts = int((sent_ms - stream_start_ms) * 1000)

    # Badges
    badges = []
    for b in tags.get("badges", "").split(","):
        if "/" in b:
            name, ver = b.split("/", 1)
            badges.append({
                "name": name, "version": ver,
                "title": name.replace("-", " ").title(),
            })

    # Emotes
    emotes = []
    msg_bytes = message.encode("utf-8")
    for e in tags.get("emotes", "").split("/"):
        if ":" not in e:
            continue
        eid, positions = e.split(":", 1)
        locs: list[str] = []
        ename = None
        for pos in positions.split(","):
            if "-" in pos:
                s, end = int(pos.split("-")[0]), int(pos.split("-")[1])
                locs.append(f"{s}-{end}")
                if not ename:
                    try:
                        ename = msg_bytes[s : end + 1].decode("utf-8")
                    except Exception:
                        ename = f"emote_{eid}"
        if ename:
            emotes.append({"id": eid, "name": ename, "locations": locs})

    author = {
        "id": tags.get("user-id", ""),
        "name": username,
        "display_name": tags.get("display-name", username),
        "badges": badges,
    }

    # ── PRIVMSG ───────────────────────────────────────────────────────
    if cmd == "PRIVMSG":
        msg = {
            "message_type": "text_message", "timestamp": ts, "tmi_sent_ts": sent_ms,
            "message_id": tags.get("id", ""), "author": author,
            "colour": tags.get("color", ""), "message": message,
            "emotes": emotes,
        }
        if tags.get("bits"):
            msg["bits"] = int(tags["bits"])
        return msg

    # ── USERNOTICE (subs, gifts, raids) ───────────────────────────────
    if cmd == "USERNOTICE":
        msg_id = tags.get("msg-id", "")
        base = {
            "timestamp": ts, "tmi_sent_ts": sent_ms, 
            "message_id": tags.get("id", ""),
            "author": author, "colour": tags.get("color", ""),
            "message": message or None, "emotes": emotes,
        }
        if msg_id == "sub":
            return {**base, "message_type": "subscription",
                    "subscription_type": tags.get("msg-param-sub-plan", "1000")}
        if msg_id == "resub":
            return {**base, "message_type": "resubscription",
                    "subscription_type": tags.get("msg-param-sub-plan", "1000"),
                    "cumulative_months": int(tags.get("msg-param-cumulative-months", 1))}
        if msg_id == "submysterygift":
            return {**base, "message_type": "mystery_subscription_gift",
                    "subscription_type": tags.get("msg-param-sub-plan", "1000"),
                    "mass_gift_count": int(tags.get("msg-param-mass-gift-count", 1)),
                    "origin_id": tags.get("msg-param-origin-id", "")}
        if msg_id == "subgift":
            return {**base, "message_type": "subscription_gift",
                    "subscription_type": tags.get("msg-param-sub-plan", "1000"),
                    "gift_recipient_id": tags.get("msg-param-recipient-id", ""),
                    "gift_recipient_display_name": tags.get("msg-param-recipient-display-name", ""),
                    "origin_id": tags.get("msg-param-origin-id", "")}
        if msg_id == "raid":
            return {**base, "message_type": "raid",
                    "number_of_raiders": int(tags.get("msg-param-viewerCount", 0))}
        # An announcement is a USERNOTICE carrying a normal message that chat
        # sees highlighted — almost always the broadcaster or a mod. Returning
        # None here would throw the words away, which is a worse loss than not
        # recording that it was highlighted.
        if msg_id == "announcement":
            return {**base, "message_type": "text_message",
                    "message": message, "message_id": tags.get("id", "")}

        # Everything else Twitch sends. Named or not, it is kept.
        #
        # The four asked for by name — primepaidupgrade, giftpaidupgrade,
        # anongiftpaidupgrade, viewermilestone — land here along with whatever
        # comes next, because a list of four is the same shape of bug as the
        # one this parser just had: a thing arrives, nothing matches it, it
        # disappears and nobody finds out. The msg-id and every msg-param-*
        # travel with it, so a notice type nobody has written code for is still
        # recoverable from the file years later.
        if msg_id:
            params = {k[len("msg-param-"):]: v for k, v in tags.items()
                      if k.startswith("msg-param-")}
            return {**base, "message_type": "notice", "notice": msg_id,
                    "notice_params": params or None,
                    "system_message": tags.get("system-msg") or None}
        return None

    # ── CLEARCHAT / CLEARMSG ──────────────────────────────────────────
    if cmd == "CLEARCHAT" and message:
        return {
            "message_type": "ban_user", "timestamp": ts, "tmi_sent_ts": sent_ms,
            "author": {"target_id": tags.get("target-user-id", ""), "name": message},
            "ban_duration": int(tags["ban-duration"]) if tags.get("ban-duration") else None,
        }
    if cmd == "CLEARMSG" and tags.get("target-msg-id"):
        return {
            "message_type": "delete_message", "timestamp": ts, "tmi_sent_ts": sent_ms,
            "target_message_id": tags["target-msg-id"],
        }

    return None


# ═══════════════════════════════════════════════════════════════════════════
#  UTILITIES
# ═══════════════════════════════════════════════════════════════════════════

def extract_video_id_from_filename(filename: str) -> str | None:
    """Extract [video_id] from NAS filename like '516_title [ID] @ 2026-02-08_04-15.ext'"""
    m = re.search(r"\[([^\]]+)\]\s*@\s*\d{4}-\d{2}-\d{2}", filename)
    return m.group(1) if m else None


def classify_video_id(vid: str) -> str:
    """Guess platform from a raw video ID string."""
    return "twitch" if vid.lstrip("v").isdigit() else "youtube"


def probe_duration(filepath: str) -> float | None:
    """Get media duration in seconds via ffprobe."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "quiet", "-show_entries", "format=duration",
             "-of", "default=noprint_wrappers=1:nokey=1", filepath],
            capture_output=True, text=True,
        )
        if r.returncode == 0 and r.stdout.strip():
            return float(r.stdout.strip())
    except Exception:
        pass
    return None


def probe_bitrate(filepath: str) -> int | None:
    """Get container overall bitrate in bps via ffprobe. None on failure."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "quiet", "-show_entries", "format=bit_rate",
             "-of", "default=noprint_wrappers=1:nokey=1", filepath],
            capture_output=True, text=True, timeout=15,
        )
        if r.returncode == 0 and r.stdout.strip():
            return int(r.stdout.strip())
    except Exception:
        pass
    return None


def merge_chat_fragments(output_dir: str, stream_title: str) -> bool:
    base          = f"{stream_title}.live_chat.json"
    main_part     = os.path.join(output_dir, f"{base}.part")
    frag_pattern  = os.path.join(output_dir, f"{glob.escape(base)}.part-Frag*.part")
    final_yt      = os.path.join(output_dir, base)
    final_output  = os.path.join(output_dir, f"{stream_title}.json")

    try:
        frags_present = bool(glob.glob(frag_pattern)) or os.path.exists(main_part)

        if os.path.exists(final_yt) and not frags_present:
            if os.path.exists(final_output):
                os.remove(final_output)
            os.rename(final_yt, final_output)
            return True

        # Case 1: interrupted — assemble fragments
        all_lines: list[str] = []
        if os.path.exists(main_part):
            with open(main_part, "r", encoding="utf-8") as f:
                all_lines.extend(f.readlines())
        for frag in sorted(glob.glob(frag_pattern)):
            with open(frag, "r", encoding="utf-8") as f:
                all_lines.extend(f.readlines())
        # Edge case: yt-dlp left both a final file AND fragments — fold the
        # final file into the assembly so nothing is lost
        if os.path.exists(final_yt) and frags_present:
            with open(final_yt, "r", encoding="utf-8") as f:
                all_lines.extend(f.readlines())

        if not all_lines:
            return False

        with open(final_output, "w", encoding="utf-8") as f:
            f.writelines(all_lines)

        if os.path.exists(main_part):
            os.remove(main_part)
        for frag in sorted(glob.glob(frag_pattern)):
            os.remove(frag)
        if os.path.exists(final_yt):
            os.remove(final_yt)
        return True
    except Exception:
        return False
