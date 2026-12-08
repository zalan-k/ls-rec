#!/usr/bin/env python3
"""Do what the archive asks. One job at a time, on this machine's terms.

The archive holds no write handle inside the media tree — that is the whole
point of the arrangement, and it is why /media is mounted read-only in its
compose file. So when a clip is approved, or purged, or pasted in as a link,
the archive cannot act. It writes down what it wants and this worker comes and
takes it.

    fetch       a url someone pasted -> a file in quarantine, for review
    promote     an approved file     -> quarantine into the media tree
    purge       an admin said so     -> gone
    music_probe a song's link        -> what the page says about it
    music_fetch an approved song     -> the media tree, for keeping

Run as its own service, deliberately. ls_archive.py is a library on the
recorder's poll tick, and its own first paragraph says nothing in it may ever
break a recording: six-second timeouts, every call wrapped, failures spooled.
The work here is minutes of yt-dlp, multi-gigabyte moves and unlink() on
masters. That does not belong on the tick that notices she has gone live.

WHAT THE ARCHIVE MAY SAY
    A job carries a kind, a snippet id, a url, and one or two RELATIVE names —
    `4f3c….mp4` in quarantine, `snippets/4f3c….mp4` in the media tree. Never a
    directory, never an absolute path, never a command. Where those roots are
    is resolved here, from this machine's config, and every name is checked to
    land inside them with symlinks already resolved. A compromised archive can
    ask for a file that does not exist; it cannot ask for one outside the two
    directories this worker was pointed at, and it cannot name a host to
    download from that is not on the list below.

    That last one is the important one. The archive has its own copy of the
    host allowlist and refuses links that fail it, but that copy is a courtesy
    to whoever is pasting. This one is the rule.

USAGE
    ls_jobs.py                 poll forever (what the service runs)
    ls_jobs.py --check         resolve the roots, prove them, print, exit
    ls_jobs.py --once          take one pass through the queue and exit
    ls_jobs.py --kinds promote,purge      leave fetch to somebody else
"""

from __future__ import annotations

import argparse
import datetime
import errno
import glob
import json
import logging
import math
import os
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

import ls_archive
import ls_common

logger = logging.getLogger("ls-jobs")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

# Everything here can be overridden in config.json; this is what runs if it
# says nothing.
DEFAULTS = {
    "archive_job_interval":    20,        # seconds between polls when idle
    "archive_job_kinds":       list(ls_archive.PI_KINDS),
    "archive_fetch_max_s":     600,       # the archive's own caps: 10 minutes
    "archive_fetch_max_mb":    200,       # and 200 MB
    # A download not finished by now will not be. Longer than the archive's
    # five-minute lease on purpose: with one worker there is nobody to steal
    # the job, and cutting a legitimate download short to satisfy a lease
    # nobody is contending for would be the wrong trade.
    "archive_fetch_timeout_s": 1800,
    # Gelbooru and rule34.xxx refuse an anonymous caller. Free-tier read
    # keys, one entry per `key` in BOORU:
    #   "archive_booru_keys": {"gelbooru": {"api_key": "...", "user_id": "..."}}
    # A site with no entry is simply asked anonymously, which is what the
    # other six want anyway.
    "archive_booru_keys": {},
    "archive_fetch_hosts": [
        "youtube.com", "youtu.be",
        "twitch.tv",
        "twitter.com", "x.com",
        # A booru POST page, which is a third kind of thing: not a video page
        # and not a direct file. `BOORU` above says what to do with one.
        # THE POST HOSTS ONLY. Every one of these serves its files from its
        # own domain and `files` in BOORU is what guards that address, so a
        # CDN host here would widen what a pasted link may be, for nothing.
        "danbooru.donmai.us", "safebooru.donmai.us",
        "gelbooru.com", "rule34.xxx", "safebooru.org",
        "konachan.com", "konachan.net", "yande.re",
        # Not a yt-dlp site — a plain https download. These links expire, so a
        # job that sits in the queue overnight can find a dead url. That
        # reports as a failure carrying the host's own words, which is the
        # right answer for a link that has genuinely gone.
        "cdn.discordapp.com", "media.discordapp.net",
        # Where a tweet's PICTURES live. `twitter.com` above gets a tweet's
        # video through yt-dlp and can never get its images, because yt-dlp
        # has no image support — so the image address is what gets pasted,
        # and it is a plain file on a CDN like the two above it.
        "pbs.twimg.com",
    ],

    # ── music ────────────────────────────────────────────────────────────
    # Where songs land under the media root. The archive stores the path it is
    # told and never derives one, so this is the only place the word lives.
    "archive_music_prefix":    "music/",
    # Its own caps, because these are not the same thing as a pasted clip. A
    # music video is three minutes and worth keeping at a decent size; the
    # generous byte ceiling is the point of the module, not an oversight.
    #
    # ZERO MEANS NO CEILING, for both of these, and the duration one ships at
    # zero. A concert set is two hours and is exactly the thing this module is
    # for, so a cap that admits one says nothing useful about a three-minute
    # single: there is no number here that is right for both, which is why
    # there is no number. The fifteen minutes this used to be refused every
    # concert in the collection before a byte moved.
    "archive_music_max_s":     0,
    # Bytes stay a number, because bytes are the wall a mispasted twelve-hour
    # stream actually hits. Raised with the duration cap rather than left
    # behind it: two hours at 1080p is several GB, so 500 MB would have gone on
    # refusing the same concerts with a different sentence.
    "archive_music_max_mb":    8192,
    # Wall-clock for the whole yt-dlp run, merge included, and NOT zeroable: a
    # run with no timeout holds a lease it cannot renew, and the archive would
    # hand the same job to the next worker while this one is still pulling.
    # Well past the five-minute lease on purpose, for the same reason
    # archive_fetch_timeout_s is — with one worker there is nobody to steal the
    # job, and cutting a two-hour set short to satisfy a lease nobody is
    # contending for is the wrong trade.
    "archive_music_timeout_s": 7200,
    # THE FORMAT POLICY LIVES HERE, and that is deliberate: the archive names
    # an id and a verb and has never told a worker what to fetch. Change this
    # to `bestaudio/best` for an audio-only collection and nothing on the other
    # side needs to know.
    "archive_music_format":    "bv*[height<=1080]+ba/b[height<=1080]/b",
    "archive_music_container": "mp4",
}

# Fetched with a plain https GET rather than yt-dlp: these are direct file
# urls, not pages with a video somewhere in them.
#
# `pbs.twimg.com` joined them because a tweet is TWO different things behind
# one link. yt-dlp handles the video ones and has no image support at all, so
# an image-only post could never arrive however it was pasted — it came back
# "No video could be found in this tweet", which is also what X says when it
# is stonewalling a caller it does not recognise, so the failure read as rate
# limiting rather than as "that post has pictures in it". The picture itself
# is a plain file on a CDN, which is the case this branch already exists for.
DIRECT_HOSTS = ("cdn.discordapp.com", "media.discordapp.net", "pbs.twimg.com")

# ── A BOORU POST, WHICH IS NEITHER OF THE TWO ROADS ABOVE ─────────────────
#
# yt-dlp has no image support and a post page is not a direct file, so a
# pasted booru link could only ever download HTML. The way through is the
# site's own JSON API: documented, stable, one request, and not scraping.
#
# THE METADATA IS THE POINT. A direct file url works today if the host is
# allowed, and it is worthless to this archive — it carries no artist, no
# characters, no copyright. The API answers with all of them, categorised,
# which is the same claim the browser extension makes when it pushes a post
# by hand. Both roads end at `applySourceTags` over there.
#
# ONE ENTRY AT A TIME, each proved end to end before the next is added:
# `api` takes the post number, `files` is the host its media must come from,
# and `read` turns the answer into (media url, extension, handles, keys).
# `files` IS A SECURITY CHECK AND NOT A TIDY-UP: the file address comes from
# the site's response, so without it a compromised or hostile booru could
# point this worker at anything it liked, including an address inside the
# network it is running on.
# `engine` SAYS WHOSE SHAPE THE ANSWER IS IN, and it is the only thing that
# differs between most of these: danbooru hands over categorised tag lists,
# the other two hand over one flat list and answer a second `tags` endpoint
# that gives a category per name. `key` names an entry in
# `archive_booru_keys` for the two sites that refuse an anonymous caller.
BOORU = {
    "danbooru.donmai.us": {
        "api":    "https://danbooru.donmai.us/posts/{id}.json",
        "files":  "donmai.us",
        "engine": "danbooru",
    },
    #  The same site and the same post numbers, showing only its tame half.
    "safebooru.donmai.us": {
        "api":    "https://safebooru.donmai.us/posts/{id}.json",
        "files":  "donmai.us",
        "engine": "danbooru",
    },
    "gelbooru.com": {
        "api":    "https://gelbooru.com/index.php?page=dapi&s=post&q=index"
                  "&json=1&id={id}",
        "tags":   "https://gelbooru.com/index.php?page=dapi&s=tag&q=index"
                  "&json=1&names={names}",
        "files":  "gelbooru.com",
        "engine": "gelbooru",
        "key":    "gelbooru",
    },
    "rule34.xxx": {
        "api":    "https://api.rule34.xxx/index.php?page=dapi&s=post&q=index"
                  "&json=1&id={id}",
        "tags":   "https://api.rule34.xxx/index.php?page=dapi&s=tag&q=index"
                  "&json=1&names={names}",
        "files":  "rule34.xxx",
        "engine": "gelbooru",
        "key":    "rule34",
    },
    #  Gelbooru 0.2, and no key needed. NOT `safebooru.donmai.us`, which is
    #  danbooru: the two names are a trap and these are unrelated engines.
    "safebooru.org": {
        "api":    "https://safebooru.org/index.php?page=dapi&s=post&q=index"
                  "&json=1&id={id}",
        "tags":   "https://safebooru.org/index.php?page=dapi&s=tag&q=index"
                  "&json=1&names={names}",
        "files":  "safebooru.org",
        "engine": "gelbooru",
    },
    "konachan.com": {
        "api":    "https://konachan.com/post.json?tags=id:{id}",
        "tags":   "https://konachan.com/tag.json?name={names}",
        "files":  "konachan.com",
        "engine": "moebooru",
    },
    "konachan.net": {
        "api":    "https://konachan.net/post.json?tags=id:{id}",
        "tags":   "https://konachan.net/tag.json?name={names}",
        "files":  "konachan.net",
        "engine": "moebooru",
    },
    "yande.re": {
        "api":    "https://yande.re/post.json?tags=id:{id}",
        "tags":   "https://yande.re/tag.json?name={names}",
        "files":  "yande.re",
        "engine": "moebooru",
    },
}

# Each engine's own tag numbering, mapped to the archive's namespaces. A
# number absent here folds to `general`, which the archive parks if it
# disagrees; `BOORU_DROP` is for the numbers that mean DO NOT USE THIS WORD.
# Moebooru's 5 is a doujin circle, which is a credit, so it lands on artist.
BOORU_TYPE = {
    "gelbooru": {0: "general", 1: "artist", 3: "copyright", 4: "character",
                 5: "meta"},
    "moebooru": {0: "general", 1: "artist", 3: "copyright", 4: "character",
                 5: "artist"},
}
BOORU_DROP = {"gelbooru": {6}, "moebooru": {6}}

# How many names one batched tag request carries. Gelbooru takes a whole
# post's worth; moebooru answers one name per call and ignores this.
BOORU_NAMES_PER_ASK = 40

# Danbooru's four categorised lists, and the namespace the archive files each
# under. The artist is NOT here: it travels in `handles`, because over there
# an artist has its own table and its own alias road.
BOORU_NS = {
    "tag_string_character": "character",
    "tag_string_copyright": "copyright",
    "tag_string_meta":      "meta",
    "tag_string_general":   "general",
}

# Say who is calling. Danbooru's API terms ask for it, and an honest one is
# how a rate limit gets aimed at this worker rather than at every caller
# sharing its address.
BOORU_UA = "flatfox-archive/1.0 (+https://flatfox.live; archival, one request per post)"

# The archive's own word for a transfer that has not finished. Its quarantine
# view reads this prefix and shows such a file as `unfinished` rather than as
# an orphan with no row — so a fetch that dies halfway looks like what it is.
PART = ".part-"

# Extensions a fetch may keep. Not a security control — the containment check
# is that — but a fetch that came back as a .html error page should not be
# handed to the archive as a snippet.
#
# The stills are here because memes and the gallery can be linked now, and a
# Discord attachment is the commonest way one arrives. Without them a pasted
# png was downloaded, renamed .mp4 by the DIRECT_HOSTS branch below — which
# falls back to .mp4 for anything not on this list — and handed to the archive
# as a video that is not one. The archive names the file after the snippet
# using this extension, so getting it wrong here is a wrong name on disk
# forever, not just a wrong guess in a log line.
KEEP_EXT = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".gif",
            ".m4a", ".mp3", ".opus", ".ogg", ".wav", ".flac",
            ".png", ".jpg", ".jpeg", ".webp"}

# What a SONG may be, which is not the same question.
#
# `do_music_fetch` asks yt-dlp for the audio and its cover in one pass, then
# picks the largest file it kept and DELETES the rest. While KEEP_EXT was
# media-only that was right. Adding the image extensions to it — correct for
# the fetch route, where a linked meme really is a .png — silently broke this:
# the cover became a candidate, so every music fetch deleted the JPEG it had
# just asked for, and a cover that happened to outweigh a short song was
# picked as the song itself. Two consumers, two questions, two lists.
MUSIC_EXT = {".mp4", ".mkv", ".webm", ".mov", ".m4v",
             ".m4a", ".mp3", ".opus", ".ogg", ".wav", ".flac"}


def setting(config: dict, key: str):
    v = config.get(key)
    return DEFAULTS[key] if v in (None, "", []) else v


def _mb(n: int) -> str:
    """Sized for a log line a person reads. A 300 KB clip rounding to "0 MB"
    reads as a failure, which is exactly the wrong impression for a purge."""
    return f"{n / 1048576:.0f} MB" if n >= 1048576 else f"{n / 1024:.0f} KB"


def _mmss(s: float) -> str:
    s = int(s)
    return f"{s // 60}:{s % 60:02d}"


# ══════════════════════════════════════════════════════════════════════════
#  WHERE THE FILES ARE
# ══════════════════════════════════════════════════════════════════════════
#
# Derived from what the recorder already knows, and overridable when the guess
# is wrong. `nas_path` is where raws are uploaded and `archive_media_prefix` is
# where that sits inside the archive's media root — so the root is nas_path
# with the prefix walked back off it. Quarantine is the archive's sibling
# directory, the one place inside the share the archive itself may write.
#
# Both are printed at startup and both are proved before any work is taken.
# Getting one of these wrong quietly is the failure this file most has to
# avoid: a promote into the wrong directory is a master that no longer exists
# anywhere the archive can see.

# Lives in ls_archive now — ls_assets needs the same answer, and two copies of
# a path derivation is how the two of them come to disagree. Kept as a name
# here because everything below and the startup banner call it.
media_root = ls_archive.media_root


def quarantine_dir(config: dict) -> str | None:
    explicit = str(config.get("archive_quarantine_dir") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    m = media_root(config)
    return os.path.join(os.path.dirname(m), "quarantine") if m else None


def music_dir(config: dict) -> str | None:
    """Where songs live, under the media root.

    Not a sibling of it like quarantine: a song that has been approved IS
    archive content, and it goes where the archive can read it. The prefix is
    config here and a stored path there — nothing derives it twice.
    """
    m = media_root(config)
    if not m:
        return None
    rel = str(setting(config, "archive_music_prefix")).strip().strip("/")
    return os.path.join(m, *rel.split("/")) if rel else m


def clips_dir(config: dict) -> str | None:
    """Where the DAEMON writes a cut, which this worker then moves out of.

    The same rule as `ls_rec._clips_dir`, deliberately duplicated rather than
    imported — importing the recorder here would pull in yt-dlp and a logging
    setup this worker has no use for, which is the same reason `RECORDER_SOCKET`
    is a second copy of a path.

    This worker never CHOOSES this directory: `_clip_live` is handed `out` by
    the daemon in its reply. That is why it needs its own resolver — the answer
    lives in the recorder's config key, so nothing about reading this file tells
    you which directories the worker must be able to write. A live clip is
    moved with `os.replace`, which unlinks the source name and therefore needs
    write permission on the SOURCE directory as much as the destination. A
    systemd unit with `ProtectSystem=strict` and no `ReadWritePaths=` entry for
    this path fails every live clip with "Read-only file system" while the
    destination is perfectly writable and every check from a shell says so too.
    """
    explicit = str(config.get("clips_dir") or "").strip()
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    out = str(config.get("output") or "").strip()
    return os.path.join(os.path.abspath(os.path.expanduser(out)), "clips") if out else None


# ══════════════════════════════════════════════════════════════════════════
#  NAMES THE ARCHIVE MAY SAY
# ══════════════════════════════════════════════════════════════════════════

def _under(root: str, path: str) -> bool:
    """Is `path` inside `root` once every symlink is resolved?

    realpath and not normpath: a symlink dropped in quarantine pointing at
    /etc would survive a lexical check and promote whatever it aims at. For a
    destination that does not exist yet realpath resolves the part that does
    and appends the rest, which is the answer wanted.
    """
    r = os.path.realpath(root)
    p = os.path.realpath(path)
    return p == r or p.startswith(r + os.sep)


def resolve_name(root: str | None, name, *, bare: bool = False) -> str | None:
    """One relative name from a job, as a path here. None means refuse.

    Rejected: anything absolute, anything with a `..` or an empty segment,
    anything with a drive letter, and — when `bare` — anything with a
    separator at all. Quarantine names are minted by the archive as one ULID
    plus an extension, so a promote source with a directory in it is already
    wrong before the containment check gets a say.
    """
    if not root:
        return None
    n = str(name or "").strip().replace("\\", "/")
    if not n or n.startswith("/") or (len(n) > 1 and n[1] == ":"):
        return None
    parts = n.split("/")
    if any(p in ("", ".", "..") for p in parts):
        return None
    if bare and len(parts) != 1:
        return None
    p = os.path.join(root, *parts)
    return p if _under(root, p) else None


def allowed_host(config: dict, url: str) -> str | None:
    """The hostname, if this machine is willing to fetch from it.

    Matched on a dot boundary, so `youtube.com.evil.tld` is not youtube and
    `www.youtube.com` is. https only: there is no reason to pull a video over
    a connection anyone on the path can rewrite.
    """
    try:
        u = urllib.parse.urlparse(str(url or "").strip())
    except ValueError:
        return None
    if u.scheme != "https" or not u.hostname:
        return None
    host = u.hostname.lower().rstrip(".")
    for allowed in setting(config, "archive_fetch_hosts"):
        a = str(allowed).lower().strip().lstrip(".")
        if a and (host == a or host.endswith("." + a)):
            return host
    return None


# ══════════════════════════════════════════════════════════════════════════
#  PROMOTE
# ══════════════════════════════════════════════════════════════════════════

# The daemon's command socket. Named here rather than imported from ls_rec:
# that module is the recorder, and importing it would pull yt_dlp and a whole
# logging setup into a worker that wants neither.
RECORDER_SOCKET    = "/tmp/livestream-recorder.sock"
CLIP_ASK_TIMEOUT_S = 25     # planning is arithmetic; this is already generous
CLIP_WAIT_S        = 150    # bounded well inside the archive's 5-minute lease
CLIP_SETTLE_S      = 1.5    # an unchanged size for this long means ffmpeg is done


def _ask_recorder(config: dict, line: str) -> str:
    """One request to the daemon's command socket. Raises on anything."""
    path = str(config.get("recorder_socket") or RECORDER_SOCKET)
    if not os.path.exists(path):
        raise FileNotFoundError("the recorder is not running")
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(CLIP_ASK_TIMEOUT_S)
    try:
        s.connect(path)
        s.sendall(line.encode("utf-8"))
        chunks = []
        while True:
            b = s.recv(8192)
            if not b:
                break
            chunks.append(b)
    finally:
        s.close()
    return b"".join(chunks).decode("utf-8", "replace").strip()


def _clip_live(config: dict, job: dict, pay: dict, q: str, rel: str):
    """Cut from the part the recorder is writing right now.

    No arithmetic here, and for the opposite reason to the master path below.
    There the archive holds the clocks because it holds the capture rows; here
    the DAEMON holds them — which part file is open, what wall time its frame 0
    is, how close the live edge has crept — in memory nothing else can see. So
    this asks, the daemon's own planner answers, and a clip from the browser is
    the same cut as one typed at `ls-rec clip`.

    Returns a fourth element: what the cut actually turned out to be, so the
    archive can say "you asked for a minute and the last nineteen seconds had
    not happened yet" instead of quietly handing over a short file.
    """
    req = {
        "at":       pay.get("at_wall"),
        "length":   pay.get("duration_s"),
        "lead":     pay.get("lead_s"),
        "platform": pay.get("platform"),
        "name":     pay.get("label") or None,
    }
    if req["at"] is None or not req["length"]:
        return ("failed", None, "the job did not name a moment and a length")
    try:
        reply = _ask_recorder(config, "clipjob " + json.dumps(req))
    except Exception as e:
        # The MESSAGE, falling back to the class name only when there is none.
        # This line used to report `type(e).__name__` alone, which threw away
        # the one sentence that mattered: the raise above says "the recorder is
        # not running", and what reached the archive was the bare word
        # `FileNotFoundError`. That cost an evening of looking in the wrong
        # place — the socket was missing because this worker's systemd unit has
        # PrivateTmp=yes and therefore its own /tmp, which no amount of reading
        # either file would have suggested. Every other refusal in this module
        # is a sentence; this one is now too.
        why = str(e).strip() or type(e).__name__
        return ("failed", None, f"could not reach the recorder: {why}")
    try:
        ans = json.loads(reply)
    except ValueError:
        return ("failed", None, f"the recorder said: {_tail(reply)}")
    if not ans.get("ok"):
        return ("failed", None, str(ans.get("error") or "the recorder refused the cut"))

    out = str(ans.get("out") or "")
    if not out:
        return ("failed", None, "the recorder named no output")

    # The cut runs on a thread in the daemon, so the file appears after the
    # reply does. Wait for it to exist and then to stop growing: ffmpeg writes
    # the moov atom last and +faststart rewrites the file to move it to the
    # front, so a clip taken mid-write is a clip that will not play.
    deadline = time.time() + CLIP_WAIT_S
    size, still = -1, 0.0
    while time.time() < deadline:
        try:
            grown = os.path.getsize(out)
        except OSError:
            time.sleep(0.5)
            continue
        if grown > 0 and grown == size:
            still += 0.5
            if still >= CLIP_SETTLE_S:
                break
        else:
            size, still = grown, 0.0
        time.sleep(0.5)
    else:
        return ("failed", None, "the recorder did not finish the cut in time")

    # Into quarantine under the name the archive asked for. clips_dir is on
    # this machine's own disk and quarantine sits beside the media tree, so
    # this is usually a cross-device move: copy to a `.part-` scrap, fsync,
    # rename into place, then drop the original. MOVED and not copied — the
    # archive asked for this cut and the archive's copy is the deliverable, so
    # clips_dir is not left holding a duplicate to be swept up later.
    dst = os.path.join(q, rel)
    tmp = os.path.join(q, f"{PART}{job['id']}.mp4")
    _scraps(q, job["id"])
    try:
        try:
            os.replace(out, dst)
        except OSError as e:
            if e.errno != errno.EXDEV:
                raise
            shutil.copyfile(out, tmp)
            with open(tmp, "rb+") as f:
                os.fsync(f.fileno())
            os.replace(tmp, dst)
            os.remove(out)
    except OSError as e:
        try:
            os.remove(tmp)
        except OSError:
            pass
        # BOTH paths, because a move has two directories and only one of them
        # is ever the problem. This said "could not move the clip: Read-only
        # file system" and nothing else, and the destination is the one a
        # reader checks first — so an hour went on quarantine, which was
        # writable, while the source directory was the read-only one. A move
        # unlinks the source name, so it needs write permission on the
        # SOURCE's directory too; see `clips_dir`. Same lesson as the socket
        # error a hundred lines up: name the thing, not just the errno.
        return ("failed", None,
                f"could not move the clip: {e.strerror or e}"
                f" (from {os.path.dirname(out)} to {os.path.dirname(dst)})")

    got = file_duration(dst)
    asked = float(ans.get("asked") or 0)
    cut = float(ans.get("length") or 0)
    logger.info(f"clip {rel}: live {_mmss(cut)} from part {ans.get('part')}"
                f" @ {_mmss(float(ans.get('offset') or 0))}"
                + (f" (got {_mmss(got)})" if got else "")
                + (f" — asked {_mmss(asked)}"
                   if asked and abs(asked - cut) >= 1 else ""))
    return ("done", rel, None, {
        "live":     True,
        "platform": ans.get("platform"),
        "part":     ans.get("part"),
        "offset_s": ans.get("offset"),
        "asked_s":  asked or None,
        "length_s": cut or None,
        "actual_s": got,
        "notes":    ans.get("notes") or [],
    })


def do_clip(config: dict, job: dict):
    """Cut a range out of a master into quarantine. (status, result_path, error).

    The archive has already worked out WHICH file and WHICH second — it holds
    the clocks — so this end does no arithmetic beyond the seek itself. That
    split is deliberate: the wall-clock-to-file-offset conversion is the part
    with the subtle bugs, it lives in one place, and that place has tests.

    Stream copy, never a re-encode. The point of cutting from the master is to
    get the master's own bytes: an encode would cost minutes of Pi CPU and
    hand back something worse than what is already on disk.

    `-ss` BEFORE `-i` so ffmpeg seeks rather than decoding to the start point —
    the difference between instant and several minutes on a four-hour file. It
    seeks to the nearest keyframe, so the real start can be a second or two off
    the number asked for. With a lead of any size that is invisible; it is the
    reason a zero-lead clip can open a moment late, and the reason not to
    "fix" it with an accurate seek that re-encodes.
    """
    pay = job.get("payload") or {}
    q = quarantine_dir(config)
    if not q or not os.path.isdir(q):
        return ("failed", None, "this worker has nowhere to put it")
    name = resolve_name(q, pay.get("name"), bare=True)
    if not name:
        return ("failed", None, "the archive named an output this worker will not write")
    rel = os.path.basename(name)

    # Two sources, one output, and the split is about who holds the clocks.
    # A promoted master is a file this worker can open and seek itself, and the
    # archive did the wall-clock arithmetic because the archive owns the
    # capture rows. The part being written right now is the other way round:
    # only the daemon knows which file is open and when its frame 0 was.
    if pay.get("live"):
        return _clip_live(config, job, pay, q, rel)

    m = media_root(config)
    src = resolve_name(m, pay.get("path"))
    if not src:
        return ("failed", None, "the archive named a file this worker will not touch")
    if not os.path.isfile(src):
        return ("failed", None, "that master is not on this recorder's mount")

    try:
        start = float(pay.get("start_s"))
        dur = float(pay.get("duration_s"))
    except (TypeError, ValueError):
        return ("failed", None, "the job did not name a start and a duration")
    if start < 0 or dur <= 0:
        return ("failed", None, "that is not a range")
    # A `.part-` name while it is being written, renamed when it is whole, for
    # the same reason a fetch does it: the archive's quarantine view reads that
    # prefix and shows an unfinished file as unfinished rather than as an
    # orphan it might serve half of.
    tmp = os.path.join(q, f"{PART}{job['id']}.mp4")
    _scraps(q, job["id"])

    cmd = ["ffmpeg", "-nostdin", "-loglevel", "error", "-y",
           "-ss", f"{start:.3f}", "-i", src, "-t", f"{dur:.3f}",
           "-c", "copy",
           # Without this the copied stream keeps the master's timestamps, so
           # the clip reports itself as starting two hours in and some players
           # show a two-hour-long file with nothing before the cut.
           "-avoid_negative_ts", "make_zero",
           "-movflags", "+faststart", tmp]
    try:
        r = _run(cmd, int(setting(config, "archive_fetch_timeout_s")))
    except subprocess.TimeoutExpired:
        try:
            os.remove(tmp)
        except OSError:
            pass
        return ("failed", None, "ffmpeg took too long")
    if r.returncode != 0 or not os.path.isfile(tmp) or os.path.getsize(tmp) == 0:
        try:
            os.remove(tmp)
        except OSError:
            pass
        return ("failed", None, _tail(r.stderr) or _tail(r.stdout) or "ffmpeg wrote nothing")

    dst = os.path.join(q, rel)
    try:
        os.replace(tmp, dst)
    except OSError as e:
        return ("failed", None, f"could not name it: {e.strerror or e}")
    got = file_duration(dst)
    logger.info(f"clip {rel}: {_mmss(dur)} from {_mmss(start)} of "
                f"{os.path.basename(src)}"
                + (f" (got {_mmss(got)})" if got else ""))
    # The path is relative to quarantine, which is what the archive resolves
    # against when it serves the one download.
    return ("done", rel, None)


def do_promote(config: dict, job: dict):
    """Quarantine into the media tree. Returns (status, result_path, error)."""
    pay = job.get("payload") or {}
    q, m = quarantine_dir(config), media_root(config)
    rel = str(pay.get("to") or "")
    src = resolve_name(q, pay.get("from"), bare=True)
    dst = resolve_name(m, rel)
    if not src or not dst:
        return ("failed", None, "the archive named a file this worker will not touch")

    if not os.path.isfile(src):
        # Already there, and quarantine already empty: this job ran, and its
        # report was the thing that went missing. Saying `done` again is the
        # honest answer and the archive treats a repeat as idempotent anyway.
        if os.path.isfile(dst) and os.path.getsize(dst) > 0:
            logger.info(f"promote {rel}: already moved")
            return ("done", rel, None)
        return ("failed", None, "there is nothing in quarantine by that name")

    if os.path.exists(dst):
        # Names are minted ULIDs, so this cannot happen by chance — and the
        # thing sitting there is a master. Refuse rather than overwrite it.
        return ("failed", None, "something is already at that name in the media tree")

    size = os.path.getsize(src)
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    try:
        # The whole reason quarantine is a sibling of the media tree rather
        # than somewhere convenient: same filesystem, so this is a rename(2) —
        # atomic, instant, and it copies no bytes. A 200 MB clip moves in
        # microseconds and there is never a half-written master.
        os.replace(src, dst)
        how = "renamed"
    except OSError as e:
        if e.errno != errno.EXDEV:
            return ("failed", None, f"could not move it: {e.strerror or e}")
        # Different filesystems after all. Copy to a `.part-` name first and
        # rename into place, so a power cut in the middle leaves an obvious
        # scrap rather than a truncated master.
        tmp = os.path.join(os.path.dirname(dst), f"{PART}{job['id']}")
        try:
            shutil.copyfile(src, tmp)
            with open(tmp, "rb+") as f:
                os.fsync(f.fileno())
            os.replace(tmp, dst)
            d = os.open(os.path.dirname(dst), os.O_DIRECTORY)
            try:
                os.fsync(d)
            finally:
                os.close(d)
            os.remove(src)
        except Exception as e2:
            for leftover in (tmp,):
                try:
                    os.remove(leftover)
                except OSError:
                    pass
            return ("failed", None, f"could not copy it across: {e2}")
        how = "copied across filesystems"

    landed = os.path.getsize(dst) if os.path.isfile(dst) else 0
    if landed != size:
        return ("failed", None, f"it arrived {landed} bytes and left as {size}")
    logger.info(f"promote {rel}: {how}, {_mb(size)}")
    return ("done", rel, None)


# ══════════════════════════════════════════════════════════════════════════
#  PURGE
# ══════════════════════════════════════════════════════════════════════════

def do_purge(config: dict, job: dict):
    """Delete a master. The one irreversible thing in here.

    It is already guarded twice before it reaches this queue: purge is
    admin-only, and the archive refuses to purge anything still published, so
    a clip has to be unlisted first. What is left for this end is making sure
    the name really is inside the media tree.
    """
    pay = job.get("payload") or {}
    rel = str(pay.get("path") or "")
    target = resolve_name(media_root(config), rel)
    if not target:
        return ("failed", None, "the archive named a file this worker will not touch")

    if not os.path.lexists(target):
        # Gone is the outcome asked for. A purge that finds nothing has
        # succeeded, and reporting otherwise would leave a job to retry that
        # can only ever find the same nothing.
        logger.info(f"purge {rel}: already gone")
        return ("done", rel, None)
    if os.path.isdir(target) and not os.path.islink(target):
        return ("failed", None, "that is a directory, not a file")

    try:
        size = os.path.getsize(target) if os.path.isfile(target) else 0
        os.remove(target)
    except OSError as e:
        return ("failed", None, f"could not delete it: {e.strerror or e}")
    logger.warning(f"purge {rel}: deleted, {_mb(size)}")
    return ("done", rel, None)


# ══════════════════════════════════════════════════════════════════════════
#  FETCH
# ══════════════════════════════════════════════════════════════════════════
#
# Probe first. A four-hour VOD pasted in by mistake is refused in a couple of
# seconds instead of after the download, and the person who pasted it gets a
# reason rather than a shrug. Hosts that will not report a duration fall
# through to the byte cap and a second check once the bytes are here.

def _ytdlp(config: dict, cookies: bool = True) -> list[str]:
    """The binary, with this recorder's browser cookies on it.

    ls_common's builder, not a second copy of it: the venv path and the browser
    name are config and belong in one place, and a private name across two
    files of the same package is a smaller thing to carry than two argvs that
    drift.

    Cookied, and that is the point. Post-hoc VOD downloads have always been
    cookied — `ytdlp_vod_cmd` never asked — and this end was the outlier, on a
    rationale about a headless Pi with no browser to read cookies out of that
    was never true of THIS Pi: it records Twitch signed in on every stream. A
    members-only concert or a bot-checked video is a download that cannot
    happen any other way.

    `cookies=False` exists for one thing only, and it is not a public link: a
    jar that will not open. `--cookies-from-browser` is a hard failure rather
    than a degradation, so a locked, moved or missing profile would otherwise
    take down every download here — including the ones that never needed a
    session. See _ytdlp_run.
    """
    return ls_common._ytdlp_base(config, cookies=cookies)


def _run(cmd: list[str], timeout: int):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


# What yt-dlp says when the COOKIES are the problem rather than the video.
#
# Narrow on purpose. An anonymous retry is only ever the right answer when the
# jar could not be read; a members-only video retried without cookies fails a
# second time, spends the bandwidth twice, and reports the less useful of its
# two refusals — so everything not matched here is taken at its word.
#
# Which is why the flag's own name is NOT in here, tempting as it is. yt-dlp
# prints `--cookies-from-browser` as ADVICE inside the bot-check message —
# "Sign in to confirm you're not a bot. Use --cookies-from-browser ... for the
# authentication" — so a pattern that matched the flag would read a bot check
# as a broken jar, retry it with the cookies taken away, and report the one
# refusal of the two that the person reading it can do nothing about.
_COOKIE_TROUBLE = re.compile(
    r"could not (?:find|copy|open|read|decrypt)[^\n]{0,60}cookie"
    r"|cookie[s]?[^\n]{0,20}database"
    r"|cookies\.sqlite"
    r"|unsupported browser"
    r"|failed to decrypt",
    re.I)


def _ytdlp_run(config: dict, args: list[str], timeout: int):
    """yt-dlp, cookied, falling back to anonymous if the jar will not open.

    One entry point for every download this worker makes, so "use my cookies"
    is true of all of them and stays true of the next one somebody adds.

    The fallback is not a retry policy. It fires on a complaint about the
    cookies and on nothing else, and it is here so that a Firefox profile that
    has moved or locked degrades this worker to what it did before it was
    cookied instead of stopping it dead. The cookie complaint arrives before
    any bytes do — extraction has not started yet — so the second attempt is
    not a second download.
    """
    r = _run(_ytdlp(config) + args, timeout)
    if r.returncode == 0:
        return r
    said = (r.stderr or "") + "\n" + (r.stdout or "")
    if not _COOKIE_TROUBLE.search(said):
        return r
    logger.warning("yt-dlp could not read this recorder's cookies, so this one "
                   "goes out anonymous: %s", _tail(said))
    return _run(_ytdlp(config, cookies=False) + args, timeout)


def _tail(text: str, n: int = 300) -> str:
    """The last thing a tool said, cleaned up enough to put in front of a
    person. yt-dlp's real complaint is on the last non-empty line; everything
    above it is progress."""
    lines = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
    if not lines:
        return ""
    msg = lines[-1]
    return re.sub(r"^ERROR:\s*", "", msg)[:n]


# yt-dlp's complaint, turned into something the person who pasted the link can
# act on. Only the ones that are ABOUT the link rather than about this end —
# everything else falls through to _tail unchanged, because a message nobody
# anticipated is more useful verbatim than flattened into "something failed".
#
# The X one is the reason this exists. Roughly one post in twenty comes back
# without its media when the caller is not recognised: X hands a guest
# incomplete JSON, yt-dlp finds no media in it and says so, and the sentence it
# says reads like a bug in the archive rather than what it is — a post this
# recorder cannot have. The recorder's cookies cover the sites it is signed in
# to on this Pi and X is not usually one of them, so the answer to that 1-in-20
# is to say so and name the way round it: download it yourself and upload it.
_EXPLAIN = (
    (r"No video could be found in this tweet",
     "there is no video on that post, and the embed endpoint listed no pictures "
     "on it either — check the link points at the post the media is in, rather "
     "than at a reply, a quoted post or a profile."),
    (r"NSFW tweet requires authentication|Requires authentication",
     "that post is behind a sign-in wall this recorder's cookies did not get "
     "past. Save the file yourself and upload it instead."),
    (r"Unable to find playlist|nothing to download",
     "there is no media on that page — check the link points at the post with "
     "the video in it, not at a reply or a profile."),
    (r"Private video|This video is private",
     "that one is private."),
    (r"Video unavailable|has been removed|no longer available",
     "that one is gone from the host."),
    (r"Sign in to confirm|age.?restricted|age.?gated",
     "the host wants an account before it will serve that one, and this "
     "recorder's cookies did not satisfy it."),
)


def _explain(raw: str) -> str:
    for pattern, said in _EXPLAIN:
        if re.search(pattern, raw, re.I):
            return said
    return raw


# ══════════════════════════════════════════════════════════════════════════
#  X, THROUGH THE EMBED ENDPOINT
# ══════════════════════════════════════════════════════════════════════════
#
# `cdn.syndication.twimg.com/tweet-result` is what renders somebody else's
# embedded post on a third-party page. No account, no cookies, no API key, and
# it is what the "twitter video downloader" sites have always used. It answers
# with the post as JSON: the video variants, and -- the part that matters here
# -- `mediaDetails`, which lists the PICTURES.
#
# Two things come out of that.
#
# The first is the 1-in-10. yt-dlp already knows this endpoint
# (`--extractor-args twitter:api=syndication`) but only falls back to it on an
# HTTP 429: read `_extract_status` in its twitter extractor and every other
# failure re-raises. So a GraphQL shape change, a legacy 404, a guest handed
# incomplete JSON -- the common ones -- never reach the road that would have
# worked. `do_fetch` asks for it explicitly instead.
#
# The second is the pictures, and it retires an instruction this file has been
# giving people: right-click the image, copy the IMAGE address, paste THAT.
# That is awkward on a desktop and cannot be done at all on a phone, and it was
# only ever necessary because yt-dlp has no image support. The post link is now
# enough. `pbs.twimg.com` stays on the allowlist for anyone who does have a
# direct link -- this adds a road, it does not close one.
#
# What it will not do: age-gated and NSFW posts come back empty, and so do
# protected accounts and deleted posts. Those keep the answers `_EXPLAIN`
# already gives them. It is an embed endpoint rather than a promise, so the
# day it stops answering, everything here fails soft and yt-dlp's own sentence
# is what the person reads.

_X_HOSTS = ("twitter.com", "x.com")
_X_STATUS_RE = re.compile(r"/status(?:es)?/(\d{5,25})")
#  Which picture, when a post has several and somebody opened one. X writes it
#  into the address as you tap through the gallery, which is the one gesture
#  that works the same on a phone as on a desktop.
_X_PHOTO_RE = re.compile(r"/photo/(\d{1,3})")
_X_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyz"
#  Enough base-36 places to carry the fraction. See `_x_token`.
_X_TOKEN_PLACES = 24
#  Where a picture is allowed to come from. The endpoint's answer is REMOTE
#  DATA -- it names a url and this machine is about to fetch it -- so it is
#  checked against the host it is supposed to be on before anything is
#  downloaded, exactly as a pasted link would be. Without this, a spoofed or
#  compromised response is an arbitrary download with extra steps.
_X_MEDIA_HOST = "pbs.twimg.com"
#  A hashtag in the post's own text, for when the index does not list them.
#  `\w` is Unicode here, which is the whole reason it is `\w` -- the tags on
#  this archive's posts are as often Japanese as not.
#  The lookbehind keeps three things out: a word with a hash in the middle, the
#  `&#8230;` of an HTML entity, and the `/#anchor` of a URL.
_X_HASHTAG_RE = re.compile(r"(?<![\w&/])#(\w{1,100})")


def _is_x(host: str | None) -> bool:
    """One of X's own names for itself, on a dot boundary like allowed_host."""
    h = str(host or "").lower().rstrip(".")
    return any(h == a or h.endswith("." + a) for a in _X_HOSTS)


def x_post_id(url: str) -> str | None:
    """The numeric id out of a post link, or None if that is not what this is.

    The HOST is half the question. `/status/123` is a path shape, not a
    trademark, and reading an id out of one on some other site would hand the
    embed endpoint a number that means nothing there. `do_fetch` has already
    checked the host by the time it calls this, so the check here is the
    second lock — and the one that will still be here when something else
    calls it.
    """
    try:
        u = urllib.parse.urlparse(str(url or ""))
    except ValueError:
        return None
    if not _is_x(u.hostname):
        return None
    m = _X_STATUS_RE.search(u.path)
    return m.group(1) if m else None


def _x_token(twid: str) -> str:
    """The `token` an embed sends alongside the post id.

    X's own embed script derives it from the id, and this is that derivation:

        ((Number(id) / 1e15) * Math.PI).toString(36).replace(/(0+|\.)/g, '')

    The SHAPE of that rather than the string to its last digit. JavaScript
    prints the shortest base-36 that round-trips to the same double, and
    matching it exactly is a page of float formatting for a value that is
    reportedly not checked at all -- a random number is said to work just as
    well. So the cost of being a digit out in the tail is one retry, which
    `_x_status` already makes for the endpoint's own intermittency. If X ever
    starts checking, this is the single function to fix and the line above is
    the specification.
    """
    v = (int(twid) / 1e15) * math.pi
    whole, frac = int(v), v - int(v)
    out = []
    while whole:
        whole, d = divmod(whole, 36)
        out.append(_X_ALPHABET[d])
    out.reverse()
    for _ in range(_X_TOKEN_PLACES):
        frac *= 36
        d = int(frac)
        out.append(_X_ALPHABET[d])
        frac -= d
    #  The point is never written rather than written and then taken out,
    #  which is the same string and one fewer thing to get wrong. The zeros
    #  still have to go, and that is not cosmetic -- it is part of the value.
    return "".join(out).replace("0", "")


def _x_status(twid: str, timeout: int = 20, tries: int = 2) -> dict | None:
    """The post as the embed endpoint sees it, or None if it would not say.

    Twice, with a different token the second time. That is the documented
    workaround for the endpoint going quiet -- it is intermittent rather than
    broken -- and it doubles as the safety net under `_x_token` not matching
    JavaScript to the last digit.

    `tries` exists because the two callers want different things. Getting the
    PICTURES is the job: without them the fetch has failed, so it is worth
    asking twice and waiting. Reading the post's HASHTAGS happens when the
    file is already on disk and is a bonus -- forty seconds of retries for a
    bonus is forty seconds the next job waits.
    """
    for token in (_x_token(twid), f"{random.getrandbits(48):x}")[:max(1, tries)]:
        url = "https://cdn.syndication.twimg.com/tweet-result?" + urllib.parse.urlencode(
            {"id": twid, "token": token, "lang": "en"})
        #  Googlebot because that is what the endpoint answers most freely to,
        #  and because an embed is public by definition.
        req = urllib.request.Request(url, headers={"user-agent": "Googlebot"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                #  Capped. This is meant to be a few KB of JSON and an
                #  unbounded read of a remote body is not something to do on
                #  the strength of what it is meant to be.
                body = r.read(1 << 20)
            doc = json.loads(body.decode("utf-8", "replace"))
        except Exception as e:
            logger.info("x embed: %s", f"{type(e).__name__}: {e}"[:200])
            continue
        if isinstance(doc, dict) and doc.get("__typename") != "TweetTombstone":
            return doc
    return None


def _x_orig(media_url: str) -> str | None:
    """A picture at the size it was uploaded, or None if it is not X's to serve.

    `name` is the resizer, and whatever it currently says is whatever the
    timeline happened to want. `orig` is the upload, and an archive that kept
    the other thing would be an archive of thumbnails.
    """
    try:
        u = urllib.parse.urlparse(str(media_url or ""))
    except ValueError:
        return None
    if u.scheme != "https" or (u.hostname or "").lower().rstrip(".") != _X_MEDIA_HOST:
        return None
    q = urllib.parse.parse_qs(u.query)
    q["name"] = ["orig"]
    return urllib.parse.urlunparse(u._replace(query=urllib.parse.urlencode(q, doseq=True)))


def x_post(url: str, *, timeout: int = 20, tries: int = 2) -> dict | None:
    """The post behind a link, fetched once, or None if it is not one.

    One fetch and several readers. The pictures and the hashtags are two keys
    of the same few KB of JSON, and the first version of the hashtag side asked
    for the document a second time -- two requests to the same endpoint, in the
    same job, for the same post.
    """
    twid = x_post_id(url)
    return _x_status(twid, timeout=timeout, tries=tries) if twid else None


def x_hashtags(doc: dict | None) -> list[str]:
    """The hashtags the post carries, in the order it carries them.

    THE INDEX FIRST, THEN THE TEXT. `entities.hashtags` is the post's own list
    and is the right answer when it has one: the endpoint has already decided
    where each tag starts and ends, and reading it means not guessing
    differently from X.

    But a rule that fires on nothing is indistinguishable from a rule that is
    wrong, and this read had three ways to come back empty on a post that
    plainly carries tags -- the key could be `tag` rather than `text` (the
    newer shapes spell it that way), the array could be present and empty, or
    `entities` could be missing altogether. This endpoint is undocumented and
    reverse-engineered, so which of those is true today is not something the
    archive should depend on. The fallback reads the post's own text, which is
    the thing a person looking at the post would read.

    Both spellings of the item, too, for the same reason and at the cost of one
    `or`.

    REMOTE DATA, and nothing downstream forgets it. Anybody can put any word in
    a post -- and the fallback widens that slightly, since a regex is a looser
    reader than X's own index. What nobody outside this archive can do is
    decide what a word MEANS here: an unmapped hashtag attaches nothing, the
    rule never mints, and the row it lands on is waiting for review either way.
    So a stray match costs nothing and a missed one costs the feature.
    """
    out: list[str] = []

    def keep(word) -> bool:
        """True while there is still room."""
        text = str(word or "").strip().lstrip("#")
        if text and len(text) <= 100 and text.lower() not in (x.lower() for x in out):
            out.append(text)
        return len(out) < 60

    for h in ((doc or {}).get("entities") or {}).get("hashtags") or []:
        #  A dict in every shape seen so far, but a bare string costs one line
        #  to accept and is the obvious way for this to change.
        word = h.get("text") or h.get("tag") if isinstance(h, dict) else h
        if not isinstance(word, (str, type(None))):
            continue
        if not keep(word):
            break
    if out:
        return out

    #  Nothing in the index. Read the post.
    text = (doc or {}).get("text") or (doc or {}).get("full_text") or ""
    for m in _X_HASHTAG_RE.finditer(str(text)):
        if not keep(m.group(1)):
            break
    return out


def x_own_media(doc: dict | None) -> set[str] | None:
    """What kinds of media are on the post ITSELF: `photo`, `video`,
    `animated_gif`, or several. `None` means the document could not be read
    and nothing is being claimed; an empty set means a post carrying no media
    at all, which is a real answer and a different one.

    `mediaDetails` IS THE POST'S OWN, and the media of a post it QUOTES are
    not in it. That distinction is the entire reason this exists. yt-dlp does
    not make it and cannot be asked to: it has no image support, so "is there
    media here" means "is there a video anywhere on this page", and a picture
    post quoting a video post answers yes. Reported as exactly that — linking
    the picture downloaded the quoted video.

    A SET AND NOT A BOOLEAN, because the cases are three rather than two. All
    photos is the road yt-dlp must not be asked about; anything moving is its
    road and always was; and a post carrying both is one where the photo road
    would silently drop the video, so it goes to yt-dlp like any other.
    """
    if not isinstance(doc, dict):
        return None
    out = set()
    for m in (doc.get("mediaDetails") or []):
        if isinstance(m, dict) and m.get("type"):
            out.add(str(m["type"]))
    return out


def x_thin(doc: dict | None) -> bool:
    """True when the document in hand is NO ANSWER, rather than an answer of
    nothing.

    THE DISTINCTION B54 MISSED. The up-front ask is brief and single-token,
    and roughly one post in twenty comes back as a 200 carrying incomplete
    JSON — a dict, no `mediaDetails`, nothing anybody here reads. It is not a
    tombstone, so `_x_status` hands it back; `x_own_media` then answers with
    an empty set, which is falsy, so the photo road is correctly skipped. What
    was NOT correct is the road after it: re-asking only when `xdoc is None`
    reads such a document as "asked and answered", and a picture post whose
    first ask was thin ends up reporting yt-dlp's missing video.

    SO THE GUARD IS ABOUT WHAT THE DOCUMENT SAYS, not whether one exists.
    `mediaDetails` and `entities.hashtags` are the two things read out of a
    post anywhere in this file; a document with neither has told us nothing
    we asked for.

    A GENUINE TEXT-ONLY POST WITH NO TAGS IS THIN BY THIS TEST and will be
    asked for a second time on the failure road. That is one extra request on
    a job that has already failed, which is the cheap side of this trade — the
    expensive side is the one that was shipped.
    """
    if not isinstance(doc, dict):
        return True
    return not doc.get("mediaDetails") and not (doc.get("entities") or {}).get("hashtags")


def x_pictures_in(doc: dict | None, url: str) -> tuple[list[str], str | None]:
    """Every picture on a post already in hand, biggest size -- or why not.

    `([], None)` is "no answer", not "no pictures", and the difference is the
    point: the caller keeps yt-dlp's own words for the failure rather than
    replacing a real diagnosis with this one's silence.
    """
    if not doc:
        return [], None
    pics = []
    for m in (doc.get("mediaDetails") or []):
        if isinstance(m, dict) and m.get("type") == "photo":
            got = _x_orig(m.get("media_url_https"))
            if got:
                pics.append(got)
    if not pics:
        return [], None
    #  One picture is the common case and simply works. Several is a question
    #  only the person who pasted it can answer, and taking the first silently
    #  would file one of four with nothing afterwards to say a choice was made.
    #  Tapping the picture you want is the gesture that works on a phone, and
    #  it puts the answer in the address.
    m = _X_PHOTO_RE.search(urllib.parse.urlparse(url).path)
    want = int(m.group(1)) if m else None
    if want and 1 <= want <= len(pics):
        return [pics[want - 1]], None
    if len(pics) > 1:
        return [], (f"that post has {len(pics)} pictures on it — open the one "
                    f"you want and paste that link instead (it ends /photo/2)")
    return pics, None


def x_pictures(url: str) -> tuple[list[str], str | None]:
    """The pictures on a post, fetching it first. One call, for callers that
    want nothing else out of the document."""
    return x_pictures_in(x_post(url), url)


def probe_duration(config: dict, url: str) -> float | None:
    """Seconds, or None when the host will not say."""
    try:
        r = _ytdlp_run(config, ["--no-warnings", "--no-playlist", "--skip-download",
                                "--print", "%(duration)s", url], 90)
    except subprocess.TimeoutExpired:
        return None
    if r.returncode != 0:
        return None
    raw = (r.stdout or "").strip().splitlines()
    try:
        return float(raw[-1]) if raw and raw[-1] not in ("NA", "None", "") else None
    except ValueError:
        return None


def file_duration(path: str) -> float | None:
    """What ffprobe makes of what actually arrived."""
    try:
        r = _run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                  "-of", "default=nw=1:nk=1", path], 60)
        return float((r.stdout or "").strip()) if r.returncode == 0 else None
    except (subprocess.TimeoutExpired, ValueError, FileNotFoundError):
        return None


def _direct_ext(url: str) -> str:
    """What to call a directly-downloaded file, from the URL alone.

    The archive names the file after the snippet using this extension, so a
    wrong answer here is a wrong name on disk forever — which is why the old
    one-liner's `.mp4` fallback mattered: it was right for Discord, where the
    filename is in the path, and wrong for every host that does not put it
    there.

    `pbs.twimg.com` is that host. Twitter serves a picture from a path with no
    extension at all and says what it is in the query string
    (`/media/GxAbC?format=jpg&name=orig`), and from an older shape that puts
    the size after a colon (`/media/GxAbC.jpg:large`) — which `splitext` reads
    as the extension `.jpg:large`. Both are handled here rather than at the
    call site, because "what is this file" is one question however the host
    chooses to answer it.
    """
    u = urllib.parse.urlparse(url)
    # `.jpg:large` -> `.jpg`. Harmless anywhere a colon does not appear.
    ext = os.path.splitext(u.path)[1].lower().split(":")[0][:8]
    if ext in KEEP_EXT:
        return ext
    # Nothing usable in the path: ask the query string.
    fmt = (urllib.parse.parse_qs(u.query).get("format") or [""])[0].lower()
    fmt = "." + re.sub(r"[^a-z0-9]", "", fmt)[:8]
    if fmt == ".jpeg":
        fmt = ".jpg"
    return fmt if fmt in KEEP_EXT else ".mp4"


def _booru_site(host: str) -> dict | None:
    """The entry for this host, or None. Matched on a dot boundary."""
    h = (host or "").lower().rstrip(".")
    for name, spec in BOORU.items():
        if h == name or h.endswith("." + name):
            return spec
    return None


def _booru_key(config: dict, spec: dict) -> str:
    """`&api_key=…&user_id=…` for a site that needs one, else ``""``."""
    name = spec.get("key")
    if not name:
        return ""
    pair = (setting(config, "archive_booru_keys") or {}).get(name) or {}
    k = str(pair.get("api_key") or "").strip()
    u = str(pair.get("user_id") or "").strip()
    if not (k and u):
        return ""
    q = urllib.parse.quote
    return f"&api_key={q(k)}&user_id={q(u)}"


def _booru_tag_rows(body: bytes) -> list[dict]:
    """The tag rows out of whichever envelope they came in.

    `json=1` IS A REQUEST AND NOT A PROMISE on this endpoint: gelbooru honours
    it, rule34.xxx and safebooru answer XML regardless. Same rows either way.
    """
    try:
        doc = json.loads(body)
    except Exception:                            # noqa: BLE001
        try:
            root = ET.fromstring(body.decode("utf-8", "replace"))
        except Exception:                        # noqa: BLE001
            return []
        return [dict(e.attrib) for e in root.iter("tag")]
    if isinstance(doc, dict):
        doc = doc.get("tag", doc)
    if isinstance(doc, dict):
        doc = [doc]
    return [r for r in doc if isinstance(r, dict)] if isinstance(doc, list) else []


def _booru_kinds(spec: dict, names: list, timeout: int, auth: str) -> dict:
    """`{tag name: namespace}` from the site's tag endpoint, as far as it got.

    A NAME NOBODY COULD KIND IS NOT A FAILURE: it travels as `general` and
    the archive parks it if its own table disagrees, which is the safe end of
    that. So every error here is swallowed on purpose — the fetch itself is
    not at stake.
    """
    tmpl = spec.get("tags")
    table = BOORU_TYPE.get(spec.get("engine")) or {}
    drop = BOORU_DROP.get(spec.get("engine")) or set()
    if not tmpl or not names:
        return {}
    if spec.get("engine") == "gelbooru":
        step = BOORU_NAMES_PER_ASK
        batches = [" ".join(names[i:i + step])
                   for i in range(0, len(names), step)]
    else:
        batches = list(names)
    out = {}
    for batch in batches:
        api = tmpl.format(names=urllib.parse.quote(batch)) + auth
        req = urllib.request.Request(api, headers={
            "user-agent": BOORU_UA, "accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                rows = _booru_tag_rows(r.read())
        except Exception:                        # noqa: BLE001
            continue
        for row in rows:
            name = str(row.get("name") or "")
            ty = row.get("type")
            if isinstance(ty, str) and ty.strip().lstrip("-").isdigit():
                ty = int(ty)
            if not name or not isinstance(ty, int):
                continue
            out[name] = "" if ty in drop else table.get(ty, "general")
    return out


def _booru_post(url: str, spec: dict, timeout: int, config: dict | None = None):
    """`(media_url, ext, handles, keys, error)` for one booru post.

    ONE REQUEST AND NO RETRY. A post that answers 403 or 404 is a fact to
    report, not a thing to grind on — and a booru that is rate-limiting this
    worker wants fewer requests, not the same number again.
    """
    #  `/posts/<id>` is danbooru's and `/post/show/<id>` is Moebooru's, which
    #  konachan and yande.re both are. Written now rather than when the second
    #  site arrives: the regex is the cheap half and a second one would be a
    #  second thing to find.
    u = urllib.parse.urlparse(url)
    m = re.search(r"/posts?(?:/show)?/(\d+)", u.path)
    #  Gelbooru's family puts it in the query instead: `index.php?...&id=N`.
    pid = m.group(1) if m else (
        urllib.parse.parse_qs(u.query).get("id") or [""])[0]
    if not pid.isdigit():
        return (None, None, [], [], "that address has no post number in it")
    auth = _booru_key(config or {}, spec)
    api = spec["api"].format(id=pid) + auth
    req = urllib.request.Request(api, headers={
        "user-agent": BOORU_UA, "accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            doc = json.loads(r.read())
    except urllib.error.HTTPError as e:
        return (None, None, [], [], f"the site answered {e.code} for that post")
    except Exception as e:                       # noqa: BLE001
        return (None, None, [], [], f"{type(e).__name__}: {e}"[:200])

    #  Some of this family answer with a list of one, and gelbooru wraps that
    #  list in a `post` key.
    if isinstance(doc, dict) and isinstance(doc.get("post"), list):
        doc = doc["post"][0] if doc["post"] else {}
    if isinstance(doc, list):
        doc = doc[0] if doc else {}
    if not isinstance(doc, dict) or not doc:
        return (None, None, [], [], "the site answered with nothing about that post")
    if doc.get("is_deleted") or doc.get("is_banned"):
        return (None, None, [], [], "that post has been deleted on the site")

    media = (doc.get("file_url") or "").strip()
    if not media:
        #  THE ONE REFUSAL WORTH SPELLING OUT. Danbooru withholds the file
        #  address from an anonymous caller on some posts; the tags came back
        #  fine and the bytes are simply not on offer. Anything vaguer here
        #  would report as a network fault and send somebody looking in the
        #  wrong place.
        return (None, None, [], [],
                "the site did not give a file address for that post "
                "(it may need an account)")
    #  See `files` in BOORU: the address came from the SITE, so where it is
    #  allowed to point is this worker's decision and not the site's.
    parts = urllib.parse.urlparse(media)
    mh = (parts.hostname or "").lower()
    if parts.scheme != "https" or not (mh == spec["files"]
                                       or mh.endswith("." + spec["files"])):
        return (None, None, [], [],
                f"that post's file is at {mh or 'nowhere'}, which is not {spec['files']}")

    ext = "." + (doc.get("file_ext")
                 or media.split("?")[0].rsplit(".", 1)[-1] or "bin").lower()
    #  `ns:tag` is how the archive is told a category — see `readContentKey`
    #  over there. The underscores stay: it slugifies, and the raw word is
    #  what an alias is keyed on. The ARTIST is not among them: it travels in
    #  `handles`, because over there an artist has its own table and its own
    #  alias road.
    if spec.get("engine", "danbooru") == "danbooru":
        handles = [t for t in (doc.get("tag_string_artist") or "").split() if t]
        keys = [f"{ns}:{t}" for field, ns in BOORU_NS.items()
                for t in (doc.get(field) or "").split() if t]
        return (media, ext, handles, keys, None)

    #  ONE FLAT LIST AND A SECOND REQUEST FOR WHAT IS IN IT. These engines
    #  group their tags in the rendered page and not in the post's answer, so
    #  the categories come from the tag endpoint or not at all.
    flat = [t for t in str(doc.get("tags") or "").split() if t]
    kinds = _booru_kinds(spec, flat, timeout, auth)
    handles = [t for t in flat if kinds.get(t) == "artist"]
    keys = [f"{kinds.get(t) or 'general'}:{t}" for t in flat
            if kinds.get(t) != "artist" and kinds.get(t, "general") != ""]
    return (media, ext, handles, keys, None)


def _direct_download(url: str, dest: str, max_bytes: int, timeout: int,
                     headers: dict | None = None) -> str | None:
    """A plain https GET with a hard byte ceiling. Returns an error, or None.

    Streamed in chunks and stopped at the cap rather than read into memory:
    the cap is what makes an unbounded url safe to pull at all, and a Discord
    attachment can be anything somebody dropped in a channel.
    """
    #  `headers` is how a host that wants a Referer gets one — pximg and
    #  gelbooru both do, and that is a header rather than a browser.
    req = urllib.request.Request(url, headers={"user-agent": "ls-rec/jobs",
                                               **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            declared = r.headers.get("content-length")
            if declared and declared.isdigit() and int(declared) > max_bytes:
                return f"that is {_mb(int(declared))}; the cap is {_mb(max_bytes)}"
            got, deadline = 0, time.time() + timeout
            with open(dest, "wb") as f:
                while True:
                    if time.time() > deadline:
                        return "the download took too long"
                    chunk = r.read(1 << 20)
                    if not chunk:
                        break
                    got += len(chunk)
                    if got > max_bytes:
                        return f"it went past {_mb(max_bytes)} while downloading"
                    f.write(chunk)
    except Exception as e:
        return f"{type(e).__name__}: {e}"[:300]
    return None


def _scraps(q: str, job_id: str) -> None:
    for f in glob.glob(os.path.join(q, f"{PART}{job_id}*")):
        try:
            os.remove(f)
        except OSError:
            pass


def do_fetch(config: dict, job: dict):
    """A url into quarantine. Returns (status, result_path, error, findings).

    The findings are the post's own words, when it had any: the archive matches
    them against a table an editor wrote and tags the row accordingly. Facts
    and not a verdict -- this worker does not know what `#artcoholic` means and
    should not.
    """
    url = str(job.get("url") or "").strip()
    snip = str(job.get("snippet_id") or "").strip()
    q = quarantine_dir(config)
    # The host first, before anything about this end. It is the check that
    # decides whether the url may be touched at all, and its answer is the one
    # the person who pasted the link needs to read — a malformed job should not
    # be able to mask a refused host with a complaint about itself.
    host = allowed_host(config, url)
    if not host:
        # Named, because "not allowed" without saying what was not allowed is
        # not something anybody can act on.
        shown = (urllib.parse.urlparse(url).hostname or url)[:80]
        return ("failed", None, f"{shown} is not on this recorder's allowlist")

    if not q or not os.path.isdir(q):
        return ("failed", None, "this worker has nowhere to put it")
    if not snip or not re.fullmatch(r"[0-9A-Za-z]{1,64}", snip):
        return ("failed", None, "the job does not name a snippet this worker can name a file after")

    max_bytes = int(setting(config, "archive_fetch_max_mb")) * 1048576
    max_s = int(setting(config, "archive_fetch_max_s"))
    timeout = int(setting(config, "archive_fetch_timeout_s"))
    stem = os.path.join(q, f"{PART}{job['id']}")
    _scraps(q, job["id"])

    #  The post, if this is one, fetched at most once however many readers it
    #  has. See `x_post`.
    xdoc = None

    try:
        #  ── WHAT THIS POST ITSELF HAS, ASKED BEFORE ANY DOWNLOADER ───────
        #  Not an optimisation: it is the only way to tell a picture post
        #  apart from a picture post that QUOTES a video, and asked after the
        #  fact there is nothing to tell them apart WITH — yt-dlp will have
        #  already succeeded on the quoted video. See `x_own_media`.
        #  THE SAME DOCUMENT THE HASHTAGS ALREADY NEEDED, so this is a reorder
        #  and not a new request: it was fetched on the success path and on
        #  the failure path before, just too late to decide anything.
        #  BRIEFLY, AND THE SAME EIGHT SECONDS THE HASHTAGS ASKED FOR. The
        #  first version made this patient on the grounds that a decision now
        #  rests on it — and that is the wrong trade, because the cost of not
        #  getting an answer here is not a wrong answer, it is the order this
        #  function had yesterday. A slow endpoint must not add forty seconds
        #  to every video pull to protect a case that will fall back
        #  correctly anyway. The patient ask is still down on the failure
        #  road, where it IS the last hope, and `x_thin` sends it there — a
        #  document that NAMES NOTHING is no answer, and reading one as an
        #  answer is what made a picture post report a missing video. See
        #  `x_thin`, which is B54's correction and not a tidy-up.
        #  AND NOT FOR A DIRECT HOST, which names a file rather than a post —
        #  `x_post` would answer None after parsing the path for a `/status/`
        #  that is not there, which is correct and is still a question worth
        #  not asking.
        #  What a booru said about the post, when it was one. Set in the
        #  branch below and read at the return: a fetch reports what it
        #  LEARNED as well as what it downloaded, and for a booru that is
        #  most of the point.
        source = None
        own = None
        if _is_x(host) and host not in DIRECT_HOSTS:
            xdoc = x_post(url, timeout=8, tries=1)
            own = x_own_media(xdoc)

        booru = _booru_site(host)
        if booru:
            #  THE POST'S OWN WORDS, ASKED FOR FIRST AND REPORTED WHATEVER
            #  HAPPENS NEXT. A booru post page is neither a video page nor a
            #  direct file — yt-dlp downloads HTML from it and the plain GET
            #  road downloads the same HTML — so the API is the only road,
            #  and the API is also where the metadata is. That is the whole
            #  reason this branch exists: a direct file url already worked
            #  and arrived with nothing attached to it.
            media, ext, handles, keys, why = _booru_post(url, booru, timeout,
                                                         config)
            if why:
                return ("failed", None, why)
            tmp = stem + (ext if ext in KEEP_EXT else _direct_ext(media))
            #  The post page as the Referer, because it is true and because
            #  the next site along will want one.
            err = _direct_download(media, tmp, max_bytes, timeout,
                                   headers={"referer": url})
            if err:
                return ("failed", None, err)
            #  NO `site` IN THIS. The archive decides whose namespace these
            #  words are in, from the address it stored itself — see
            #  `siteOfHost` over there. A worker that named the site would be
            #  claiming something it was told by a url somebody pasted.
            source = {"handles": handles, "keys": keys}
        elif host in DIRECT_HOSTS:
            # No page to parse and no duration to ask for: the ceiling is
            # bytes, and the duration is checked once the file is here.
            tmp = stem + _direct_ext(url)
            err = _direct_download(url, tmp, max_bytes, timeout)
            if err:
                return ("failed", None, err)
        elif own and own <= {"photo"}:
            #  THE POST IS PICTURES, SO YT-DLP IS NEVER ASKED. It would answer
            #  about the quoted post and be believed, which is the bug this
            #  branch exists for. `x_pictures_in` still decides WHICH picture
            #  — a post with four of them wants the one that was tapped, and
            #  that rule has not moved.
            pic, why = x_pictures_in(xdoc, url)
            if why:
                return ("failed", None, why)
            if not pic:
                #  The document named photos and then listed none this worker
                #  could use. Saying so beats falling through to a downloader
                #  that will come back talking about videos.
                return ("failed", None, "that post's pictures could not be read")
            tmp = stem + _direct_ext(pic[0])
            err = _direct_download(pic[0], tmp, max_bytes, timeout)
            if err:
                return ("failed", None, err)
        else:
            secs = probe_duration(config, url)
            if secs and secs > max_s:
                return ("failed", None,
                        f"that is {_mmss(secs)} long; the cap is {_mmss(max_s)}")
            args = [
                "--no-warnings", "--no-playlist", "--no-progress",
                # Nothing above 1080p: the archive re-encodes everything it
                # keeps, and pulling 4K to throw the pixels away is minutes of
                # somebody's bandwidth for no difference on screen.
                "-f", "bv*[height<=1080]+ba/b[height<=1080]/b",
                "--merge-output-format", "mp4",
                # Belt to the probe's braces, for a host that reports a size
                # but no duration.
                "--max-filesize", f"{max_bytes}",
                "-o", stem + ".%(ext)s", url]
            r = _ytdlp_run(config, args, timeout)
            #  The second ask, and the whole of the X fix. yt-dlp reaches the
            #  embed endpoint by itself only on an HTTP 429 and re-raises every
            #  other failure, so the road that would have worked is never taken
            #  for the failures that actually happen. Asking for it by name
            #  costs one more process on a download that has already failed.
            if r.returncode != 0 and _is_x(host):
                r = _ytdlp_run(
                    config, ["--extractor-args", "twitter:api=syndication"] + args, timeout)
            if r.returncode != 0:
                said = (_tail(r.stderr) or _tail(r.stdout)
                        or f"yt-dlp exited {r.returncode}")
                #  Nothing found a video, which on X is as likely to mean the
                #  post has PICTURES on it as that anything went wrong. That is
                #  a question yt-dlp cannot answer -- it has no image support
                #  at all -- and the embed endpoint can.
                #  THIN, NOT MERELY ABSENT. The brief ask up top can answer
                #  with a document that says nothing at all, and `xdoc is
                #  None` read that as asked-and-answered — which skipped the
                #  one ask that was going to work. `or xdoc` keeps what we had
                #  when the second ask does no better, so this can only add.
                if _is_x(host) and x_thin(xdoc):
                    xdoc = x_post(url) or xdoc
                pic, why = x_pictures_in(xdoc, url) if xdoc else ([], None)
                if why:
                    return ("failed", None, why)
                if not pic:
                    #  WHICH SENTENCE, decided here rather than left to
                    #  `_explain`. Two asks of the embed endpoint have already
                    #  happened above, and it answers for an ordinary post and
                    #  comes back empty for the NSFW, age-gated, protected and
                    #  deleted ones -- see the block at the top of this
                    #  section, which says so. So a document STILL thin is not
                    #  "there is no video on that post", it is "this post is
                    #  not visible from here", and saying the first was S36.
                    if _is_x(host) and x_thin(xdoc):
                        #  WHAT THE PERSON UPLOADING NEEDS TO KNOW, and
                        #  nothing else. The old sentence explained the embed
                        #  endpoint, the four reasons X hides a post and how
                        #  to copy an image address — true, and none of it
                        #  theirs to act on: the row is kept, the placeholder
                        #  stands in, and an editor fetches the bytes.
                        return ("failed", None,
                                "Some media from NSFW posts on X might not "
                                "show immediately. Your post is recorded and "
                                "will be published once reviewed.")
                    return ("failed", None, _explain(said))
                tmp = stem + _direct_ext(pic[0])
                err = _direct_download(pic[0], tmp, max_bytes, timeout)
                if err:
                    return ("failed", None, err)
            else:
                found = sorted(glob.glob(stem + ".*"), key=os.path.getsize, reverse=True)
                if not found:
                    # --max-filesize aborts by writing nothing at all, which is
                    # otherwise indistinguishable from a silent success.
                    return ("failed", None, f"nothing came back — it may be over {_mb(max_bytes)}")
                tmp = found[0]
                for extra in found[1:]:
                    try:
                        os.remove(extra)
                    except OSError:
                        pass
                #  The video arrived, so nothing here needs the embed endpoint
                #  -- except the post's words, which are a bonus on a job that
                #  has already succeeded. One try and a short timeout: the
                #  next job should not wait on a nicety.
                #  The same correction on the bonus road: a thin document
                #  means the hashtags were never read either, and asking
                #  again costs one brief request on a job that has already
                #  succeeded.
                if _is_x(host) and x_thin(xdoc):
                    xdoc = x_post(url, timeout=8, tries=1) or xdoc

        ext = os.path.splitext(tmp)[1].lower()
        if ext not in KEEP_EXT:
            return ("failed", None, f"that came back as {ext or 'something with no extension'}")
        got = os.path.getsize(tmp)
        if got == 0:
            return ("failed", None, "the file came back empty")
        if got > max_bytes:
            return ("failed", None, f"it is {_mb(got)}; the cap is {_mb(max_bytes)}")

        # The second look, for every host that would not say up front. ffprobe
        # missing is not a reason to refuse — the archive probes this file
        # again a second later and has the last word on it either way.
        secs = file_duration(tmp)
        if secs and secs > max_s + 1:
            return ("failed", None, f"that is {_mmss(secs)} long; the cap is {_mmss(max_s)}")

        # Named after the snippet, which is what the archive names an upload
        # too. The name comes from the job rather than from the url, so a
        # remote title can never become a filename here.
        final = f"{snip}{ext}"
        dest = resolve_name(q, final, bare=True)
        if not dest:
            return ("failed", None, "could not name the file safely")
        os.replace(tmp, dest)
        tags = x_hashtags(xdoc)
        #  The WORDS and not a count. A count of zero and a count of three that
        #  matched nothing are different problems, and the one line in the log
        #  is where that gets noticed.
        logger.info(f"fetch {host}: {final}, {_mb(got)}"
                    + (f", {_mmss(secs)}" if secs else "")
                    + (f", hashtags: {','.join(tags)}" if tags else
                       (", no hashtags" if xdoc else "")))
        #  Four only when there is something to say. `handle` answers in three
        #  and the loop pads it, so a post with no hashtags on it reports
        #  exactly what it did before.
        if source:
            #  THE COUNT IN THE LOG AND THE WORDS IN THE REPORT. A booru post
            #  carries thirty-odd tags; the log line is read by a person and
            #  the report is read by the archive.
            logger.info(f"fetch {host}: {final}, {_mb(got)}, "
                        f"{len(source['handles'])} artist, {len(source['keys'])} tags")
            return ("done", final, None, {"source": source})
        return ("done", final, None, {"hashtags": tags}) if tags else ("done", final, None)

    except subprocess.TimeoutExpired:
        return ("failed", None, f"it was still going after {timeout // 60} minutes")
    finally:
        _scraps(q, job["id"])


# ══════════════════════════════════════════════════════════════════════════
#  THE LOOP
# ══════════════════════════════════════════════════════════════════════════

def probe_file(path: str) -> dict:
    """Everything ffprobe will say about a file, in one call.

    One call rather than one per field: this runs over every capture on a
    stream and ffprobe is the slow part. A file that will not probe returns an
    empty dict — the archive writes nothing for what is not in it, so "could
    not read it" and "read it and it was empty" stay different answers.
    """
    try:
        r = _run(["ffprobe", "-v", "error", "-show_entries",
                  "format=duration,format_name:stream=codec_type,codec_name,"
                  "width,height,avg_frame_rate",
                  "-of", "json", path], 120)
        if r.returncode != 0:
            return {}
        doc = json.loads(r.stdout or "{}")
    except (subprocess.TimeoutExpired, ValueError, FileNotFoundError,
            json.JSONDecodeError):
        return {}

    fmt = doc.get("format") or {}
    out: dict = {}
    try:
        out["file_duration_s"] = int(round(float(fmt["duration"])))
    except (KeyError, TypeError, ValueError):
        pass
    if fmt.get("format_name"):
        # "mov,mp4,m4a,3gp,3g2,mj2" — the first is the one anyone means.
        out["container"] = str(fmt["format_name"]).split(",")[0]

    vid = next((s for s in doc.get("streams", []) if s.get("codec_type") == "video"), None)
    aud = next((s for s in doc.get("streams", []) if s.get("codec_type") == "audio"), None)
    if vid:
        if vid.get("codec_name"):
            out["video_codec"] = str(vid["codec_name"])
        for k in ("width", "height"):
            if isinstance(vid.get(k), int):
                out[k] = vid[k]
        # "30000/1001", which is 29.97 and not 30. Kept as the float it is.
        fr = str(vid.get("avg_frame_rate") or "")
        if "/" in fr:
            try:
                n, d = fr.split("/")
                if float(d):
                    out["fps"] = round(float(n) / float(d), 3)
            except (ValueError, ZeroDivisionError):
                pass
    if aud and aud.get("codec_name"):
        out["audio_codec"] = str(aud["codec_name"])
    out["has_audio"] = 1 if aud else 0
    return out


def do_rescan(config: dict, job: dict):
    """Re-read a stream from its files and its links.

    Returns (status, result_path, error, findings). The findings are per
    capture and keyed by the id the archive sent, so nothing here has to guess
    which row it is talking about.

    `alive` is reported ONLY on a definite answer. `ok` means the platform
    served it; `gone` means the platform said it is not there any more. A probe
    that merely failed — no network, a bot check, a timeout — reports no
    `alive` at all, and the archive leaves the column exactly as it found it.
    That asymmetry is the whole design: a takedown noticed late costs a stale
    badge, and a bot check read as a takedown marks a living VOD dead.
    """
    pay = job.get("payload") or {}
    caps = pay.get("captures") or []
    if not isinstance(caps, list) or not caps:
        return ("failed", None, "the archive named no captures to look at", None)
    m = media_root(config)

    out = []
    for c in caps:
        cid = str(c.get("id") or "")
        if not cid:
            continue
        found: dict = {"id": cid}

        rel = c.get("video_path")
        if rel:
            # Resolved against this worker's own media root and refused if it
            # escapes — same discipline as promote, in the other direction.
            path = resolve_name(m, rel)
            if not path:
                found["note"] = "that path is outside the media root"
            elif not os.path.isfile(path):
                found["note"] = "no file at that path"
            else:
                probed = probe_file(path)
                if probed:
                    found.update(probed)
                else:
                    found["note"] = "ffprobe would not read the file"

        url = c.get("url")
        if url and not allowed_host(config, url):
            # The same allowlist fetch runs on, for the same reason. The route
            # that makes these jobs builds the payload out of capture rows, so
            # in practice this never fires — which is exactly when a check is
            # worth having, because the day it does fire is the day something
            # else learned to write a payload.
            found["note"] = (found.get("note", "") + " this worker will not "
                             "probe that host").strip()
            url = None
        if url:
            data, why = ls_common.ytdlp_probe(config, url, with_reason=True)
            if why == "ok" and data is not None:
                found["alive"] = 1
                # The platform's own length, which is not the file's and is not
                # written as one. Reported so a human can see the two disagree.
                if data.get("duration"):
                    try:
                        found["remote_duration_s"] = int(round(float(data["duration"])))
                    except (TypeError, ValueError):
                        pass
                # AND WHEN IT BEGAN, which is the number this probe went and
                # got and then threw away. `stream_start_epoch(data)` reads
                # `release_timestamp` -- the platform's own word for when the
                # broadcast started, second-accurate, and rank 80 in the
                # witness table under a slot nothing has ever filled.
                #
                # On an entry whose recording was pulled rather than made
                # here, this is the ONLY witness there will ever be to that
                # number: no recorder dump, no log, no live chat. Without it
                # the filename answers -- a minute-accurate stamp about when
                # a FILE was written -- and the broadcast start and the
                # recording start come out as the same number from the same
                # source, one of which is a guess wearing the other's clothes.
                start = ls_common.stream_start_epoch(data)
                if start:
                    found["remote_start_wall"] = int(start)
                if isinstance(data.get("title"), str) and data["title"].strip():
                    found["remote_title"] = data["title"].strip()[:300]
            elif why == "gone":
                found["alive"] = 0
            else:
                # offline / failed. Nothing is claimed about the video.
                found["note"] = (found.get("note", "") + f" probe: {why}").strip()

        if len(found) > 1:
            out.append(found)

    if not out:
        return ("failed", None, "nothing could be read for any capture", None)
    n_alive = sum(1 for x in out if "alive" in x)
    logger.info(f"rescan {str(pay.get('stream_id', '?'))[:8]}: "
                f"{len(out)} capture(s), {n_alive} answered on liveness")
    return ("done", None, None, {"captures": out})


# ══════════════════════════════════════════════════════════════════════════
#  HARVEST
# ══════════════════════════════════════════════════════════════════════════

# Hosts this worker will read a description from. Narrower than the fetch
# allowlist on purpose: fetch pulls a video somebody linked, harvest copies
# TEXT into the archive under somebody's licence, and the set of places that
# is defensible from is small and known. Fandom is CC-BY-SA, which is why the
# archive stores the url alongside whatever comes back.
WIKI_HOSTS = ("wikipedia.org", "fandom.com", "wikia.org")

# The catalogue, and the one host its pictures come from. Two tuples and not
# one: the archive hands over an `art_url` it got from a search, and this end
# is what decides whether it will go there. Same rule as everywhere else in
# this file — the archive's copy of an allowlist is a courtesy to whoever is
# pasting, and this copy is the rule.
IGDB_API = "https://api.igdb.com/v4/games"
IGDB_ART_HOSTS = ("images.igdb.com",)
# A cover is tens of kilobytes. The cap is here so a redirect to something
# else cannot become this worker's disk problem.
POSTER_CAP = 8 << 20

# ── WHAT A POSTER MAY BE, AND WHAT IT IS THEREFORE CALLED ──────────────────
#
# The same four the archive's own `POSTER_KINDS` can serve, in the same order,
# and this worker was two of them. That asymmetry was invisible for as long as
# IGDB was the only catalogue — it serves JPEG and nothing else — and it
# became the whole feature the day a second one arrived:
# `static.wikia.nocookie.net` answers WEBP whatever you ask it for. Measured
# against the live CDN with four different header sets, scaled and unscaled:
# `image/webp` every time, `Accept: image/png,image/jpeg` included.
#
# THE EXTENSION COMES FROM HERE AND NOWHERE ELSE. The archive mints the name —
# a ULID, because names in the media tree are its to mint — and it has to do
# that BEFORE anyone has seen a byte, so the extension it guesses is a guess.
# This keeps the archive's stem and corrects its extension, and the path that
# comes back is the path that was written. `harvestLanded` at the other end
# matches on the stem for exactly this reason.
#
# A file named for what it is rather than for what its sender claimed is also
# the only safe thing to serve: the archive serves by extension, so a WEBP
# called `.png` would go out as `image/png`.
POSTER_MAGIC = (
    (b"\x89PNG\r\n\x1a\n", ".png"),
    (b"\xff\xd8", ".jpg"),
    # RIFF, four bytes of length, THEN the format — a prefix test alone takes
    # any RIFF container, and a .wav would pass as a picture.
    (None, ".webp"),
    (b"GIF87a", ".gif"),
    (b"GIF89a", ".gif"),
)


def _poster_ext(blob: bytes):
    """The extension these bytes deserve, or None if it is not a picture."""
    for magic, ext in POSTER_MAGIC:
        if magic is None:
            if len(blob) >= 12 and blob[:4] == b"RIFF" and blob[8:12] == b"WEBP":
                return ext
        elif blob.startswith(magic):
            return ext
    return None

IGDB_FIELDS = ("name,slug,summary,first_release_date,game_type,"
               "cover.image_id,platforms.abbreviation,url,total_rating_count")

# ══════════════════════════════════════════════════════════════════════════
#  THE VTUBER WIKI
# ══════════════════════════════════════════════════════════════════════════
#
# A second catalogue, because the first one has no people in it. Asking IGDB
# for `Tenma Maemi` returns games, and asking this wiki for `Darkwood` answers
# `missingtitle` — they do not overlap at all, which is why the archive now
# picks the source rather than this worker guessing from the name.
#
# TWO REQUESTS FOR A WHOLE LOOKUP, and getting there took three probes against
# the live site:
#
#   · `prop=extracts` IS NOT INSTALLED HERE. Fandom answers "Unrecognized
#     value for parameter prop: extracts" and ignores exintro/explaintext.
#     That is the route `_harvest_wiki` below takes, and it is why reading
#     this wiki with that function returns nothing — it works against
#     Wikipedia and silently finds no text here.
#   · `action=parse&section=0` renders the lead, but the lead section of a
#     VTuber page is a hatnote, a tab bar and an infobox — the prose is in
#     there but behind a nested `portable-infobox`, and it is one request PER
#     PAGE, so eight candidates is eight requests at somebody else's expense.
#   · `prop=revisions&rvsection=0` hands back the raw wikitext for up to
#     FIFTY titles in one request, and that text carries the lead paragraph
#     AND the infobox. So: one search, one read.
#
# `prop=pageimages` does work, and returns a portrait for every hit. The
# infobox's own `image1` is not used: on at least one live page it is a
# `<gallery>` block rather than a filename.
# ══════════════════════════════════════════════════════════════════════════
#  ANILIST
# ══════════════════════════════════════════════════════════════════════════
#
# The third catalogue, and the first one that answers two different questions
# from one endpoint: `Media(type: ANIME)` for a title and `Character` for a
# person in one. Which it asks is decided by the TAG'S KIND, which the archive
# now sends in the payload — the same name means different things on a
# `copyright` row and a `character` row, and only the archive knows which row
# the button was pressed on.
#
# GraphQL, so it is a POST with a JSON body and one request answers a whole
# lookup — no search-then-read like the wiki needs. No key and no auth for
# public reads. Measured against the live API: `X-RateLimit-Limit: 30` per
# minute, which at one request per lookup is not a ceiling anybody will reach
# by hand.
#
# Covers come from `s4.anilist.co` and are .jpg or .png depending on the
# entry — which is why the recorder names poster files from their bytes.
ANILIST_API = "https://graphql.anilist.co"
ANILIST_ART_HOSTS = ("s4.anilist.co",)
AL_PAGE = 6

# `sort: SEARCH_MATCH` is AniList's own relevance and is better than anything
# this worker could compute from a title; the only re-ordering below is to
# float an EXACT name, which it does not always do.
AL_MEDIA_Q = """
query ($q: String, $n: Int) { Page(perPage: $n) {
  media(search: $q, type: ANIME, sort: SEARCH_MATCH) {
    siteUrl format episodes averageScore
    title { romaji english native } synonyms
    description(asHtml: false)
    coverImage { extraLarge large }
    startDate { year }
    studios(isMain: true) { nodes { name } } } } }"""

AL_CHARA_Q = """
query ($q: String, $n: Int) { Page(perPage: $n) {
  characters(search: $q, sort: SEARCH_MATCH) {
    siteUrl
    name { full native alternative }
    image { large }
    description(asHtml: false)
    media(perPage: 3, sort: POPULARITY_DESC) { nodes { title { romaji english } } } } } }"""

VTUBER_API = "https://virtualyoutuber.fandom.com/api.php"
VTUBER_ART_HOSTS = ("static.wikia.nocookie.net",)
# Eight from the search, because this one is full-text and loose: asking for
# one person returns their Gallery subpage, their Discography subpage, and a
# few people who merely mention them. The filtering is below.
VT_SEARCH = 8
# Titles per wikitext request. The API's own ceiling is 50 for an
# unprivileged reader; we never approach it, and the constant is here so a
# future caller does not discover the limit by being refused.
VT_TITLES = 50

# `game_type`, and NOT the `category` this was first written against. category
# is deprecated and simply stops being returned, which does not read as an
# error — every row came back `None` and that looked exactly like "these are
# all ordinary games". An absent field reads as a benign default, so a check
# that trusts one is not a weak check, it is no check. Verified against live
# answers: game_type reuses the old numbering.
GAME_TYPE = {0: "main game", 1: "dlc", 2: "expansion", 3: "bundle",
             4: "standalone expansion", 5: "mod", 6: "episode", 7: "season",
             8: "remake", 9: "remaster", 10: "expanded", 11: "port",
             12: "fork", 13: "pack", 14: "update"}

# Cached, because an IGDB token is good for about sixty days and fetching one
# per job would be a second use of the credential per tag for nothing. Not
# trusted to an expiry though — a 401 clears it and the call is retried once,
# which is correct whatever the server decides the lifetime is.
_IGDB_TOK = {"tok": None, "at": 0.0}
_IGDB_TOK_TTL = 12 * 3600


def _fold(s: str) -> str:
    """For deciding whether two NAMES are the same, and nothing else.

    IGDB's `where name = "x"` is case-sensitive, so the tag `The World Ends
    With You` missed the catalogue's `The World Ends with You` over one letter
    and the answer came back labelled as a guess when it was the right row.
    NFKD then drop the combining marks, so Pokemon and Pokémon compare equal
    too.
    """
    d = unicodedata.normalize("NFKD", (s or "").casefold())
    return "".join(c for c in d if not unicodedata.combining(c)).strip()


def _igdb_token(config: dict, *, force: bool = False) -> str | None:
    now_s = time.time()
    if not force and _IGDB_TOK["tok"] and now_s - _IGDB_TOK["at"] < _IGDB_TOK_TTL:
        return _IGDB_TOK["tok"]
    # IGDB authenticates through Twitch, so this is the credential the recorder
    # already holds and ls_common already knows how to exchange. No second
    # account, and no second copy of the grant flow.
    tok = ls_common.twitch_get_token(config)
    if tok:
        _IGDB_TOK.update(tok=tok, at=now_s)
    return tok


def _igdb(config: dict, body: str, *, retry: bool = True):
    """One Apicalypse POST. The body IS the query language, not JSON."""
    cid = config.get("igdb_client_id") or config.get("twitch_client_id")
    tok = _igdb_token(config)
    if not (cid and tok):
        return None
    req = urllib.request.Request(
        IGDB_API, data=body.encode("utf-8"), method="POST",
        headers={"user-agent": "ls-rec/jobs", "accept": "application/json",
                 "Client-ID": cid, "Authorization": f"Bearer {tok}"})
    try:
        with urllib.request.urlopen(req, timeout=25) as r:
            return json.loads(r.read(2 << 20).decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        if e.code == 401 and retry:
            # The cached token has expired or been revoked. One forced refresh
            # and one more go; a second 401 is a real answer.
            _igdb_token(config, force=True)
            return _igdb(config, body, retry=False)
        logger.warning("igdb HTTP %s: %s", e.code,
                       e.read().decode("utf-8", "replace")[:200] if hasattr(e, "read") else "")
        return None
    except Exception as e:
        logger.warning("igdb %s: %s", type(e).__name__, str(e)[:160])
        return None


def _wiki_api(url: str):
    """(api.php, page title) for a MediaWiki article url, or None.

    Both families put the article at /wiki/<Title> and expose the API at the
    site root — Fandom at /api.php, Wikipedia at /w/api.php. Anything that does
    not look like an article is refused rather than guessed at, because a guess
    here is a request to an arbitrary path on somebody else's host.
    """
    try:
        u = urllib.parse.urlparse(url)
    except ValueError:
        return None
    if u.scheme != "https":
        return None
    host = (u.hostname or "").lower().rstrip(".")
    if not any(host == h or host.endswith("." + h) for h in WIKI_HOSTS):
        return None
    parts = [p for p in (u.path or "").split("/") if p]
    if len(parts) < 2 or parts[-2] != "wiki":
        return None
    title = urllib.parse.unquote(parts[-1]).replace("_", " ")
    base = f"{u.scheme}://{u.netloc}"
    api = f"{base}/w/api.php" if host.endswith("wikipedia.org") else f"{base}/api.php"
    return (api, title)


def _get_json(url: str, timeout: int = 30):
    req = urllib.request.Request(url, headers={"user-agent": "ls-rec/jobs"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            # A wiki API answer is kilobytes. Reading unbounded is how a
            # redirect to something else becomes this worker's problem.
            return json.loads(r.read(2 << 20).decode("utf-8", "replace"))
    except Exception as e:
        logger.warning("harvest GET failed: %s: %s", type(e).__name__, str(e)[:160])
        return None


# ── wikitext, because this wiki serves no extracts ─────────────────────────
#
# Lossy on purpose and nothing here fetches anything. Tested against real
# section-0 text from live pages (test_vtuber.py), which is the only kind of
# fixture worth having here: the two shapes this feature was shelved over were
# both "what the wiki actually returns is not what we assumed".

# What goes under a candidate's name to tell twins apart, in the order it
# reads. `affiliation` is the one that earns its place — several people on
# this wiki share a given name and almost none share an agency.
VT_META = ("affiliation", "debut_date", "gender")


def _tpl_end(s: str, i: int) -> int:
    r"""Index just past the `}}` closing the `{{` at `i`, or len(s).

    Balanced, and that is not fussiness: the Character template on a real page
    contains `<ref>{{link|url=...}}</ref>` inside its fields, so a non-greedy
    `\{\{.*?\}\}` ends at the first INNER `}}` and leaves half an infobox
    looking like prose.
    """
    depth, n = 0, len(s)
    while i < n:
        if s.startswith("{{", i):
            depth += 1
            i += 2
        elif s.startswith("}}", i):
            depth -= 1
            i += 2
            if depth == 0:
                return i
        else:
            i += 1
    return n


def _tpl_fields(body: str):
    """`|name = value` parts at the template's own depth.

    Splitting on `|` would cut inside `[https://x y]`, inside a nested
    `{{link|url=...}}` and inside `[[Page|text]]` — all three are in the first
    real page this was run against.
    """
    out, buf, depth, brack = [], [], 0, 0
    i, n = 0, len(body)
    while i < n:
        two = body[i:i + 2]
        if two in ("{{", "[["):
            depth += 1
            buf.append(two)
            i += 2
            continue
        if two in ("}}", "]]"):
            depth -= 1
            buf.append(two)
            i += 2
            continue
        c = body[i]
        if c == "[":
            brack += 1
        elif c == "]":
            brack -= 1
        if c == "|" and depth <= 0 and brack <= 0:
            out.append("".join(buf))
            buf = []
        else:
            buf.append(c)
        i += 1
    out.append("".join(buf))
    return out


# Order matters: refs and nowiki come out before templates, because a ref
# CONTAINS a template and removing the template first leaves `<ref></ref>`.
_VT_REF = re.compile(r"(?is)<ref\b[^>]*?/>|<ref\b.*?</ref>")
_VT_NOWIKI = re.compile(r"(?is)</?nowiki>")
_VT_GALLERY = re.compile(r"(?is)<gallery\b.*?</gallery>")
_VT_STRIKE = re.compile(r"(?is)<s>.*?</s>")
_VT_BR = re.compile(r"(?i)<br\s*/?>")
_VT_TAG = re.compile(r"(?s)<[^>]+>")
_VT_EXTLINK = re.compile(r"\[(?:https?:)?//[^\s\]]+\s+([^\]]*)\]")
_VT_BARELINK = re.compile(r"\[(?:https?:)?//[^\s\]]+\]")
_VT_WIKILINK = re.compile(r"\[\[([^\]\|]+)(?:\|([^\]]*))?\]\]")
_VT_QUOTES = re.compile(r"\'{2,5}")
_VT_SEPRUN = re.compile(r"(?:\s*·\s*){2,}")
_VT_FILE = re.compile(r"(?i)\[\[\s*(category|file|image)\s*:")


def _vt_plain(s: str) -> str:
    """Wikitext to something a person reads."""
    if not s:
        return ""
    s = _VT_REF.sub(" ", s)
    s = _VT_GALLERY.sub(" ", s)
    # Struck-through text is the wiki saying "not this any more" — one live
    # page gives a height as `<s>13 cm</s> 130 cm`. Keeping it seeds a
    # contradiction into a description nobody will re-read.
    s = _VT_STRIKE.sub(" ", s)
    s = _VT_NOWIKI.sub("", s)
    s = _VT_BR.sub(" · ", s)
    i = 0
    while True:
        j = s.find("{{", i)
        if j < 0:
            break
        s = s[:j] + " " + s[_tpl_end(s, j):]
        i = j
    s = _VT_EXTLINK.sub(r"\1", s)
    s = _VT_BARELINK.sub("", s)
    s = _VT_WIKILINK.sub(lambda m: (m.group(2) or m.group(1)), s)
    s = _VT_QUOTES.sub("", s)
    s = _VT_TAG.sub(" ", s)
    s = (s.replace("&nbsp;", " ").replace("&#160;", " ")
          .replace("&amp;", "&").replace("&quot;", '"'))
    s = re.sub(r"[ \t\u00a0]+", " ", s)
    # A struck value at the end of a field leaves `130 cm ·` behind: collapse
    # the runs and drop the ends rather than leaving punctuation standing in
    # for text that was deliberately removed.
    s = _VT_SEPRUN.sub(" · ", s)
    return s.strip(" ·\t\n")


def _vt_infobox(wikitext: str, name: str = "Character") -> dict:
    """The named template's fields, as plain text. {} if it has none."""
    m = re.search(r"\{\{\s*" + name + r"\s*[\|\n]", wikitext, re.I)
    if not m:
        return {}
    start = wikitext.rindex("{{", 0, m.end())
    body = wikitext[start + 2:_tpl_end(wikitext, start) - 2]
    # GALLERIES AND REFS COME OUT BEFORE THE FIELDS ARE SPLIT, not after.
    # Both contain bare `|` at the template's own depth — `<gallery>a.png|Main
    # </gallery>` is a real value of a real `image1` field — so splitting
    # first cuts a field in half and leaves the back of it looking like the
    # next field. Caught by the gallery fixture; the ref case is the same
    # shape and was only working by luck, because its pipes happened to sit
    # inside a `{{link}}` the depth counter was already tracking.
    body = _VT_GALLERY.sub(" ", _VT_REF.sub(" ", body))
    fields = {}
    for part in _tpl_fields(body)[1:]:          # [0] is the template's name
        if "=" not in part:
            continue
        k, _, v = part.partition("=")
        k = k.strip().lower()
        if k:
            fields[k] = _vt_plain(v)
    return fields


def _vt_lead(wikitext: str, cap: int = 1200) -> str:
    """The first real paragraph, every leading template walked past."""
    s = wikitext.lstrip()
    while s.startswith("{{"):
        s = s[_tpl_end(s, 0):].lstrip()
    for para in re.split(r"\n\s*\n", s):
        para = para.strip()
        # BY WHAT THE LINE IS, not by how long it is. A length floor was the
        # first rule here and it was wrong: a stub page whose whole lead is
        # "X is a Virtual YouTuber." is a lead, and it would have been thrown
        # away for exactly the tag that needs it most. The hatnotes it was
        # meant to catch are not paragraphs in wikitext at all — they are
        # templates, and the loop above has already walked past them.
        if not para or para.startswith(("==", "*", "#", "|", "!", "<gallery")):
            continue
        if _VT_FILE.match(para):
            continue
        text = _vt_plain(para)
        # Low enough to reject a stray word or a leftover separator, never a
        # sentence.
        if len(text) >= 12 and " " in text:
            return text[:cap]
    return ""


def _harvest_vtuber(config: dict, pay: dict):
    """Who the VTuber wiki has under a name. Never a verdict, always a list."""
    q = str(pay.get("q") or "").strip()[:120]
    if not q:
        return ("failed", None, "the job names nothing to look up", None)

    # 1. WHO IS THERE. Full-text search, so this is loose on purpose and the
    #    filtering happens below rather than in the query.
    hits = _get_json(VTUBER_API + "?" + urllib.parse.urlencode({
        "action": "query", "format": "json", "formatversion": "2",
        "redirects": "1", "generator": "search", "gsrsearch": q,
        "gsrlimit": str(VT_SEARCH), "gsrnamespace": "0",
        "prop": "pageimages|info", "inprop": "url",
        "piprop": "thumbnail", "pithumbsize": "600",
    }))
    if hits is None:
        return ("failed", None, "the wiki did not answer", None)
    pages = ((hits.get("query") or {}).get("pages") or [])
    if isinstance(pages, dict):          # formatversion=1, if it ever regresses
        pages = list(pages.values())

    # SUBPAGES ARE DROPPED HERE and not demoted. `Tenma Maemi/Gallery` and
    # `.../Discography` come back for every person searched and neither is
    # ever a tag; they also carry no Character template, so they would be
    # bottom-ranked anyway. Dropping them is what makes a list of eight hits
    # readable.
    keep = [p for p in pages if p.get("title") and "/" not in p["title"]]
    if not keep:
        logger.info("vtuber %r: nothing", q)
        return ("done", None, None, {"candidates": [], "q": q})

    # 2. WHAT THEY SAY, every one of them in a single request.
    titles = [p["title"] for p in keep][:VT_TITLES]
    doc = _get_json(VTUBER_API + "?" + urllib.parse.urlencode({
        "action": "query", "format": "json", "formatversion": "2",
        "redirects": "1", "prop": "revisions", "rvprop": "content",
        "rvslots": "main", "rvsection": "0", "titles": "|".join(titles),
    }))
    text = {}
    for p in ((doc or {}).get("query") or {}).get("pages") or []:
        rev = (p.get("revisions") or [{}])[0]
        body = ((rev.get("slots") or {}).get("main") or {}).get("content") or ""
        if p.get("title"):
            text[p["title"]] = body
    # A missing second answer is a thinner list, not a failed lookup: the
    # titles, the links and the portraits are already in hand.
    if doc is None:
        logger.warning("vtuber %r: no wikitext, candidates will be bare", q)

    out = []
    for p in keep:
        title = p["title"]
        wt = text.get(title, "")
        box = _vt_infobox(wt)
        out.append({
            "name": box.get("title1") or title,
            "summary": _vt_lead(wt),
            "art": ((p.get("thumbnail") or {}).get("source")) or None,
            "url": p.get("fullurl"),
            "meta": " · ".join(box[f] for f in VT_META if box.get(f))[:160],
            "same": _fold(box.get("title1") or title) == _fold(q),
            "_box": 0 if box else 1,
        })

    # Exact name first, then the pages that are actually about a character.
    # Search order decides the rest, because the wiki's relevance is better
    # than anything this worker could compute from a title.
    out.sort(key=lambda c: (not c["same"], c["_box"]))
    twins = sum(1 for c in out if c["same"])
    for c in out:
        c["exact"] = c["same"]
        c["twins"] = twins
        c.pop("_box", None)

    logger.info("vtuber %r: %d candidate(s) of %d hit(s)", q, len(out), len(pages))
    return ("done", None, None, {"candidates": out, "q": q})


# ── which catalogue a search goes to ───────────────────────────────────────
#
# A TABLE AND NOT A BRANCH, because there are two more coming — anime and
# non-VTuber characters — and because the archive draws a picker from its own
# copy of this list. The ids are the contract between the two; test_vtuber.py
# asserts this end and the archive's `srcparity` suite asserts the other.
HARVEST_SOURCES = {
    "igdb": {"label": "IGDB", "search": lambda c, p: _harvest_search(c, p),
             "art_hosts": IGDB_ART_HOSTS},
    "vtuber": {"label": "VTuber Wiki", "search": lambda c, p: _harvest_vtuber(c, p),
               "art_hosts": VTUBER_ART_HOSTS},
    "anilist": {"label": "AniList", "search": lambda c, p: _harvest_anilist(c, p),
                "art_hosts": ANILIST_ART_HOSTS},
}
# What a payload with no `source` means. Every job the archive queued before
# the picker existed is an IGDB search, so this is back-compatibility and not
# a preference — the archive sends one explicitly now.
DEFAULT_SOURCE = "igdb"


def _source(pay: dict) -> str:
    s = str(pay.get("source") or "").strip().lower()
    return s if s in HARVEST_SOURCES else DEFAULT_SOURCE


def _post_json(url: str, body: dict, timeout: int = 30):
    """A JSON POST, answered as JSON. None on any failure.

    Same shape and same silence as `_get_json` above: a catalogue not
    answering is a thing the archive draws as "nothing came back", not an
    exception for `handle()` to report as a worker crash.
    """
    req = urllib.request.Request(
        url, data=json.dumps(body).encode("utf-8"), method="POST",
        headers={"content-type": "application/json", "accept": "application/json",
                 "user-agent": "ls-rec/jobs"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read(2 << 20).decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        # 429 is the one worth naming: AniList allows thirty requests a
        # minute and says so in a header nobody reads until it bites.
        logger.warning("harvest POST %s: HTTP %s", url, e.code)
        return None
    except Exception as e:
        logger.warning("harvest POST failed: %s: %s", type(e).__name__, str(e)[:160])
        return None


# ── AniList's descriptions, which are two dialects in one field ────────────
#
# An anime's is HTML: `<i>`, `<b>`, `<br><br>` for a paragraph break. A
# character's is AniList markdown: `__Height:__ 168 cm`, `[Denji](url)`, and a
# `~!spoiler!~` that can hide most of a plot. Both arrive through the same
# field, so both are handled here.
#
# SPOILERS ARE DROPPED, NOT UNWRAPPED. A tag row is a thing you glance at
# while filing something else, and that is the worst possible moment to be
# told how a show ends. The marker is explicit, so this is cheap.
_AL_SPOIL = re.compile(r"(?s)~!.*?!~")
_AL_BR = re.compile(r"(?i)<br\s*/?>")
_AL_TAG = re.compile(r"(?s)<[^>]+>")
_AL_MDLINK = re.compile(r"\[([^\]]*)\]\([^)]*\)")
_AL_BOLD = re.compile(r"__([^_]+)__")
_AL_STAT = re.compile(r"^__[^_]+:__")
_AL_SPACE = re.compile(r"[ \t\u00a0]+")
_AL_PUNCT = re.compile(r"\s+([.,;:!?\u2026])")


def _al_soften(s: str) -> str:
    """Markup out, paragraphs kept, and `__Key:__` LEFT ALONE.

    That marker is the only thing telling a stat block from a sentence, and
    converting it first is what made Makima's height into her description.
    """
    if not s:
        return ""
    s = _AL_SPOIL.sub(" ", s)
    s = _AL_BR.sub("\n", s)
    # Dropped rather than spaced: `<i>Frieren</i>.` must not come out as
    # `Frieren .`. AniList uses these inline, never as block tags.
    s = _AL_TAG.sub("", s)
    s = (s.replace("&amp;", "&").replace("&quot;", '"')
          .replace("&#039;", "'").replace("&lt;", "<").replace("&gt;", ">"))
    s = _AL_SPACE.sub(" ", s)
    return "\n".join(l.strip() for l in s.split("\n")).strip()


def _al_inline(s: str) -> str:
    s = _AL_MDLINK.sub(lambda m: m.group(1), s)
    s = _AL_BOLD.sub(r"\1", s)
    return _AL_SPACE.sub(" ", _AL_PUNCT.sub(r"\1", s)).strip()


def _al_lead(s: str, cap: int = 1200) -> str:
    """The first paragraph that is prose. Empty is a real answer here —
    plenty of minor characters have no description at all."""
    t = _al_soften(s)
    if not t:
        return ""
    for para in re.split(r"\n\s*\n", t):
        lines = [l for l in para.split("\n") if l.strip()]
        if not lines:
            continue
        # Nothing but `__Key:__ value` lines is a stat sheet, not a
        # description; the sentence a person wants is the one after it.
        if all(_AL_STAT.match(l) for l in lines):
            continue
        body = _al_inline(" ".join(lines))
        if len(body) >= 12 and " " in body:
            return body[:cap]
    return ""


def _harvest_anilist(config: dict, pay: dict):
    """An anime, or somebody in one. Which, is the tag's kind."""
    q = str(pay.get("q") or "").strip()[:120]
    if not q:
        return ("failed", None, "the job names nothing to look up", None)
    # A tag with no kind asks about a title. That is the safer default of the
    # two: a `copyright` is what this catalogue is mostly for, and a person
    # searched as a title returns nothing rather than returning somebody else.
    people = str(pay.get("kind") or "").strip().lower() == "character"

    doc = _post_json(ANILIST_API, {
        "query": AL_CHARA_Q if people else AL_MEDIA_Q,
        "variables": {"q": q, "n": AL_PAGE}})
    if doc is None:
        return ("failed", None, "AniList did not answer", None)
    if doc.get("errors"):
        first = (doc["errors"] or [{}])[0].get("message") or "it refused the query"
        return ("failed", None, f"AniList said: {str(first)[:160]}", None)
    page = (doc.get("data") or {}).get("Page") or {}
    rows = page.get("characters" if people else "media") or []

    out = []
    for r in rows:
        if people:
            nm = r.get("name") or {}
            names = [nm.get("full"), nm.get("native"), *(nm.get("alternative") or [])]
            shows = [((t.get("title") or {}).get("english")
                      or (t.get("title") or {}).get("romaji") or "")
                     for t in ((r.get("media") or {}).get("nodes") or [])]
            out.append({
                "name": nm.get("full") or q,
                "summary": _al_lead(r.get("description")),
                "art": (r.get("image") or {}).get("large"),
                "url": r.get("siteUrl"),
                # What they are IN, which is the only thing that tells two
                # people with one name apart.
                "meta": " · ".join(s for s in dict.fromkeys(shows) if s)[:160],
                "same": any(_fold(n) == _fold(q) for n in names if n),
            })
        else:
            t = r.get("title") or {}
            names = [t.get("romaji"), t.get("english"), t.get("native"),
                     *(r.get("synonyms") or [])]
            studio = next((s.get("name") for s in
                           ((r.get("studios") or {}).get("nodes") or [])), None)
            yr = (r.get("startDate") or {}).get("year")
            bits = [r.get("format"), str(yr) if yr else None,
                    f"{r['episodes']} ep" if r.get("episodes") else None,
                    studio,
                    f"{r['averageScore']}%" if r.get("averageScore") else None]
            cover = r.get("coverImage") or {}
            out.append({
                # English where there is one, because that is what the rest of
                # this archive's tags are written in; romaji is the fallback
                # and is what AniList always has.
                "name": t.get("english") or t.get("romaji") or t.get("native") or q,
                "summary": _al_lead(r.get("description")),
                "art": cover.get("extraLarge") or cover.get("large"),
                "url": r.get("siteUrl"),
                "meta": " · ".join(b for b in bits if b)[:160],
                "same": any(_fold(n) == _fold(q) for n in names if n),
            })

    # Exact name first; AniList's own SEARCH_MATCH decides the rest, because
    # its relevance is better than anything computable from a title here.
    out.sort(key=lambda c: not c["same"])
    twins = sum(1 for c in out if c["same"])
    for c in out:
        c["exact"] = c["same"]
        c["twins"] = twins

    logger.info("anilist %s %r: %d candidate(s)",
                "character" if people else "anime", q, len(out))
    return ("done", None, None, {"candidates": out, "q": q})


def do_harvest(config: dict, job: dict):
    """Three errands on one kind. Returns (status, result_path, error, findings).

    A harvest used to mean one thing — read a wiki page named by a url — and
    it is three now, told apart by what the payload carries:

        q        look this name up in the catalogue -> candidates
        art_url  fetch this cover -> a file in the media tree
        url      read this wiki article -> its lead paragraph

    ONE KIND AND NOT THREE, deliberately. A new kind has to be added to
    JOB_KINDS in the archive, to PI_KINDS in the archive, to PI_KINDS in
    ls_archive.py, AND to `archive_job_kinds` in this machine's config — and
    that last one is how a clip sat WAITING for ever while this worker
    cheerfully took everything else. A kind that already travels cannot fall
    into that.

    Nothing here decides anything. A search returns what the catalogue said
    and the archive parks it for a person to pick from; three different games
    are called Summer Camp and no amount of matching tells you which one a
    stream was about.
    """
    pay = job.get("payload") or {}
    if str(pay.get("art_url") or "").strip():
        return _harvest_art(config, pay)
    if str(pay.get("q") or "").strip():
        # WHICH CATALOGUE, from the payload. A name is not enough to tell:
        # `Mio` is a person on one wiki and a game on the other, and the
        # archive knows which kind of tag the person pressed the button on.
        return HARVEST_SOURCES[_source(pay)]["search"](config, pay)
    return _harvest_wiki(config, pay, job)


def _harvest_search(config: dict, pay: dict):
    """What the catalogue has under a name. Never a verdict, always a list."""
    q = str(pay.get("q") or "").strip()[:120]
    if not q:
        return ("failed", None, "the job names nothing to look up", None)
    if not (config.get("igdb_client_id") or config.get("twitch_client_id")):
        return ("failed", None,
                "no igdb credentials on this recorder — set igdb_client_id and "
                "igdb_client_secret, or the twitch_ pair, in config.json", None)

    esc = q.replace("\\", "\\\\").replace('"', '\\"')
    rows = _igdb(config, f'fields {IGDB_FIELDS}; where name = "{esc}"; limit 5;')
    if rows is None:
        return ("failed", None, "the catalogue did not answer", None)
    served_exact = bool(rows)
    if not rows:
        rows = _igdb(config, f'search "{esc}"; fields {IGDB_FIELDS}; limit 8;') or []

    out = []
    for g in rows:
        img = (g.get("cover") or {}).get("image_id")
        plats = ",".join(sorted({p.get("abbreviation") or "?"
                                 for p in (g.get("platforms") or [])}))
        ts = g.get("first_release_date")
        yr = time.strftime("%Y", time.gmtime(ts)) if ts else "????"
        gt = g.get("game_type")
        out.append({
            "name": g.get("name") or "",
            # 1:1. IGDB's summary is a paragraph and a paragraph is what the
            # tag card wants, so nothing here truncates it.
            "summary": " ".join((g.get("summary") or "").split()),
            "art": (f"https://images.igdb.com/igdb/image/upload/t_cover_big_2x/"
                    f"{img}.jpg") if img else None,
            "url": g.get("url"),
            "meta": (f"{yr} · {GAME_TYPE.get(gt, 'type ' + str(gt))}"
                     f" · {g.get('total_rating_count') or 0} ratings"
                     + (f" · {plats[:46]}" if plats else "")),
            "_gt": gt if isinstance(gt, int) else 99,
            "_rank": int(g.get("total_rating_count") or 0),
            "same": _fold(g.get("name")) == _fold(q),
        })

    if not served_exact and out:
        # Sorted HERE and not asked for: `sort` has no effect alongside
        # `search`, and a client-side sort is right whatever the server does.
        # Exact name, then MAIN GAMES above the rest — which only became
        # possible once game_type started working, and which matters when a
        # popular expansion out-rates the game it expands — then how many
        # people rated it. Demoted, never dropped: a collab event is a thing
        # somebody may well have streamed.
        out.sort(key=lambda c: (not c["same"], c["_gt"] != 0, -c["_rank"]))

    # How many carry EXACTLY this name. Three games are called Summer Camp, so
    # a bare "exact" over the first of them is a picker choosing and not
    # saying so.
    twins = sum(1 for c in out if c["same"])
    for c in out:
        c["exact"] = served_exact or c["same"]
        c["twins"] = twins
        c.pop("_gt", None)
        c.pop("_rank", None)

    logger.info("harvest %r: %d candidate(s)%s", q, len(out),
                " (exact)" if served_exact else "")
    # `done` with an empty list is the right answer for a person's name. It is
    # not a failure and the panel should not draw it as one.
    return ("done", None, None, {"candidates": out, "q": q})


def _harvest_art(config: dict, pay: dict):
    """One cover, into the media tree at the name the archive minted."""
    url = str(pay.get("art_url") or "").strip()
    rel = str(pay.get("art_to") or "").strip()
    host = urllib.parse.urlparse(url).hostname or ""
    # THE SOURCE'S OWN HOSTS, narrowed when the archive says which source the
    # picture came from. A job queued before the picker existed carries no
    # `source`, and widening to every registered host for those is the only
    # thing that keeps an in-flight cover working across the deploy — new
    # jobs are narrowed to the one CDN their catalogue serves from.
    if str(pay.get("source") or "").strip().lower() in HARVEST_SOURCES:
        allowed = HARVEST_SOURCES[_source(pay)]["art_hosts"]
    else:
        allowed = tuple(h for s in HARVEST_SOURCES.values() for h in s["art_hosts"])
    if not url.lower().startswith("https://") or not any(
            host == h or host.endswith("." + h) for h in allowed):
        return ("failed", None, "this worker does not fetch pictures from there", None)
    # THE STEM IS THE ARCHIVE'S, THE EXTENSION IS THE BYTES'. What the archive
    # sent is a whole filename, but it chose that extension before anything had
    # been fetched, so only the ULID half of it is a decision anybody could
    # have made correctly. Checked rather than trusted either way: a stem that
    # is not a ULID is a worker being asked to write somewhere it was not sent.
    named = re.fullmatch(r"posters/([0-9A-HJKMNP-TV-Z]{26})\.(jpe?g|png|webp|gif)", rel)
    if not named:
        return ("failed", None, "the archive named a file this worker will not write", None)
    stem = named.group(1)
    req = urllib.request.Request(url, headers={"user-agent": "ls-rec/jobs"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            blob = r.read(POSTER_CAP + 1)
    except Exception as e:
        return ("failed", None, f"could not fetch the cover: {type(e).__name__}", None)
    if not blob:
        return ("failed", None, "the cover came back empty", None)
    if len(blob) > POSTER_CAP:
        return ("failed", None, f"that cover is over {_mb(POSTER_CAP)}", None)
    # The bytes decide, not the extension and not the content-type — both of
    # those are things the sender says, and the archive will serve this file by
    # the name it now holds. This comment was here before the code did it.
    ext = _poster_ext(blob)
    if not ext:
        return ("failed", None,
                "that is not a picture this archive can serve — PNG, JPEG, WEBP "
                "or GIF", None)
    rel = f"posters/{stem}{ext}"
    target = resolve_name(media_root(config), rel)
    if not target:
        return ("failed", None, "the archive named a file this worker will not write", None)

    # Named, and caught. Under `ProtectSystem=strict` the unit only gets to
    # write the paths its ReadWritePaths lists, so a media root that is
    # readable and a posters/ that is not is the likely shape of a failure
    # here — and "Read-only file system" with a traceback is a much worse
    # answer than the directory's own name. handle() would catch a raise and
    # report it, but it would report it as a worker crash.
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
    except OSError as e:
        return ("failed", None,
                f"cannot write {os.path.dirname(target)}: {e.strerror or e} — if "
                f"ls-jobs runs under ProtectSystem=strict, that directory needs "
                f"a ReadWritePaths entry", None)
    part = target + ".part"
    try:
        with open(part, "wb") as fh:
            fh.write(blob)
        # Atomic, so the archive can never point a row at half a picture.
        os.replace(part, target)
    except OSError as e:
        try:
            os.unlink(part)
        except OSError:
            pass
        return ("failed", None, f"could not store the cover: {e.strerror or e}", None)

    logger.info("harvest art %s: %s", rel, _mb(len(blob)))
    return ("done", rel, None, None)


def _harvest_wiki(config: dict, pay: dict, job: dict):
    """Read a wiki page for a tag.

    Kept, and kept reachable, though the archive does not queue these yet: a
    MediaWiki lead paragraph is the right description for a person and the
    wrong one for a game, and `virtualyoutuber.fandom.com` is where the indie
    VTubers are. Reachable rather than commented out because unreachable code
    rots — a harvest carrying `url` still lands here today.

    Nothing is decided here either. The archive stores what comes back as
    `seeded`, which is the row saying out loud that a machine wrote it and no
    human has been over it; the first hand edit clears that flag.
    """
    url = str(pay.get("url") or job.get("url") or "").strip()
    if not url:
        return ("failed", None, "the job names no link", None)

    # WIKI_HOSTS is the allowlist here, and `archive_fetch_hosts` is
    # deliberately NOT consulted. That list says where this recorder will
    # download a VIDEO from; adding wikipedia.org to it so a description works
    # would widen the fetch surface to make a text feature go, which is the
    # wrong direction. What guards this is stricter than that list anyway:
    # three domains, https only, and a path that has to look like an article.
    api = _wiki_api(url)
    if not api:
        return ("failed", None,
                "that is not a wiki article this worker knows how to read — it reads "
                "MediaWiki article urls (Wikipedia, Fandom)", None)
    api_url, title = api

    params = urllib.parse.urlencode({
        "action": "query", "format": "json", "redirects": "1",
        "prop": "extracts",
        # The lead section as plain text: what a person reads first, and not a
        # wall of infobox markup.
        "exintro": "1", "explaintext": "1", "exsectionformat": "plain",
        "titles": title,
    })
    doc = _get_json(f"{api_url}?{params}")
    if not doc:
        return ("failed", None, "that wiki did not answer", None)

    pages = ((doc.get("query") or {}).get("pages") or {})
    page = next((p for p in pages.values() if isinstance(p, dict)), None)
    if not page or "missing" in page:
        return ("failed", None, f"that wiki has no page called {title!r}", None)

    extract = str(page.get("extract") or "").strip()
    if not extract:
        return ("failed", None, "that page has no lead paragraph to read", None)

    # One paragraph. A lead section runs to six and a tag row is not where
    # anybody reads six — the link is right there for the rest.
    first = extract.split("\n\n")[0].strip()
    found = {"title": page.get("title") or title, "summary": first[:1200]}
    logger.info("harvest %s: %d chars", found["title"], len(found["summary"]))
    return ("done", None, None, found)




# ══════════════════════════════════════════════════════════════════════════
#  MUSIC
# ══════════════════════════════════════════════════════════════════════════
#
# Somebody else's music video, kept because it will not always be there.
#
# Two kinds, and the split is the whole design. `music_probe` reads what a page
# says so a person can decide whether the song belongs; `music_fetch` downloads
# it, and only ever after that decision went the right way. Fetching at
# submission time would mean this machine spent somebody's bandwidth and the
# archive held the bytes of things it turned down — and then somebody has to
# decide a second time whether to keep them.
#
# Neither writes to quarantine. Quarantine exists so that bytes nobody has
# approved can sit somewhere the archive does not serve from; by the time a
# fetch is queued the approval has already happened, so there is nothing left
# to hold it for and the file goes where it is going to live.

# A YouTube id, and nothing else is accepted as one. The archive mints this
# from a canonical watch url and it becomes a FILENAME here, so it is checked
# rather than trusted — the same reason a fetch names its file after the
# snippet id and never after the remote title.
VIDEO_ID = re.compile(r"[0-9A-Za-z_-]{6,24}")


def _music_target(config: dict, job: dict):
    """(url, video_id, music dir, prefix) or a refusal string."""
    pay = job.get("payload") or {}
    url = str(pay.get("url") or job.get("url") or "").strip()
    vid = str(pay.get("video_id") or "").strip()
    if not url:
        return "the job names no link"
    if not vid or not VIDEO_ID.fullmatch(vid):
        return "the job does not name a video this worker can name a file after"
    # The host first, before anything about this end — same order and same
    # reason as a fetch: a malformed job must not mask a refused host.
    if not allowed_host(config, url):
        shown = (urllib.parse.urlparse(url).hostname or url)[:80]
        return f"{shown} is not on this recorder's allowlist"
    d = music_dir(config)
    if not d:
        return "this worker cannot work out where songs go"
    prefix = str(setting(config, "archive_music_prefix")).strip().strip("/")
    return (url, vid, d, prefix)


def _uploaded_at(data: dict) -> int | None:
    """When the VIDEO went up, in unix seconds.

    Not when the row was made, and not when this ran. `release_timestamp` and
    `timestamp` are exact and are preferred; `upload_date` is a date with no
    time in it, so it reads as UTC midnight — which is the honest answer for a
    field that genuinely does not carry a time, and is what every other date in
    the archive does with one.
    """
    ts = ls_common.stream_start_epoch(data)
    if ts:
        return ts
    ud = str(data.get("upload_date") or "").strip()
    if not re.fullmatch(r"\d{8}", ud):
        return None
    try:
        d = datetime.datetime.strptime(ud, "%Y%m%d").replace(
            tzinfo=datetime.timezone.utc)
        return int(d.timestamp())
    except ValueError:
        return None


def do_music_probe(config: dict, job: dict):
    """What a video says about itself. Returns (status, result_path, error, findings).

    Facts and no file. The archive puts these on a card so somebody can judge
    the song without leaving the page, and it decides nothing here — the same
    arrangement as harvest, for the same reason: this worker's job is to be
    accurate about what the page said.
    """
    t = _music_target(config, job)
    if isinstance(t, str):
        return ("failed", None, t, None)
    url, vid, _, _ = t

    # The cookied prober with the anonymous-first fallback, because YouTube
    # answers a bare probe with a bot check often enough that a plain call
    # would report half these songs as broken.
    data, why = ls_common.ytdlp_probe(config, url, timeout=45, with_reason=True)
    if data is None:
        if why == "gone":
            # Worth saying plainly rather than as a generic failure: a song
            # that has already been taken down is exactly what the collection
            # exists to catch, and the person who pasted it should be told that
            # is what happened rather than that "the probe failed".
            return ("failed", None,
                    "that video is gone — taken down, private, or region-locked", None)
        if why == "offline":
            return ("failed", None, "that link is a stream that is not on right now", None)
        return ("failed", None, "could not read that video's page", None)

    title = str(data.get("title") or "").strip()
    if not title:
        return ("failed", None, "that page has no title to read", None)
    secs = data.get("duration")
    found = {
        "title": title[:300],
        # `channel` is the display name and `uploader` is the older spelling of
        # it; channel_id survives a rename, which display names do not.
        "channel": (str(data.get("channel") or data.get("uploader") or "").strip() or None),
        "channel_id": (str(data.get("channel_id") or data.get("uploader_id") or "").strip()
                       or None),
        "uploaded_at": _uploaded_at(data),
        "duration_s": int(secs) if isinstance(secs, (int, float)) and secs > 0 else None,
    }
    logger.info("music probe %s: %s%s", vid, found["title"][:60],
                f" ({_mmss(secs)})" if secs else "")
    return ("done", None, None, found)


def do_probe(config: dict, job: dict):
    """What a stream's page says about itself, before the entry exists.

    Returns (status, result_path, error, found). Facts and no file, the same
    shape as do_music_probe, for a consumer that is different in one way that
    matters: the archive has no ROW to put these on. A human is looking at a
    half-filled form and these are what fill it, so they go back on the job
    and the form reads them from there.

    NOTHING IS GUESSED. `stream_start_epoch` prefers `release_timestamp` and
    falls back to `timestamp`; if a page carries neither, `started_at` comes
    back None and the form asks the human. The three sites that used to do
    this each had their own fallback -- midnight of the upload day, `_00-00`,
    `datetime.now()` -- and every one of them produced a number that looked
    like a measurement. A missing start is a question, not a value.

    The cache write is the POINT, not a side effect. `broadcast_started_at` is
    read from exactly one field, `stream_start_epoch_ms`, and before this only
    ls_rec wrote it -- so a VOD the recorder never saw go live could not have a
    broadcast start at all, and the audit fell back to the record time parsed
    out of the filename. On a backfilled VOD that filename holds the DOWNLOAD
    time. Writing the cache here is what lets the audit corroborate a start
    instead of being expected to discover one.
    """
    url = str(job.get("url") or "").strip()
    if not url:
        # The archive refuses this on enqueue; said again here because a job
        # can be made by something other than that endpoint.
        return ("failed", None, "a probe needs a url", None)

    platform = "twitch" if "twitch.tv" in url else "youtube"
    # Cookied with the anonymous-first fallback, same as the music prober: a
    # bare probe draws a bot check often enough that a plain call would report
    # working pages as broken.
    data, why = ls_common.ytdlp_probe(config, url, timeout=45, with_reason=True)
    if data is None:
        if why == "gone":
            return ("failed", None,
                    "that video is gone — taken down, private, or region-locked", None)
        if why == "offline":
            return ("failed", None, "that link is a stream that is not on right now", None)
        return ("failed", None, "could not read that page", None)

    vid = str(data.get("id") or "").strip() or None
    secs = data.get("duration")
    start_ts = ls_common.stream_start_epoch(data)
    found = {
        "id": vid,
        "platform": platform,
        "title": (str(data.get("title") or "").strip() or None),
        "channel": (str(data.get("channel") or data.get("uploader") or "").strip() or None),
        "started_at": start_ts,
        "duration_s": int(secs) if isinstance(secs, (int, float)) and secs > 0 else None,
        # Which key answered, so the form can say "YouTube's own broadcast
        # start" rather than presenting both with equal confidence. A
        # `timestamp` on a live VOD is the publish moment and is usually the
        # same instant; on a plain upload it is not a broadcast start at all,
        # which is what `was_live` is here to let the reader see.
        "start_source": ("release_timestamp" if data.get("release_timestamp")
                         else "timestamp" if data.get("timestamp") else None),
        "was_live": bool(data.get("was_live")),
        # Carried because they are free once the page is read, and unused for
        # now: importing them is a separate decision about the timeline, where
        # they belong in lane 1 underneath the lane-0 block for the game.
        "chapters": [
            {"start_time": c.get("start_time"), "end_time": c.get("end_time"),
             "title": str(c.get("title") or "")[:200]}
            for c in (data.get("chapters") or [])[:200]
            if isinstance(c, dict)
        ],
    }

    if vid:
        # Read-modify-write on an unlocked file, which is what every other
        # cache writer here does, including the audit handler. save_cache is
        # atomic as of the same change that added this, so the worst case is a
        # concurrent writer winning rather than the file being lost.
        cache = ls_common.load_cache()
        ls_common.upsert_vod(cache, {
            "id": vid, "platform": platform,
            "title": found["title"], "channel": found["channel"],
            "duration": found["duration_s"],
            # Local, matching refresh_youtube_cache: `start_time` is read back
            # as a wall clock in the recorder's own offset.
            "start_time": (datetime.datetime.fromtimestamp(start_ts).isoformat()
                           if start_ts else None),
            "stream_start_epoch_ms": start_ts * 1000 if start_ts else None,
        })
        ls_common.save_cache(cache)

    logger.info("probe %s: %s%s start=%s", vid or "?",
                (found["title"] or "")[:60],
                f" ({_mmss(secs)})" if secs else "",
                found["started_at"] or "unknown")
    return ("done", None, None, found)


def do_music_fetch(config: dict, job: dict):
    """An approved song into the media tree.

    Returns (status, result_path, error, findings). `result_path` is relative
    to the MEDIA ROOT and carries the prefix — the archive stores it verbatim
    and resolves it against its own root, so a path that arrived without the
    prefix would resolve to a file that is not there.
    """
    t = _music_target(config, job)
    if isinstance(t, str):
        return ("failed", None, t, None)
    url, vid, mdir, prefix = t

    rel = lambda name: f"{prefix}/{name}" if prefix else name
    # Either cap set to zero is no cap at all, and the floor is there so a
    # negative in somebody's config reads as "off" rather than as a ceiling
    # that nothing can come in under.
    max_bytes = max(0, int(setting(config, "archive_music_max_mb"))) * 1048576
    max_s = max(0, int(setting(config, "archive_music_max_s")))
    timeout = int(setting(config, "archive_music_timeout_s"))

    try:
        os.makedirs(mdir, exist_ok=True)
    except OSError as e:
        return ("failed", None, f"cannot make {mdir}: {e.strerror or e}", None)

    # MUSIC_EXT, so the cover sitting beside the song is not mistaken for it.
    # Sorted, so `.jpg` came first and a re-run of a song that HAD a cover
    # reported the cover as the song's own path.
    existing = sorted(glob.glob(os.path.join(mdir, f"{vid}.*")))
    existing = [f for f in existing
                if os.path.splitext(f)[1].lower() in MUSIC_EXT and os.path.getsize(f) > 0]
    if existing:
        # Already here. The job ran and its report was what went missing —
        # promote answers a repeat the same way, and for the same reason.
        got = existing[0]
        name = os.path.basename(got)
        logger.info("music fetch %s: already here as %s", vid, name)
        thumb = os.path.join(mdir, f"{vid}.jpg")
        return ("done", rel(name), None,
                {"bytes": os.path.getsize(got),
                 "thumb_path": rel(f"{vid}.jpg") if os.path.isfile(thumb) else None})

    # Asked before anything is pulled, because a duration is the one cap that
    # can be checked without spending the bandwidth it is protecting. Skipped
    # entirely when there is no duration cap — a probe whose only reader is a
    # comparison that cannot fail is a round trip for nothing.
    if max_s:
        secs = probe_duration(config, url)
        if secs and secs > max_s:
            return ("failed", None,
                    f"that is {_mmss(secs)} long; the cap is {_mmss(max_s)}", None)

    # The part file sits in the music directory rather than in quarantine, so
    # the rename at the end is a rename(2) on one filesystem instead of a copy
    # across two. Nothing serves it in the meantime: the archive resolves a
    # song from the path on its row, and no row says `.part-`.
    stem = os.path.join(mdir, f"{PART}{job['id']}")
    _scraps(mdir, job["id"])
    try:
        r = _ytdlp_run(config, [
            "--no-warnings", "--no-playlist", "--no-progress",
            "-f", str(setting(config, "archive_music_format")),
            "--merge-output-format", str(setting(config, "archive_music_container")),
            # The cover, in the same pass. A second job for one JPEG would be a
            # second thing to fail, and the archive falls back to YouTube's own
            # thumbnail url until this lands anyway.
            "--write-thumbnail", "--convert-thumbnails", "jpg",
            *(["--max-filesize", f"{max_bytes}"] if max_bytes else []),
            "-o", stem + ".%(ext)s", url], timeout)
        if r.returncode != 0:
            return ("failed", None, _explain(
                _tail(r.stderr) or _tail(r.stdout) or f"yt-dlp exited {r.returncode}"), None)

        got = sorted((f for f in glob.glob(stem + ".*")
                      if os.path.splitext(f)[1].lower() in MUSIC_EXT),
                     key=os.path.getsize, reverse=True)
        if not got:
            # --max-filesize aborts by writing nothing, which is otherwise
            # indistinguishable from a silent success — so it is named as the
            # likely reason only when it was a flag that went in.
            return ("failed", None,
                    (f"nothing came back — it may be over {_mb(max_bytes)}" if max_bytes
                     else "nothing came back, and yt-dlp said it went fine"), None)
        media = got[0]
        for extra in got[1:]:
            try:
                os.remove(extra)
            except OSError:
                pass

        ext = os.path.splitext(media)[1].lower()
        size = os.path.getsize(media)
        if size == 0:
            return ("failed", None, "the file came back empty", None)
        if max_bytes and size > max_bytes:
            return ("failed", None, f"it is {_mb(size)}; the cap is {_mb(max_bytes)}", None)

        name = f"{vid}{ext}"
        dest = resolve_name(mdir, name, bare=True)
        if not dest:
            return ("failed", None, "could not name the file safely", None)
        if os.path.exists(dest):
            return ("failed", None, "something is already at that name in the media tree", None)
        os.replace(media, dest)

        # The cover rides along or it does not. A song without one is a card
        # that falls back to YouTube's copy, which is what it was showing while
        # this ran — so a missing JPEG is not worth failing a download over.
        thumb_rel = None
        shot = next((f for f in glob.glob(stem + ".jpg")), None)
        if shot and os.path.getsize(shot) > 0:
            tdest = resolve_name(mdir, f"{vid}.jpg", bare=True)
            if tdest and not os.path.exists(tdest):
                try:
                    os.replace(shot, tdest)
                    thumb_rel = rel(f"{vid}.jpg")
                except OSError as e:
                    logger.warning("music fetch %s: kept the song, not the cover: %s", vid, e)

        logger.info("music fetch %s: %s, %s%s", vid, name, _mb(size),
                    ", with cover" if thumb_rel else "")
        return ("done", rel(name), None, {"bytes": size, "thumb_path": thumb_rel})

    except subprocess.TimeoutExpired:
        return ("failed", None, f"it was still going after {timeout // 60} minutes", None)
    finally:
        _scraps(mdir, job["id"])


def do_audit(config: dict, job: dict):
    """Run the three checks over one entry. Returns (status, None, error, plan).

    The same `inspect()` the terminal runs, which is the whole reason it was
    pulled out of `audit()` in the first place: one implementation, three
    callers, no chance of the website and the CLI disagreeing about what is
    wrong with an entry.

    Nothing is written anywhere. The plan goes home and the archive turns it
    into an open changeset — so a person still decides, and the audit's opinion
    lands in the same reviewable, attributable, undoable place as everybody
    else's.

    `ls_audit` is imported HERE rather than at module scope. It pulls in
    ls_chat and ls_assets behind it, and the worker's other eight kinds have
    no use for any of that — an import error in the audit path should not stop
    a promote from running.
    """
    idx = job.get("payload", {}).get("idx")
    try:
        idx = int(idx)
    except (TypeError, ValueError):
        return ("failed", None, "the job does not name an entry to audit", None)

    try:
        import ls_audit
    except Exception as e:
        return ("failed", None, f"this worker cannot run audits: {e}", None)

    # What the archive has already been told about this entry, so a question
    # somebody has answered is not asked again. Read through the same
    # read-before-write `lookup` the plan uses a moment later, which carries
    # the claims with everything else — a second call would be a second thing
    # to remember, and the one that gets skipped.
    #
    # Never fatal: an archive that cannot be reached means the audit reports
    # what it always did. Losing the answers costs a repeated question; losing
    # the audit costs the run.
    #
    # The same packet also carries the capture rows, and those are where an id
    # a human pasted into the website lives. Handed down so the audit can see
    # it: the recorder's four id sources are the vault, the filename, the
    # cache and the CLI, none of which a website visitor can write to.
    known = seen = None
    try:
        seen = ls_archive.lookup(config, idx=idx)
        known = ((seen or {}).get("stream") or {}).get("claims")
    except Exception as e:
        logger.warning("audit %s: could not read claims: %s", idx, e)

    try:
        got = ls_audit.inspect(config, idx, claims=known, archive=seen)
    except Exception as e:
        logger.exception("audit %s failed", idx)
        return ("failed", None, f"{type(e).__name__}: {e}", None)
    if not got.get("ok"):
        return ("failed", None, got.get("reason") or "the entry could not be read", None)

    # The deterministic half of what the terminal's audit does: the timings
    # sidecar and the chat merge. Both local, both with no editorial question
    # in them — `ls_chat.merge` unions every source rather than preferring
    # one, so there is no wrong side to come down on — which is the same
    # reason `rescan` writes straight to the capture rows.
    #
    # Nothing is downloaded. A chat short enough to want repairing comes back
    # as a deferral and is reported, because spending bandwidth is a decision
    # and there is nobody here to take it.
    #
    # Never fatal, and this is the important part: a merge that cannot be
    # written leaves the entry exactly as it was, and the inspection above
    # still describes it. Losing the merge costs a re-run; failing the job
    # would cost the whole audit over the half that was only ever a bonus.
    deferred = []
    try:
        done = ls_audit.finish(config, idx, cache=got.get("cache"))
        deferred = done["deferred"]
        if done["changed"]:
            # Something landed on disk, so the plan has to describe the entry
            # as it is NOW. Without this the archive would be told about a
            # chat this very run merged, and propose a change already made.
            got = ls_audit.inspect(config, idx, claims=known, archive=seen)
            if not got.get("ok"):
                return ("failed", None,
                        got.get("reason") or "the entry could not be re-read", None)
    except Exception as e:
        logger.exception("audit %s: the merge half failed", idx)
        deferred.append({"kind": "pipeline_failed", "platform": None,
                         "why": [f"{type(e).__name__}: {e}"]})

    # Per-platform captures, keyed by PLATFORM and remote_id and never by row
    # id. The archive addresses its own rows; a worker that named them could
    # point one at another stream's video.
    caps = []
    for cap in (got.get("captures") or []):
        plat = ls_archive.PLATFORM.get(cap.get("platform"), cap.get("platform"))
        out = {"platform": plat, "remote_id": cap.get("remote_id")}
        for k in ("url", "title", "video_path", "chat_path", "duration_s",
                  "broadcast_started_at", "record_started_at",
                  "local_start_precision_s", "video_state", "chat_state"):
            if cap.get(k) is not None:
                out[k] = cap[k]
        # The archive's column names, so `auditLanded` compares like with like
        # instead of learning a second vocabulary for the same three clocks.
        for src, dst in (("duration_s", "file_duration_s"),
                         ("broadcast_started_at", "remote_start_wall"),
                         ("record_started_at", "local_start_wall")):
            if src in out:
                out[dst] = out.pop(src)
        caps.append(out)

    # Trimmed to what a reader needs. The full finding carries a `detail`
    # dict that is useful in a terminal and is noise in a log line.
    findings = [{"level": f["level"], "check": f["check"],
                 "platform": f.get("platform"), "message": f["message"],
                 "short": f.get("short")}
                for f in (got.get("findings") or [])]

    # What did not happen, in two places and for two different readers. A
    # deferral is not a finding — a finding says what is TRUE about the entry
    # and this is work the entry is WAITING ON — so it goes in the report as a
    # note for whoever reads the log, and in the questions as something with
    # answers, for whoever has to decide. The note alone was where this landed
    # first, and a repair somebody can only read about is a repair that never
    # happens.
    questions = list(got.get("questions") or [])
    for d in deferred:
        if d.get("kind") == "pipeline_failed":
            findings.append({
                "level": "warn", "check": "disk", "platform": None,
                "message": "the chat merge did not run: "
                           + "; ".join(d.get("why") or ["no reason given"]),
                "short": "merge failed"})
            # Deliberately not a question. Nobody can answer "the filesystem
            # said no" — it is for the person who reads the log and fixes the
            # mount, and offering it as a decision would be offering one that
            # cannot be taken.
            continue
        yt = d.get("platform") == "youtube"
        label = "YouTube" if yt else "Twitch"
        findings.append({
            "level": "note", "check": "disk", "platform": "yt" if yt else "tw",
            "message": f"{label} chat is short and the repair was not run "
                       "— nothing is downloaded unattended",
            "short": "repair deferred"})
        # How short, in the question itself: the whole decision is whether the
        # missing part is worth a download, and a question that does not say
        # how much is missing is a question nobody can answer without going to
        # look. `repair` fetches it; `give_up` is the answer for a chat that
        # can never be placed, which is what the terminal's --give-up-chat has
        # always been for and which stops every sweep asking again forever.
        miss = d.get("shortfall_secs")
        how = f" — about {int(miss // 60)} minutes of it are missing" if miss else ""
        questions.append({
            "kind": "chat_backfill", "platform": d.get("platform"),
            "message": f"The {label} chat stops well before the video does{how}. "
                       "Download the rest from the replay, or stop waiting for it?",
            "answers": ["repair", "give_up"]})

    plan = {
        "idx": idx,
        # The louder of the two halves, never just one. `inspect()` worked its
        # own out before the merge ran and cannot know that it failed, so
        # taking its answer alone would report `ok` on a run that just told
        # the archive a merge broke. Recomputing over the trimmed list alone
        # would be right too — `inspect` derives its `worst` from these very
        # findings — but only for as long as that stays true, and leaning on
        # an invariant in another function to get a severity right is how a
        # report ends up quieter than its own contents. Taking the max of both
        # costs one list entry and needs no invariant at all.
        "worst": ls_audit.worst(findings + [{"level": got.get("worst", "ok")}]),
        "findings": findings,
        # What the evidence could not settle, plus what it would not do on its
        # own. Carried separately from the findings, which are trimmed to a log
        # line on purpose — a question has to survive the trip whole, because
        # the answers it lists are what somebody is going to be offered.
        "questions": questions,
        "stream": got.get("stream_fields") or {},
        "captures": caps,
    }

    # THE READ-BACK. What the archive holds, field by field, with this
    # machine's verdict on each one: agrees, differs, or cannot tell.
    #
    # Carried beside the plan rather than instead of it, because they answer
    # different questions and only one of them is finished. The plan says
    # "here is what I would write"; this says "here is what you have, and
    # whether I can corroborate it" -- and nothing acts on it yet. That is
    # deliberate: the panel renders it first, and a person decides whether
    # the shape is right before anything is allowed to write through it.
    #
    # Never fatal. An archive too old to send a `state` block gets a report
    # exactly as it always did.
    try:
        st = (seen or {}).get("state")
        if st:
            plan["state"] = ls_audit.evaluate(
                config, idx, st, cache=got.get("cache"),
                nas=got.get("nas"), timings=got.get("timings"))
    except Exception as e:
        logger.warning("audit %s: could not read back: %s", idx, e)

    # The MEASUREMENTS, which until now never left this machine. An audit's
    # findings say what is wrong; its measurements are what somebody reads to
    # decide whether a run went well — the two platform clocks, the durations,
    # how much chat there is and whether it got merged. A report that is only
    # verdicts is a receipt: it says eight checks passed without showing that
    # any of the numbers behind them is plausible.
    #
    # Numbers rather than the CLI's rendered columns: `_clock` formats in this
    # machine's timezone, and the archive draws the same instants in the
    # viewer's, beside a timeline that uses the stream's own offset. One
    # measuring, two renderings.
    #
    # Never fatal. It reads chat files, and a chat file that cannot be read is
    # a report with a gap in it, not an audit that failed.
    try:
        plan["report"] = ls_audit.media_report(config, got)
    except Exception as e:
        logger.warning("audit %s: could not measure: %s", idx, e)

    return ("done", None, None, plan)


def do_chat_repair(config: dict, job: dict):
    """Fetch the chat an audit would not fetch, because somebody said to.

    The audit refuses to download with nobody watching — a click on a web page
    is an unattended caller like any other — so a chat too short to merge comes
    home as a question. This is what saying yes to it runs, and it is the only
    job kind whose whole purpose is to open an outbound socket.

    Two actions, one kind, because they are the two answers to one question:
    `repair` goes and gets it; `give_up` stops waiting for it. The second
    spends nothing and is still the Pi's job, because the ledger it writes
    lives beside the recorder.

    `ls_audit` is imported HERE for the same reason `do_audit` does it: it
    pulls ls_chat and ls_assets behind it, and an import error in this path
    should not stop a promote from running.
    """
    payload = job.get("payload", {}) or {}
    try:
        idx = int(payload.get("idx"))
    except (TypeError, ValueError):
        return ("failed", None, "the job does not name an entry", None)
    platform = str(payload.get("platform") or "").lower()
    action = str(payload.get("action") or "repair")
    if platform not in ("youtube", "twitch"):
        return ("failed", None,
                f"the job names no platform to repair (got {platform!r})", None)
    if action not in ("repair", "give_up"):
        return ("failed", None, f"this worker does not do {action!r}", None)

    try:
        import ls_audit
    except Exception as e:
        return ("failed", None, f"this worker cannot repair chat: {e}", None)

    try:
        if action == "give_up":
            out = ls_audit.give_up_chat(idx, platform)
            if not out["ok"]:
                return ("failed", None, out.get("why") or "could not write "
                        "the give-up ledger", None)
            return ("done", None, None,
                    {"idx": idx, "platform": platform, "action": action})
        #  `force` comes from the panel's own button, which is not the audit
        #  asking — see `repair`. Absent (an answer to a question the audit
        #  raised) leaves the shortfall checks in charge, which is right:
        #  they are what raised it.
        out = ls_audit.repair(config, idx, platform,
                              force=bool(payload.get("force")))
    except Exception as e:
        logger.exception("chat repair %s %s failed", idx, platform)
        return ("failed", None, f"{type(e).__name__}: {e}", None)

    # A repair that came back empty-handed is a FAILED job, not a quiet one:
    # somebody clicked a button and is owed an answer either way, and "the
    # replay chat is not ready yet" is a thing they can act on by waiting.
    #
    # ON THE WORK DONE, not on the sentence. This used to read the `why` for
    # the words "no longer short" and call that one a success — which it is,
    # when something was merged. The road that reaches it having fetched
    # nothing AND merged nothing reaches it too, and on an already-merged
    # entry that was every single repair asked for from the audit's own
    # question: #796 finished clean having done nothing at all. A `done` job
    # is only shown as done, so the reason never left the Pi.
    #
    # A repair that did not run fails, UNLESS it was an honest no-op that
    # merged something anyway — `noop` is the field that tells those apart,
    # because "there was nothing to do" and "the download did not come back"
    # both arrive as `ran: False` with a sentence attached.
    if not out["ran"] and (not out.get("noop") or not out["changed"]):
        return ("failed", None,
                out.get("why") or "the repair did nothing and said nothing",
                None)
    return ("done", None, None,
            {"idx": idx, "platform": platform, "action": action,
             "ran": out["ran"], "merged": out["changed"], "why": out.get("why")})


def do_pull(config: dict, job: dict):
    """Fetch a file this machine never recorded, because somebody said to.

    The sibling of `do_chat_repair` and the gap beside it. A repair mends a
    capture that is HERE and short; this gets one that was never here at all.
    Until it existed, a broadcast whose only trace was a URL somebody pasted
    into the website could be entered, stored and resolved, and then acted on
    by nobody: the panel's answers were "there was no broadcast" and "I did
    not keep it", and on that entry both of them are false.

    `what` is "video", "chat" or "both". This is the second kind whose whole
    purpose is to open an outbound socket, and like the first it only ever
    runs because a person clicked.

    `ls_audit` is imported HERE for the same reason `do_audit` does it.
    """
    payload = job.get("payload", {}) or {}
    try:
        idx = int(payload.get("idx"))
    except (TypeError, ValueError):
        return ("failed", None, "the job does not name an entry", None)
    platform = str(payload.get("platform") or "").lower()
    what = str(payload.get("what") or "both").lower()
    if platform not in ("youtube", "twitch"):
        return ("failed", None,
                f"the job names no platform to pull (got {platform!r})", None)
    if what not in ("video", "chat", "both"):
        return ("failed", None, f"this worker does not pull {what!r}", None)

    try:
        import ls_audit
    except Exception as e:
        return ("failed", None, f"this worker cannot pull: {e}", None)

    try:
        out = ls_audit.pull(config, idx, platform, what)
    except Exception as e:
        logger.exception("pull %s %s %s failed", idx, platform, what)
        return ("failed", None, f"{type(e).__name__}: {e}", None)

    # Same rule as a repair: somebody clicked a button and is owed an answer
    # either way, so a pull that came back empty-handed is a FAILED job and
    # its `why` is the whole of what they get told. The no-op -- it was
    # already here -- is a success, because the entry is in the state they
    # asked for.
    if not out["ran"] and "already here" not in (out.get("why") or ""):
        return ("failed", None, out.get("why") or "nothing came back", None)
    return ("done", None, None,
            {"idx": idx, "platform": platform, "what": what,
             "ran": out["ran"], "merged": out["changed"],
             "files": out["files"], "why": out.get("why")})


def do_vodsync(config: dict, job: dict):
    """Where our recording sits inside somebody else's upload of it.

    Returns (status, result_path, error, found). No file is produced and
    nothing is written anywhere the archive can see: the product is a number
    and the measurements behind it.

    WHY THIS EXISTS. Twitch drops a broadcast after sixty days. When the only
    surviving copy is an archive channel's re-upload, that upload has an
    unknown amount trimmed off its head — and nothing free says how much. The
    filename is theirs, not ours; a re-upload carries no chat of its own; so
    the ladder in the archive's CHATCLOCK.md has no rung here. The audio is
    the only witness the two files share.

    THE WHOLE THING IS DOWNLOADED, audio only. Fetching just the two windows
    with --download-sections would save bandwidth and cost the search: with
    the whole upload in hand the probe is looked for across all of it, so
    nothing has to be assumed about where the overlap starts. Audio of a
    four-hour stream is a couple of hundred megabytes and it is deleted on the
    way out.

    A REFUSAL IS STILL A MEASUREMENT, so it comes back `done` with its numbers
    rather than `failed` with a sentence. "The two ends disagree by ninety
    seconds" tells somebody the upload has a cut in it; a failure would throw
    that away. Only the things that stop a measurement happening — no url, no
    file, nothing downloadable — are failures.
    """
    pay = job.get("payload") or {}
    url = str(pay.get("url") or "").strip()
    other = str(pay.get("other_path") or "").strip()
    if not url and not other:
        return ("failed", None,
                "a sync needs an upload's url, or a second recording to measure "
                "against", None)

    src = resolve_name(media_root(config), pay.get("path"))
    if not src:
        return ("failed", None, "the archive named a file this worker will not touch", None)
    if not os.path.isfile(src):
        return ("failed", None, "that recording is not on this recorder's mount", None)
    try:
        dur = float(pay.get("duration_s"))
    except (TypeError, ValueError):
        dur = 0.0
    if dur <= 0:
        return ("failed", None, "the archive did not say how long that recording is", None)

    try:
        import ls_sync
    except Exception as e:                                   # pragma: no cover
        return ("failed", None, f"this recorder cannot measure audio yet: {e}", None)

    #  ── BOTH SIDES ALREADY HERE ──────────────────────────────────────────
    #  Two of OUR recordings of one broadcast, which is the same measurement
    #  with nothing to fetch. The case: the two platforms' clocks disagree, so
    #  a moment in one file is not the same moment in the other, and every
    #  timestamp carried between them is out by that much.
    #
    #  NOTHING IS DOWNLOADED AND NOTHING IS WRITTEN. The product is a number
    #  and the archive decides what to do with it -- which for a clock is not
    #  this worker's call, because the correction lands on a row somebody has
    #  to be able to refuse.
    if other:
        dst = resolve_name(media_root(config), other)
        if not dst:
            return ("failed", None,
                    "the archive named a second file this worker will not touch", None)
        if not os.path.isfile(dst):
            return ("failed", None,
                    "that second recording is not on this recorder's mount", None)
        out = ls_sync.sync(src, dst, dur)
        out["other_path"] = other
        logger.info("vodsync %s vs %s: delta %s z %s", pay.get("path"), other,
                    out.get("delta_s"), out.get("z"))
        return ("done", None, None, out)

    #  NOT /tmp. On a Pi that is often RAM, and this writes a couple of
    #  hundred megabytes. The quarantine volume is the one place this worker
    #  is allowed to write and has room; the dot keeps the working directory
    #  out of anything that lists that folder.
    scratch = quarantine_dir(config) or os.path.dirname(src)
    timeout = max(300, int(setting(config, "archive_music_timeout_s") or 900))
    try:
        with tempfile.TemporaryDirectory(prefix=".vodsync-", dir=scratch) as td:
            r = _ytdlp_run(config, ["-f", "bestaudio/best", "--no-playlist",
                                    "-o", os.path.join(td, "arc.%(ext)s"), url],
                           timeout=timeout)
            got = sorted(glob.glob(os.path.join(td, "arc.*")))
            got = [f for f in got if os.path.getsize(f) > 0]
            if not got:
                #  `_tail` rather than the last line by hand: it is what every
                #  other handler reports a yt-dlp refusal with, it strips the
                #  ERROR: prefix, and it is the sentence somebody who pasted
                #  the link can actually act on.
                why = _tail((r.stderr or "") + "\n" + (r.stdout or ""))
                return ("failed", None,
                        f"could not fetch that upload's audio: {why or 'no reason given'}",
                        None)
            out = ls_sync.sync(src, got[0], dur)
    except subprocess.TimeoutExpired:
        return ("failed", None, f"fetching that upload took longer than {timeout}s", None)
    except OSError as e:
        return ("failed", None, f"could not work on that upload: {e.strerror or e}", None)

    out["url"] = url
    logger.info("vodsync %s: delta %s z %s", url,
                out.get("delta_s"), out.get("z"))
    return ("done", None, None, out)


HANDLERS = {"fetch": do_fetch, "promote": do_promote, "purge": do_purge,
            "rescan": do_rescan, "harvest": do_harvest,
            "music_probe": do_music_probe, "music_fetch": do_music_fetch,
            "clip": do_clip, "audit": do_audit, "probe": do_probe,
            "chat_repair": do_chat_repair, "pull": do_pull,
            "vodsync": do_vodsync}

_stop = False


def _on_signal(signum, _frame):
    """Finish what is in hand, then stop.

    Not an immediate exit: a promote interrupted between the rename and the
    report leaves the archive believing a file is still in quarantine that is
    not, and the whole point of the lease is that this end gets to finish a
    sentence.
    """
    global _stop
    _stop = True
    logger.info(f"signal {signum}: stopping after this job")


def handle(config: dict, job: dict) -> bool:
    kind = job.get("kind")
    fn = HANDLERS.get(kind)
    if not fn:
        ls_archive.report_job(config, job["id"], "failed",
                              error=f"this worker does not do {kind}")
        return False
    t0 = time.time()
    try:
        # Four, optionally. A handler that has findings to report — rescan does
        # — hands them back as the fourth; everything else answers in three and
        # this pads it, so no existing handler had to change.
        out = fn(config, job)
        status, result, err = out[0], out[1], out[2]
        found = out[3] if len(out) > 3 else None
    except Exception as e:
        # A handler that threw is a bug here, not a verdict on the job — but
        # the job still has to be answered, or it sits claimed until the lease
        # lapses and comes straight back to be crashed on again.
        logger.exception(f"{kind} {job['id'][:8]} crashed")
        status, result, err = "failed", None, f"the worker crashed: {type(e).__name__}: {e}"
        found = None
    if status != "done":
        logger.warning(f"{kind} {job['id'][:8]} failed: {err}")
    ls_archive.report_job(config, job["id"], status, result_path=result, error=err,
                          result=found)
    logger.debug(f"{kind} {job['id'][:8]} {status} in {time.time() - t0:.1f}s")
    return status == "done"


def preflight(config: dict, kinds, *, loud: bool = True) -> bool:
    """Resolve the roots and prove them before taking any work.

    Proved by writing, not by stat: a share that is mounted read-only, or
    mounted at all but with the wrong credentials, looks perfectly fine to
    os.path.isdir and fails on the first promote — after the archive has
    already been told the clip is approved.
    """
    ok = True

    def say(s):
        if loud:
            print(s)

    if not ls_archive.enabled(config):
        say("  archive_url / archive_token are not set — there is nothing to poll")
        return False
    say(f"  archive        {config['archive_url']}")

    m, q = media_root(config), quarantine_dir(config)
    # rescan reads the masters; it never writes to them.
    # music_fetch writes INTO the media tree rather than into quarantine — an
    # approved song is archive content and goes where the archive reads from.
    # `harvest` is in here now: it writes a tag's cover into posters/ under the
    # media root, which it did not used to do because it never fetched art at
    # all. `clip` is here for the same reason and was missed — it reads a
    # master off the media root and writes the cut into quarantine, so
    # `ls-jobs --kinds clip` used to pass preflight without checking either
    # root and then fail on the job.
    # `pull` writes the first copy of a file straight into the entry's
    # directory under the media root, which is the one thing `audit` beside it
    # never does -- an audit only reads. A worker that took a pull without
    # this would pass preflight and then die on the download, after the
    # bandwidth had been spent.
    need_media = bool({"promote", "purge", "rescan", "music_fetch",
                       "harvest", "clip", "pull"} & set(kinds))
    need_q = bool({"promote", "fetch", "clip"} & set(kinds))
    # A clip has a THIRD root and this check only knew two of them, so the bug
    # the `clip` entries above were added to prevent happened again one root
    # over: `--kinds clip` passed preflight and then died on the job with
    # "could not move the clip: Read-only file system". The cut is written by
    # the daemon into `clips_dir` and MOVED out of there, and a move unlinks
    # the source — so this worker needs write permission on a directory it
    # never names. See `clips_dir` for why it cannot be inferred from here.
    c = clips_dir(config)
    need_clips = "clip" in set(kinds)
    # The daemon mkdirs the clips dir on demand, so a fresh install has none
    # and refusing to take ANY work over that would be worse than the bug this
    # check exists for. Made here instead — idempotent, the same call the
    # daemon makes — so the write probe below has something to probe. A
    # creation that fails carries the answer in its errno, so it is kept and
    # reported rather than swallowed: EROFS here IS the missing
    # `ReadWritePaths=` entry, named before a job dies on it.
    clips_note = ""
    if need_clips and c and not os.path.isdir(c):
        try:
            os.makedirs(c, exist_ok=True)
        except OSError as e:
            clips_note = f"  CANNOT BE CREATED ({e.strerror or e})"

    for label, path, needed, why in (
            ("media root ", m, need_media,
             "set archive_media_root, or check that nas_path ends with archive_media_prefix"),
            ("quarantine ", q, need_q,
             "set archive_quarantine_dir"),
            ("clips dir  ", c, need_clips,
             "set clips_dir, or output — the recorder writes a live cut there")):
        if not needed:
            say(f"  {label}    (not needed for {','.join(kinds)})")
            continue
        if not path:
            say(f"  {label}    COULD NOT BE RESOLVED — {why}")
            ok = False
            continue
        note = ""
        if path == c and clips_note:
            note, ok = clips_note, False
        elif not os.path.isdir(path):
            note, ok = "  MISSING", False
        else:
            probe = os.path.join(path, f"{PART}preflight-{os.getpid()}")
            try:
                with open(probe, "wb") as f:
                    f.write(b"x")
                os.remove(probe)
            except OSError as e:
                note, ok = f"  NOT WRITABLE ({e.strerror})", False
        say(f"  {label}   {path}{note}")

    if ok and need_media and need_q:
        try:
            same = os.stat(m).st_dev == os.stat(q).st_dev
        except OSError:
            same = False
        say("  moves          rename(2), instant" if same else
            "  moves          DIFFERENT FILESYSTEMS — promote will copy the bytes")

    if "fetch" in kinds:
        say(f"  fetch hosts    {', '.join(setting(config, 'archive_fetch_hosts'))}")
        say(f"  fetch caps     {_mmss(int(setting(config, 'archive_fetch_max_s')))}"
            f", {setting(config, 'archive_fetch_max_mb')} MB")
    if "music_fetch" in kinds:
        d = music_dir(config)
        say(f"  music dir      {d}"
            + ("" if d and os.path.isdir(d) else "  WILL BE CREATED"))
        # Printed as "no limit" rather than as 0:00 / 0 MB, because a cap of
        # zero is the one this module ships with and a preflight that reads
        # "0:00" looks like the reason nothing downloads.
        m_s = max(0, int(setting(config, "archive_music_max_s")))
        m_mb = max(0, int(setting(config, "archive_music_max_mb")))
        say(f"  music caps     {_mmss(m_s) if m_s else 'no length limit'}"
            f", {f'{m_mb} MB' if m_mb else 'no size limit'}"
            f", gives up after {int(setting(config, 'archive_music_timeout_s')) // 60} min")
        say(f"  music format   {setting(config, 'archive_music_format')}")
    # Asked once for whichever kinds need it. It used to hang off `fetch`
    # alone, which would have let a music-only worker start up clean and then
    # fail every job on a binary that was never there.
    if {"fetch", "music_probe", "music_fetch"} & set(kinds):
        if not shutil.which(_ytdlp(config)[0]):
            say(f"  yt-dlp         NOT FOUND at {_ytdlp(config)[0]}")
            ok = False
    spooled = ls_archive.spooled_reports()
    if spooled:
        say(f"  spool          {spooled} finished job(s) still to report")
    return ok


def run(config: dict, *, kinds, once: bool = False, interval: int | None = None) -> int:
    worker = str(config.get("archive_worker_name") or socket.gethostname())[:64]
    idle = int(interval or setting(config, "archive_job_interval"))
    done = 0
    logger.info(f"ls-jobs: {worker} polling for {','.join(kinds)}, holding each "
                f"claim open up to {min(idle, 25)}s")
    #  THE THREE LISTS, COMPARED OUT LOUD. A kind with a handler that is not
    #  in `ls_archive.PI_KINDS` is filtered out of every claim this process
    #  makes -- the job waits for ever and nothing says why, which is exactly
    #  what `vodsync` did. Said here rather than raised: a recorder that
    #  refused to start over a list it could simply tell you about would be
    #  the worse of the two failures.
    mute = sorted(set(HANDLERS) - set(ls_archive.PI_KINDS))
    if mute:
        logger.warning("ls-jobs: this recorder can do %s and will never ask for "
                       "%s — add to ls_archive.PI_KINDS",
                       ",".join(mute), "it" if len(mute) == 1 else "them")
    #  And the other way: asked for and undoable is a claim that takes a job
    #  this process will fail on arrival.
    deaf = sorted(set(kinds) - set(HANDLERS))
    if deaf:
        logger.warning("ls-jobs: asking for %s with no handler for %s",
                       ",".join(deaf), "it" if len(deaf) == 1 else "them")
    while not _stop:
        # Before claiming, not after: a spooled report is about a job whose
        # lease may be about to lapse, and saying it is finished is what stops
        # the archive handing it out again.
        ls_archive.flush_reports(config)
        # And any Twitch VOD that had not been published when its broadcast
        # ended. Rate-limited inside to one Helix round trip per five minutes,
        # so putting it on a twenty-second loop costs nothing.
        try:
            ls_archive.flush_pending_ids(config)
        except Exception as e:      # never worth stopping the worker over
            logger.debug(f"pending vod ids: {e}")
        # One at a time. A fetch can run for minutes and the lease is five, so
        # claiming a handful would mean the ones waiting their turn lapse and
        # get handed out from under this worker.
        #
        # `wait` asks the archive to hold the request open instead of answering
        # "nothing" — so work starts when it is queued rather than up to
        # `idle` seconds later. That matters for anything a person is sitting
        # in front of: a clip cut, or looking a tag up in the catalogue.
        #
        # Bounded by `idle` so `--interval 5` still means "do not sit on a
        # socket longer than five seconds", and by 25 because that is the
        # ceiling the archive enforces anyway. `--once` waits for nothing: it
        # is a single pass over what is already there.
        hold = 0 if once else max(0, min(idle, 25))
        jobs = ls_archive.claim_jobs(config, worker=worker, kinds=kinds, limit=1,
                                     wait=hold)
        if not jobs:
            if once:
                break
            # Already waited inside the claim, so sleeping `idle` again on top
            # of it would double the latency this is here to remove. A short
            # breath instead, which is also what keeps a server that ignores
            # `wait` from becoming a busy loop.
            for _ in range(1 if hold else idle):
                if _stop:
                    break
                time.sleep(1)
            continue
        for job in jobs:
            if handle(config, job):
                done += 1
            if _stop:
                break
        if once:
            break
    return done


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="ls-jobs",
                                 description="Do what the tenma archive asks.")
    ap.add_argument("--once", action="store_true",
                    help="one pass through the queue, then exit")
    ap.add_argument("--check", action="store_true",
                    help="resolve and prove the roots, print them, exit")
    ap.add_argument("--kinds", default=None,
                    help=f"comma separated, from {','.join(ls_archive.PI_KINDS)}")
    ap.add_argument("--interval", type=int, default=None, help="seconds between polls")
    ap.add_argument("--config", default=None, help="path to config.json")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if a.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")

    try:
        config = ls_common.load_config(a.config)
    except Exception as e:
        print(f"config: {e}", file=sys.stderr)
        return 2

    raw = a.kinds or setting(config, "archive_job_kinds")
    wanted = raw.split(",") if isinstance(raw, str) else list(raw)
    kinds = [k.strip() for k in wanted if k.strip() in ls_archive.PI_KINDS]
    if not kinds:
        print(f"nothing to do: kinds must be some of {','.join(ls_archive.PI_KINDS)}",
              file=sys.stderr)
        return 2

    print(f"ls-jobs, doing {','.join(kinds)}")
    ready = preflight(config, kinds)
    if a.check:
        print("  ready" if ready else "  NOT READY")
        return 0 if ready else 1
    if not ready:
        print("  refusing to start — fix the above", file=sys.stderr)
        return 1

    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, _on_signal)
    n = run(config, kinds=kinds, once=a.once, interval=a.interval)
    logger.info(f"ls-jobs: stopped after {n} job(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
