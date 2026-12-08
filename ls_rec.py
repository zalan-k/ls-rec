#!/usr/bin/env python3
"""
ls-rec - Livestream recorder daemon and CLI.

Usage:
    ls-rec                       Start daemon (monitor + record)
    ls-rec run                   Same as above

    ls-rec status                Compact summary + per-stream health line
    ls-rec tail [YT|TW]          Live-tail current recording's log (Ctrl+C to exit)
    ls-rec check [youtube|twitch]    Force-probe for live streams
    ls-rec record <url>          Record live stream / watch if scheduled
    ls-rec watch <url>           Add URL to watch list
    ls-rec unwatch [url|N]       Remove from watch list

    ls-rec mark "what happened"  Write a !note into the stream's Obsidian entry
    ls-rec clip <when> [length]  Cut a clip from the recording already on disk
    ls-rec clip --all [length]   Cut every !note on the entry, clearing each !

    ls-rec mando <url> [--index N] [--type video|chat|both]
                                 Download VOD directly to NAS

YouTube recording uses yt-dlp's --live-from-start, pulling from the
broadcast start via DVR. One process per stream, no rotation. A watchdog
thread samples file size every 10s and restarts yt-dlp if it stalls.

`clip` cuts from the file the recorder is already writing -- no network, no
second download, no re-encode. It only ever reads an ACTIVE recording; a
finished broadcast is a normal file on the NAS and wants a normal editor.

`mark` writes nothing but a line of text: it appends

    - [ ] !Tenma ate an orange (00:42:13 / r00:41:09)

to the stream's Obsidian entry, where the first stamp is broadcast time (what
a player shows) and the second is the offset into the captured file. The `!`
is a queue marker for a later pass that cuts the clip and clears it.
"""

import os, re, glob, json, time, shlex, logging, subprocess, datetime, sys, signal, threading, socket, argparse, ls_common, ls_archive
from collections import deque
from pathlib import Path
from yt_dlp.utils import sanitize_filename

SOCKET_PATH = "/tmp/livestream-recorder.sock"

# ── Watchdog / sampling constants ─────────────────────────────────────────
SAMPLE_INTERVAL_S    = 10     # file-size sample period
SAMPLE_WINDOW        = 12     # ~2 min of samples kept per stream
WATCHDOG_STALL_S     = 300    # kill yt-dlp if file hasn't grown this long
#  A capture this long is one worth re-pulling from the start when its
#  manifest dies under it. Five hours on the dot, because that is where the
#  failure lives and a re-pull is hours of bandwidth: a two-hour stream that
#  dies this way completes as it always did.
RECOVER_AFTER_S      = 5 * 3600
STALL_DISPLAY_S      = 30     # status shows STALLED after this long
BITRATE_PROBE_MIN_MB = 30     # ffprobe once file reaches this size
RESTART_MAX          = 10     # bounded restart attempts per stream
RESTART_DELAY_S      = 15     # backoff between restart attempts

# ── when the liveness probe cannot answer ─────────────────────────────────
#
# 17 Sep, from a real incident. A bot-check at 06:04 put the YouTube probe on
# cookies for 24h, after which every probe TIMED OUT — about thirty in a row.
# Each round of three concluded "inconclusive; assuming still live", so the
# recorder chased a broadcast that had ended at 10:33: part 01 restarted twice,
# then part 02, then downloaded until it was killed by hand. Nothing was lost
# (part 01 held the whole 4h32m and chat seg 001 produced the lot) but the
# YouTube side never wrapped, because _handle_completion never ran.
#
# The probe failing open is right for a blip and wrong for an outage, and the
# difference is how long it lasts. So an assumed-live answer is now BOUNDED
# rather than either trusted or refused: a stream nobody can probe rotates a
# couple of times and then completes.
CHAT_IDLE_CAP        = 2      # empty chat segments before chat gives up


def read_truncation(log_path: str, tail_bytes: int = 4 << 20) -> str | None:
    """Why this part's download is short, "" if nothing says it is, None if unknown.

    YT-DLP FINISHING IS NOT YT-DLP FINISHING THE JOB. When a live manifest
    expires and cannot be renewed, it stops fetching fragments, reports
    `Download completed`, merges what it has and exits 0. What it leaves is a
    correct, playable, SHORT recording, and neither the exit code nor the file
    says so.

    Entry #775 is what that costs. The broadcast ended under the recorder an
    hour in; every later restart met a finished `part01.mp4`, said `has
    already been downloaded` and exited 0; and the truncation was first
    noticed the next day, by an audit inferring it from a length dispute
    against the Twitch capture. yt-dlp had said it plainly at the time, in the
    log, and nobody read the log.

    None is not False. A log that cannot be read has not been asked, and
    filing that as "not truncated" is the same class of mistake as the one
    above — a silence reported as an answer.
    """
    try:
        size = os.path.getsize(log_path)
        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            if size > tail_bytes:
                f.seek(size - tail_bytes)
                f.readline()        # drop the partial line the seek landed in
            text = f.read()
    except OSError:
        return None
    #  The warning alone appears on transient refreshes that then succeed, so
    #  it proves nothing by itself; `Giving up after` is what says this one
    #  did not come back.
    if ("Cannot find refreshed url for format" in text
            and "Giving up after" in text):
        return "yt-dlp could not renew the live manifest and finalised what it had"
    if "Did not get any data blocks" in text:
        return "yt-dlp got no data blocks from a fragment stream"
    if "fragment not found; Skipping fragment" in text:
        return "yt-dlp skipped fragments it could not fetch"
    return ""
BLIND_ROUNDS_LOUD    = 2      # inconclusive rounds before saying so once, loudly
ASSUMED_ROTATE_MAX   = 2      # rotations allowed while liveness is only ASSUMED
PARTNER_END_WINDOW_S = 900    # how long a sibling's clean end stays evidence

# ── Clipping constants ────────────────────────────────────────────────────
CLIP_TAIL_GUARD_S    = 5      # never cut closer than this to the live edge
CLIP_TIMEOUT_S       = 900    # ffmpeg wall-clock ceiling for one cut

# ═══════════════════════════════════════════════════════════════════════════
#  CLIP TIME PARSING
# ═══════════════════════════════════════════════════════════════════════════
#
#  Every accepted spelling of "when" resolves to one absolute epoch before
#  anything touches a file. Wall-clock is the only timebase that survives a
#  Twitch part rotation: the gap between part N dying and part N+1 spawning
#  exists in wall-clock but not on disk, so an offset measured from the start
#  of the recording drifts by the sum of every gap before it. Each part
#  instead carries the wall time it was spawned, and the epoch picks the part.
#
#  The SHAPE of the token picks the timebase, so there is no flag to remember
#  and no way for one string to mean two things:
#
#      -12m / -90s / -1h20m     that long ago
#      21:42 / 21:42:30         today, local wall clock
#      @1:23:45                 that far into the broadcast
#      2026.08.20 21:42         absolute (quote it, or 2026.08.20T21:42)
#      now                      right now

_DUR_RE   = re.compile(r"(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?", re.I)
_CLOCK_RE = re.compile(r"^(\d{1,3}):([0-5]?\d)(?::([0-5]?\d(?:\.\d+)?))?$")
_DATE_RE  = re.compile(r"^(\d{4})[.\-/](\d{1,2})[.\-/](\d{1,2})$")


def _parse_clock(s: str) -> float | None:
    """HH:MM[:SS] -> seconds. Two fields are HOURS:MINUTES, never MM:SS."""
    m = _CLOCK_RE.match(s.strip())
    if not m:
        return None
    h, mi, sec = m.group(1), m.group(2), m.group(3)
    if sec is None:
        return int(h) * 3600 + int(mi) * 60
    return int(h) * 3600 + int(mi) * 60 + float(sec)


def _parse_duration(s: str, bare_seconds: bool = False) -> float | None:
    """`5` -> 5 minutes (or seconds if bare_seconds). `90s` `5m` `1h` `1h30m`.
    Full `HH:MM:SS` also works.

    Two-field `5:00` is REJECTED rather than guessed. It reads as five
    minutes to a human and as five hours to _parse_clock, and silently
    cutting a five-hour clip is a worse outcome than an error message.
    """
    s = (s or "").strip().lower()
    if not s:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", s):
        return float(s) * (1 if bare_seconds else 60)
    if s.count(":") == 2:
        return _parse_clock(s)
    if ":" in s:
        return None
    m = _DUR_RE.fullmatch(s)
    if not m or not any(m.groups()):
        return None
    h, mi, sec = m.groups()
    return int(h or 0) * 3600 + int(mi or 0) * 60 + float(sec or 0)


def _fmt_hms(seconds: float) -> str:
    seconds = max(0, int(round(seconds)))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def _fmt_dur(seconds: float) -> str:
    """Compact and human: 90s, 12m, 1h20m, 3m00s."""
    seconds = max(0, int(round(seconds)))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h{m:02d}m"
    if m:
        return f"{m}m{s:02d}s" if s else f"{m}m"
    return f"{s}s"


def _local_dt(day: datetime.date, seconds_into_day: float) -> datetime.datetime:
    """Combine a local date with an offset into it.

    datetime.combine is used rather than midnight + timedelta because only
    the former asks the platform to resolve a naive local time; adding a
    raw 21h42m to midnight lands an hour off on the two DST days a year.
    """
    total = int(seconds_into_day)
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    base = datetime.datetime.combine(day, datetime.time(h % 24, m, s))
    return base + datetime.timedelta(days=h // 24)


_NOTE_RE = re.compile(r"^!\s*(?P<text>.*?)\s*\((?P<stamp>[^)]*)\)\s*$")


def _parse_note(raw: str) -> dict | None:
    """Parse a `!` note back into a clip request.

    Accepts everything `mark` writes and everything you would plausibly type
    by hand:

        !text (00:16:00 / r00:15:00)      both stamps -- prefer the r one
        !text (r00:15:00)                 broadcast start was unknown
        !text (00:42:13)                  hand-written, broadcast-relative
        !text (00:42:13, 4m)              with an explicit length

    The trailing stamp wins because `mark` writes the record-relative one
    last, and that one needs no conversion and cannot be missing.
    """
    m = _NOTE_RE.match(raw.strip())
    if not m:
        return None
    parts = [p.strip() for p in m.group("stamp").split(",")]
    times = [t.strip() for t in parts[0].split("/") if t.strip()]
    if not times:
        return None
    tok  = times[-1]
    secs = _parse_clock(tok.lstrip("rR"))
    if secs is None:
        return None
    return {
        "text":        m.group("text"),
        "offset":      secs,
        "from_record": tok[:1] in ("r", "R"),
        "length":      _parse_duration(parts[1]) if len(parts) > 1 else None,
    }


def _looks_like_time(tok: str) -> bool:
    """Is this leading-dash token `-12m` rather than a mistyped flag?

    Needed because the most natural way to say when is also the one shape
    that collides with option syntax.
    """
    return tok.startswith("-") and _parse_duration(tok[1:]) is not None


def _parse_when(tokens: list[str], now: float,
                stream_zero: float | None) -> tuple[float, str, list[str]]:
    """Consume the leading token(s) of `tokens` as one instant.

    Returns (epoch, human description, remaining tokens).
    `stream_zero` is the broadcast-start epoch, needed only for `@` offsets.
    """
    if not tokens:
        raise ValueError("missing <when>")
    tok, rest = tokens[0], tokens[1:]

    if tok.lower() == "now":
        return now, "now", rest

    # -12m : that long ago. Bare numbers here are MINUTES, matching <length>.
    if tok.startswith("-"):
        d = _parse_duration(tok[1:])
        if d is None:
            raise ValueError(f"bad relative time {tok!r} (try -12m, -90s, -1h20m)")
        return now - d, f"{_fmt_dur(d)} ago", rest

    # @1:23:45 : offset into the broadcast, the number a VOD player shows.
    if tok.startswith("@"):
        off = _parse_clock(tok[1:])
        if off is None:
            raise ValueError(f"bad stream offset {tok!r} (use @HH:MM:SS)")
        if stream_zero is None:
            raise ValueError("broadcast start unknown for this stream — "
                             "use a wall-clock time or -Nm instead")
        return stream_zero + off, f"broadcast +{_fmt_hms(off)}", rest

    # 2026.08.20 21:42  /  2026.08.20T21:42  /  2026.08.20_21:42
    datepart = timepart = None
    m = _DATE_RE.match(tok)
    if m:
        datepart = m.groups()
        if rest and _CLOCK_RE.match(rest[0]):
            timepart, rest = rest[0], rest[1:]
        else:
            raise ValueError(f"date {tok!r} needs a time after it "
                             f'(quote it: "{tok} 21:42")')
    else:
        for sep in ("T", "t", "_"):
            if sep in tok:
                a, _, b = tok.partition(sep)
                m2 = _DATE_RE.match(a)
                if m2 and _CLOCK_RE.match(b):
                    datepart, timepart = m2.groups(), b
                    break

    if datepart and timepart:
        y, mo, d = (int(x) for x in datepart)
        dt = _local_dt(datetime.date(y, mo, d), _parse_clock(timepart))
        return dt.timestamp(), dt.strftime("%Y-%m-%d %H:%M:%S"), rest

    # 21:42 : today, local.
    secs = _parse_clock(tok)
    if secs is not None:
        dt = _local_dt(datetime.date.fromtimestamp(now), secs)
        ep = dt.timestamp()
        # A clock time in the future means the broadcast crossed midnight and
        # you are naming a moment from last night, not one from this evening.
        if ep > now + 60:
            ep -= 86400
            dt = datetime.datetime.fromtimestamp(ep)
        return ep, dt.strftime("%Y-%m-%d %H:%M:%S"), rest

    raise ValueError(
        f"unrecognised time {tok!r} — use -12m, 21:42, @1:23:45, "
        f'or "2026.08.20 21:42"')


# ═══════════════════════════════════════════════════════════════════════════
#  LOGGING (daemon only — configured lazily so CLI commands stay clean)
# ═══════════════════════════════════════════════════════════════════════════

logger = logging.getLogger("ls-rec")
def _setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.FileHandler("livestream_recorder.log", encoding="utf-8"),
            logging.StreamHandler(
                stream=open(
                    sys.stdout.fileno(), mode="w", encoding="utf-8", buffering=1,
                )
            ),
        ],
    )

# ═══════════════════════════════════════════════════════════════════════════
#  COMMAND SERVER  (unix socket, runs inside daemon)
# ═══════════════════════════════════════════════════════════════════════════

class CommandServer:
    def __init__(self, recorder):
        self.recorder = recorder
        self.running = False
        self.server_socket = None

    def start(self):
        if os.path.exists(SOCKET_PATH):
            os.unlink(SOCKET_PATH)
        self.server_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.server_socket.bind(SOCKET_PATH)
        os.chmod(SOCKET_PATH, 0o666)
        self.server_socket.listen(1)
        self.server_socket.settimeout(1.0)
        self.running = True
        threading.Thread(target=self._serve, daemon=True).start()
        logger.info(f"  > Command server on {SOCKET_PATH}")

    def stop(self):
        self.running = False
        if self.server_socket:
            self.server_socket.close()
        if os.path.exists(SOCKET_PATH):
            os.unlink(SOCKET_PATH)

    def _serve(self):
        while self.running:
            try:
                conn, _ = self.server_socket.accept()
                try:
                    data = conn.recv(4096).decode("utf-8").strip()
                    if data:
                        response = self.recorder.handle_command(data)
                        conn.sendall(response.encode("utf-8"))
                finally:
                    conn.close()
            except socket.timeout:
                continue
            except OSError:
                break


# ═══════════════════════════════════════════════════════════════════════════
#  SOCKET CLIENT  (CLI side — sends command, prints response, exits)
# ═══════════════════════════════════════════════════════════════════════════

def _connect_socket(timeout: int = 35) -> socket.socket:
    if not os.path.exists(SOCKET_PATH):
        print("ERROR: ls-rec daemon is not running.")
        print("  Start with: ls-rec run")
        sys.exit(1)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(SOCKET_PATH)
    except ConnectionRefusedError:
        print("ERROR: Could not connect. Daemon may have crashed.")
        sys.exit(1)
    return sock


def send_command(command: str) -> str:
    """Send a command, return the response string."""
    sock = _connect_socket()
    try:
        sock.sendall(command.encode("utf-8"))
        chunks = []
        while True:
            try:
                data = sock.recv(4096)
                if not data:
                    break
                chunks.append(data)
            except socket.timeout:
                break
        return b"".join(chunks).decode("utf-8")
    except socket.timeout:
        print("ERROR: Command timed out.")
        sys.exit(1)
    finally:
        sock.close()


def send_command_and_print(command: str):
    print(send_command(command))


def do_tail(target: str | None):
    """Ask daemon for log path, then exec tail -F on it.

    Ctrl+C in tail terminates only this CLI process; the daemon and
    recording are untouched. tail -F follows the file by name and handles
    re-creation, so a yt-dlp restart mid-tail just keeps working.
    """
    cmd = "tail " + (target or "")
    response = send_command(cmd.strip()).strip()
    if response.startswith("PATH:"):
        log_path = response[5:].strip()
        if not os.path.exists(log_path):
            print(f"Log file not found yet: {log_path}")
            sys.exit(1)
        try:
            os.execvp("tail", ["tail", "-F", "-n", "100", log_path])
        except FileNotFoundError:
            print("'tail' not found on PATH.")
            sys.exit(1)
    else:
        print(response or "No response.")
        sys.exit(1)


# ═══════════════════════════════════════════════════════════════════════════
#  RECORDER DAEMON
# ═══════════════════════════════════════════════════════════════════════════

class LivestreamRecorder:
    def __init__(self):
        self.config = ls_common.load_config()
        self.active_streams: dict[str, dict] = {}
        self.watch_list: dict[str, dict] = {}       # ephemeral
        self.recorded_keys: set[str] = set()

        # State
        self.was_streaming = False
        self.monitoring_cooldown_until = None
        self.manual_termination_in_progress = False
        # obsidian_index -> (when, platform) for a capture that ended CLEANLY.
        # A dual-stream's two halves share an index, so one side finishing rc=0
        # is evidence the BROADCAST finished — which is the only signal
        # available when the other side's probe has gone blind. Only a clean
        # end counts: a partner that crashed or burned its restart budget says
        # nothing about whether she is still streaming, and one platform
        # falling over must not drag the other down with it.
        self._ended_clean: dict[int, tuple[float, str]] = {}
        self.last_check_time: dict[str, datetime.datetime | None] = {
            "youtube": None, "twitch": None,
        }

        # Filesystem
        Path(self.config["output"]).mkdir(parents=True, exist_ok=True)
        Path(self._clips_dir()).mkdir(parents=True, exist_ok=True)
        self._log_disk_space()

        # Signals
        self._orig_sigint = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGINT, self._handle_sigint)

        # Socket server
        self.command_server = CommandServer(self)

        # Background sampler/watchdog
        self._monitor_stop = threading.Event()
        threading.Thread(target=self._monitor_loop, daemon=True).start()

    # ── SIGINT ────────────────────────────────────────────────────────────

    def _handle_sigint(self, sig, frame):
        if self.manual_termination_in_progress:
            print("\nForce terminating...")
            signal.signal(signal.SIGINT, self._orig_sigint)
            os.kill(os.getpid(), signal.SIGINT)
            return

        if self.active_streams:
            print("\nCtrl+C — terminating yt-dlp gracefully...")
            self.manual_termination_in_progress = True
            for s in self.active_streams.values():
                # SIGTERM to video — yt-dlp will write its resume file and exit
                vp = s.get("video_process")
                if vp and vp.poll() is None:
                    try:
                        os.killpg(os.getpgid(vp.pid), signal.SIGINT)
                    except Exception:
                        pass
                # Stop chat
                if s.get("chat_stop_event"):
                    s["chat_stop_event"].set()
            self.monitoring_cooldown_until = (
                datetime.datetime.now()
                + datetime.timedelta(seconds=self.config["cooldown_duration"])
            )
            print("Press Ctrl+C again to force exit.")
            return

        print("\nShutting down...")
        signal.signal(signal.SIGINT, self._orig_sigint)
        os.kill(os.getpid(), signal.SIGINT)

    def _is_monitoring_allowed(self) -> bool:
        if self.monitoring_cooldown_until is None:
            return True
        if datetime.datetime.now() >= self.monitoring_cooldown_until:
            self.monitoring_cooldown_until = None
            logger.info("Cooldown ended. Resuming monitoring.")
            return True
        return False

    def _mark_termination_finished_if_idle(self):
        """If we were in manual termination and no streams remain, clear the flag."""
        if not self.manual_termination_in_progress:
            return
        active = [
            s for s in self.active_streams.values()
            if s.get("video_process") and s["video_process"].poll() is None
        ]
        if not active:
            print("All streams finished. Cooldown active.")
            self.manual_termination_in_progress = False

    # ── command dispatch ──────────────────────────────────────────────────

    def handle_command(self, command: str) -> str:
        # shlex, not split(): a quoted datetime ("2026.08.20 21:42") and a
        # multi-word --name have to survive the trip over the socket intact.
        try:
            parts = shlex.split(command)
        except ValueError:
            parts = command.split()
        if not parts:
            return ""
        cmd = parts[0].lower()
        if cmd == "status":
            return self._cmd_status()
        if cmd == "tail":
            return self._cmd_tail(parts[1] if len(parts) > 1 else None)
        if cmd == "check":
            p = parts[1] if len(parts) > 1 and parts[1] in ("youtube", "twitch") else None
            return self._cmd_check(p)
        if cmd == "record":
            return self._cmd_record(parts[1] if len(parts) > 1 else None)
        if cmd == "watch":
            return self._cmd_watch(parts[1] if len(parts) > 1 else None)
        if cmd == "unwatch":
            return self._cmd_unwatch(parts[1] if len(parts) > 1 else None)
        if cmd == "mark":
            return self._cmd_mark(parts[1:])
        if cmd == "clip":
            return self._cmd_clip(parts[1:])
        if cmd == "clipjob":
            # The RAW line, not `parts` — shlex has already eaten the JSON's
            # quotes by here. See _cmd_clipjob.
            return self._cmd_clipjob(command)
        # `clipjob` is deliberately absent from the usage line below: it is the
        # archive's verb, not a human's, and this string is what somebody gets
        # when they typo at the CLI.
        return ("Commands: status | tail [YT|TW] | check [youtube|twitch] | "
                "record <url> | watch <url> | unwatch [url|N] | "
                "mark <text> | clip <when> [length]")

    # ── status ────────────────────────────────────────────────────────────

    def _stream_health(self, stream: dict) -> str:
        """Compute the right-hand-side health string: speed | rate | size."""
        samples = stream.get("_samples")
        if not samples:
            return "starting..."

        now = time.time()
        last_size = samples[-1][1]

        # Stall indicator wins over everything else
        last_growth = stream.get("_last_growth_ts", now)
        stalled_for = now - last_growth
        if stalled_for >= STALL_DISPLAY_S:
            return f"STALLED {int(stalled_for)}s"

        # Size
        size_mb = last_size / (1024 * 1024)
        size_str = (f"{size_mb:.0f}MB" if size_mb < 1024
                    else f"{size_mb / 1024:.2f}GB")

        # Rate over last ~60s
        rate_str = "—"
        speed_str = "—"
        cutoff = now - 60
        recent = [s for s in samples if s[0] >= cutoff]
        if len(recent) >= 2:
            d_bytes = recent[-1][1] - recent[0][1]
            d_time = recent[-1][0] - recent[0][0]
            if d_time > 0:
                bps = d_bytes / d_time
                mbpm = bps * 60 / (1024 * 1024)
                rate_str = f"{mbpm:.0f}MB/min"
                bitrate = stream.get("_bitrate_bps")
                if bitrate:
                    speed = (bps * 8) / bitrate
                    speed_str = f"{speed:.1f}x"

        return f"{speed_str:>5}  {rate_str:>10}  {size_str:>8}"

    def _stream_status_line(self, stream: dict) -> str:
        plat = "YT" if stream["platform"] == "youtube" else "TW"
        idx = stream.get("obsidian_index", 0)
        title = stream.get("obsidian_title", "Unknown")
        if len(title) > 32:
            title = title[:29] + "..."
        elapsed = str(
            datetime.datetime.now() - stream["start_time"]
        ).split(".")[0]
        health = self._stream_health(stream)
        return f"  [{plat} {idx:03d}] {title:<32}  {elapsed:>8}   {health}"

    def _cmd_status(self) -> str:
        lines = []

        # ── Monitored ─────────────────────────────────────────────
        lines.append("")
        lines.append(" ─── Monitored ─────────────────────────────────────────────────────")
        t_w = 30
        defaults = [
            ("YT", self.config["youtube_handle"],
             f"{self._platform_interval('youtube')}s"
             + (" +cookies" if ls_common.youtube_anon_blocked() else "")),
            ("TW", self.config["twitch_user"], f"{self._platform_interval('twitch')}s"),
        ]
        watched = []
        for url, info in self.watch_list.items():
            plat = "TW" if "twitch.tv" in url else "YT"
            title = info.get("title", "Unknown")
            if len(title) > t_w - 3:
                title = title[:t_w - 3] + "..."
            start_ts = info.get("start_time")
            if start_ts:
                until = start_ts - time.time()
                if until > 0:
                    h, m = divmod(int(until) // 60, 60)
                    eta = f"~{h}h{m:02d}m"
                else:
                    eta = "should be live"
            else:
                eta = "unknown"
            watched.append((plat, title, eta))

        lines.append(f"  {'Platform'} │ {'Title':<{t_w}} │ Interval")
        lines.append(f"  ─────────┼─{'─' * t_w}─┼─────────────────────")
        for plat, name, interval in defaults:
            lines.append(f"  {plat:<8} │ {name:<{t_w}} │ {interval}")
        if watched:
            lines.append(f"  ─────────┼─{'─' * t_w}─┼─────────────────────")
            for plat, title, eta in watched:
                lines.append(f"  {plat:<8} │ {title:<{t_w}} │ {eta}")

        # ── Recording ─────────────────────────────────────────────
        lines.append("")
        lines.append(" ─── Recording ─────────────────────────────────────────────────────")
        if self.active_streams:
            lines.append(f"           Title                              Elapsed   Speed         Rate      Size")
            lines.append("  " + "─" * 78)
            for stream in self.active_streams.values():
                lines.append(self._stream_status_line(stream))
        else:
            lines.append("  (none)")

        # ── Last Checked ──────────────────────────────────────────
        lines.append("")
        lines.append(" ─── Last Checked ──────────────────────────────────────────────────")
        for plat in ("youtube", "twitch"):
            t = self.last_check_time.get(plat)
            ts = t.strftime("%H:%M:%S") if t else "never"
            lines.append(f"  {plat.capitalize():<7} │ {ts}")

        lines.append("")
        return "\n".join(lines)

    def _cmd_tail(self, target: str | None) -> str:
        """Resolve the log path for an active stream. Returns PATH:<path> or error."""
        if not self.active_streams:
            return "No active recordings."

        if target is None or target == "":
            if len(self.active_streams) == 1:
                stream = next(iter(self.active_streams.values()))
            else:
                return ("Multiple streams active. Use 'ls-rec tail YT' "
                        "or 'ls-rec tail TW'.")
        else:
            target_upper = target.upper()
            if target_upper not in ("YT", "TW"):
                return f"Unknown target: {target}. Use YT or TW."
            platform = "youtube" if target_upper == "YT" else "twitch"
            candidates = [s for s in self.active_streams.values()
                        if s["platform"] == platform]
            if not candidates:
                return f"No active {target_upper} recording."
            if len(candidates) > 1:
                return f"Multiple {target_upper} recordings active (unexpected)."
            stream = candidates[0]

        # Log extension depends on which recorder is in use.
        part_num = stream.get("_current_part_num")
        if part_num is None:
            return "No active part for this recording yet."
        log_path = os.path.join(
            self.config["output"],
            f"{stream['stream_title']}.part{part_num:02d}.log",
        )
        return f"PATH:{log_path}"

    def _cmd_check(self, platform: str | None) -> str:
        platforms = [platform] if platform else ["youtube", "twitch"]
        lines = []
        for plat in platforms:
            result = self._probe_platform(plat)
            if result:
                tag = "(recording)" if result["stream_key"] in self.active_streams else "(not recording)"
                lines.append(f"  ✔ {plat.upper()}: LIVE — {result['obsidian_title']} {tag}")
            else:
                lines.append(f"  ✗ {plat.upper()}: offline")
        return "\n".join(lines)

    def _cmd_record(self, target: str | None) -> str:
        if not target:
            return "Usage: record <youtube|twitch|url>"

        # Platform shorthand
        if target in ("youtube", "twitch"):
            result = self._probe_platform(target)
            if not result:
                return f"No live stream on {target}."
            if result["stream_key"] in self.active_streams:
                return f"Already recording: {result['obsidian_title']}"
            idx, dual = self._get_stream_index(target, datetime.datetime.now())
            self._start_recording(result, idx, dual)
            return f"✔ Recording {target.upper()}: {result['obsidian_title']} (#{idx:03d})"

        # Direct URL
        url = target
        data = ls_common.ytdlp_probe(self.config, url, playlist_items="1")
        if not data:
            return f"✗ Could not fetch: {url}"

        platform = "twitch" if "twitch.tv" in url else "youtube"
        title = data.get("fulltitle") or data.get("title") or "Unknown"
        video_id = data.get("id", "unknown")
        stream_key = f"{platform}_{video_id}"

        if stream_key in self.active_streams:
            return f"Already recording: {title}"

        if data.get("is_live", False):
            result = self._make_stream_info(platform, video_id, title, url,
                                            data=data)
            idx, dual = self._get_stream_index(platform, datetime.datetime.now())
            self._start_recording(result, idx, dual)
            return f"✔ LIVE — recording: {title} (#{idx:03d})"

        # Not live → add to watch list
        entry: dict = {"title": title, "last_check": time.time()}
        release_ts = ls_common.stream_start_epoch(data)
        if release_ts:
            entry["start_time"] = release_ts
            until = release_ts - time.time()
            h, m = divmod(int(until) // 60, 60)
            self.watch_list[url] = entry
            return f"✔ Watching: {title} (starts in ~{h}h{m:02d}m)"
        self.watch_list[url] = entry
        return f"✔ Watching: {title}"

    def _cmd_watch(self, url: str | None) -> str:
        if not url:
            return "Usage: watch <url>"
        entry: dict = {"title": "Unknown", "last_check": time.time()}
        data = ls_common.ytdlp_probe(self.config, url, playlist_items="1")
        if data:
            entry["title"] = data.get("fulltitle") or data.get("title") or "Unknown"
            release_ts = ls_common.stream_start_epoch(data)
            if release_ts:
                entry["start_time"] = release_ts
        self.watch_list[url] = entry
        return f"✔ Watching: {entry['title']}"

    def _cmd_unwatch(self, target: str | None) -> str:
        if not target:
            if not self.watch_list:
                return "Watch list is empty."
            lines = ["Watch list:"]
            for i, (url, info) in enumerate(self.watch_list.items(), 1):
                lines.append(f"  {i}) {info['title']}")
                lines.append(f"     {url}")
            return "\n".join(lines)
        if target in self.watch_list:
            removed = self.watch_list.pop(target)
            return f"✔ Removed: {removed['title']}"
        try:
            idx = int(target) - 1
            key = list(self.watch_list.keys())[idx]
            removed = self.watch_list.pop(key)
            return f"✔ Removed: {removed['title']}"
        except (ValueError, IndexError):
            return "✗ Not found in watch list."

    # ── probing ───────────────────────────────────────────────────────────

    def _probe_platform(self, platform: str) -> dict | None:
        """Probe configured channel for a live stream."""
        services = {
            "youtube": {
                "url": f"https://www.youtube.com/{self.config['youtube_handle']}/live",
                "playlist_items": "1",
            },
            "twitch": {
                "url": f"https://www.twitch.tv/{self.config['twitch_user']}",
                "playlist_items": None,
            },
        }
        svc = services[platform]
        data = ls_common.ytdlp_probe(
            self.config, svc["url"], playlist_items=svc["playlist_items"],
        )
        self.last_check_time[platform] = datetime.datetime.now()

        if not data or not data.get("is_live", False):
            return None

        video_id = data.get("id")
        if platform == "youtube":
            title = data.get("fulltitle")
            stream_url = f"https://www.youtube.com/watch?v={video_id}"
            obsidian_url = stream_url
        else:
            title = data.get("description")
            stream_url = svc["url"]
            # The channel, and NOT a VOD link — because there is no VOD yet.
            #
            # This probes twitch.tv/<user> while she is live, so yt-dlp's Twitch
            # extractor reports the STREAM id: the broadcast session. Twitch
            # mints the VOD when the broadcast ends, with a different number.
            # This line used to write `.../videos/<stream id>`, which is a URL
            # that has never resolved to anything, and every downstream reader
            # then trusted it as the VOD id — the archive keyed its capture on
            # it, the Obsidian entry carried it, and ls-audit read it back out
            # of that entry in preference to the Helix cache that knew better.
            #
            # The stream id is not lost: it stays in the recording's filename,
            # `[{video_id}]`, which is where the id resolution reads it from and
            # where find_vod_by_stream_id turns it into the real VOD id once the
            # broadcast has ended. ls-audit rewrites this line with the true
            # watch URL on its next pass.
            #
            # The `.lstrip('v')` that used to be here was the tell: only
            # yt-dlp's VOD extractor emits `v123`, so this line was written for
            # a case it is never given.
            obsidian_url = svc["url"]

        return self._make_stream_info(
            platform, video_id, title, stream_url, obsidian_url, data=data,
        )

    def _make_stream_info(self, platform, video_id, title, stream_url,
                          obsidian_url=None, data=None):
        """Build the info dict consumed by _start_recording."""
        timestamp = datetime.datetime.now().strftime("%Y-%m-%d_%H-%M")
        stream_title = sanitize_filename(f"{title} [{video_id}] @ {timestamp}")
        if obsidian_url is None:
            obsidian_url = (f"https://www.youtube.com/watch?v={video_id}"
                            if platform == "youtube" else stream_url)
        # Absolute broadcast start, epoch SECONDS, off the live probe. This is
        # the only moment it is available: the probe payload is discarded after
        # this call, and for Twitch it cannot be recovered once the stream ends.
        return {
            "platform":       platform,
            "video_id":       video_id,
            "stream_url":     stream_url,
            "stream_title":   stream_title,
            "obsidian_title": title,
            "obsidian_url":   obsidian_url,
            "stream_key":     f"{platform}_{video_id}",
            "stream_start_epoch": ls_common.stream_start_epoch(data) if data else None,
        }

    def _check_streams(self):
        if not self._is_monitoring_allowed():
            return
        now = datetime.datetime.now()
        for platform in ("youtube", "twitch"):
            last = self.last_check_time.get(platform)
            if last and (now - last).total_seconds() < self._platform_interval(platform):
                continue
            result = self._probe_platform(platform)
            if (result and result["stream_key"] not in self.active_streams and result["stream_key"] not in self.recorded_keys):
                logger.info(f"Live: {result['stream_title']}")
                idx, dual = self._get_stream_index(
                    platform, datetime.datetime.now(),
                )
                if dual:
                    logger.info(f"Dual-stream, sharing index {idx:03d}")
                self._start_recording(result, idx, dual)

    def _probe_watchlist(self):
        """Check watched URLs; start recording when they go live."""
        now = time.time()
        for url in list(self.watch_list.keys()):
            entry = self.watch_list[url]

            # Adaptive polling interval
            start_ts = entry.get("start_time")
            if start_ts:
                until = start_ts - now
                interval = (3600 if until > 4 * 3600
                            else 300 if until > 900
                            else 60)
            else:
                interval = 120

            if now - entry.get("last_check", 0) < interval:
                continue

            entry["last_check"] = now
            data = ls_common.ytdlp_probe(self.config, url)
            if not data:
                continue

            if not data.get("is_live", False):
                release_ts = ls_common.stream_start_epoch(data)
                if release_ts:
                    entry["start_time"] = release_ts
                continue

            # Stream went live
            platform = "twitch" if "twitch.tv" in url else "youtube"
            title = data.get("fulltitle") or data.get("title") or "Unknown"
            video_id = data.get("id", "unknown")
            if f"{platform}_{video_id}" in self.active_streams:
                continue

            result = self._make_stream_info(platform, video_id, title, url,
                                            data=data)
            idx, dual = self._get_stream_index(platform, datetime.datetime.now())
            logger.info(f"Watched stream live: {title}")
            self._start_recording(result, idx, dual)
            del self.watch_list[url]

    # ── recording ─────────────────────────────────────────────────────────

    def _platform_interval(self, platform: str) -> int:
        return int(self.config.get(f"check_interval_{platform}")
                   or self.config.get("check_interval", 60))

    def _dual_window(self) -> int:
        """Must exceed the slowest poll interval, or a lenient YouTube check
        misses the pairing and allocates a second obsidian index."""
        if self.config.get("dual_stream_window"):
            return int(self.config["dual_stream_window"])
        return (self.config["dual_stream_cycle"] * self.config["check_interval"]
                + max(self._platform_interval(p) for p in ("youtube", "twitch")))

    def _get_stream_index(self, platform: str,
                          start_time: datetime.datetime) -> tuple[int, bool]:
        """Get obsidian index, detecting dual-stream to share an index."""
        window = self._dual_window()
        other = "twitch" if platform == "youtube" else "youtube"
        for s in self.active_streams.values():
            if s["platform"] == other:
                diff = abs((start_time - s["start_time"]).total_seconds())
                if diff <= window:
                    return s["obsidian_index"], True
        return ls_common.obsidian_next_index(self.config), False

    def _start_recording(self, info: dict, obsidian_index: int, is_dual: bool):
        """Create obsidian + cache entries, init recording state, spawn video + chat."""
        platform       = info["platform"]
        video_id       = info["video_id"]
        obsidian_title = info["obsidian_title"]
        obsidian_url   = info["obsidian_url"]

        if is_dual:
            ls_common.obsidian_update_entry(
                self.config, obsidian_index, platform,
                title=obsidian_title, url=obsidian_url,
            )
        else:
            ls_common.obsidian_create_entry(
                self.config, obsidian_index, platform,
                obsidian_title, obsidian_url,
            )

        # One now() shared by the cache entry and the chat recorder's zero,
        # so record_start_epoch_ms is exactly the chat zero and not a second
        # reading taken a few lines later.
        record_start = datetime.datetime.now()
        stream_start = info.get("stream_start_epoch")

        #  ── FRAME ZERO, which is not the record start ─────────────────────
        #
        #  The wall time of media t=0 in the file about to be written. Under
        #  --live-from-start -- which is every YouTube capture -- yt-dlp
        #  rebuilds the stream from its beginning, so the file OPENS at the
        #  broadcast start and frame zero is `stream_start`, not now. On Twitch
        #  the file opens at the live edge and the two are the same number.
        #
        #  THIS IS THE BUG THIS EXISTS FOR. The archive's `local_start_wall` is
        #  defined as "wall time of frame 0 of OUR file", and the start packet
        #  was filling it with the moment yt-dlp was spawned. YouTube is polled
        #  every ten minutes, so on a from-start capture that number was up to
        #  ten minutes LATE -- and the theater, which seeks by
        #  (note - local_start_wall), therefore landed that far EARLY. On a
        #  real entry it was 9m29s out.
        #
        #  `_note_part_start` has computed this correctly for the clip timebase
        #  all along. It simply was never the number that got reported.
        #  `ls_common.frame_zero` is the one rule, shared with the clip
        #  timebase in `_note_part_start` — which had it right all along while
        #  this packet did not.
        from_start = (platform == "youtube")
        frame_zero, frame_zero_precision = ls_common.frame_zero(
            from_start, stream_start, record_start.timestamp())

        cache = ls_common.load_cache()
        channel = (self.config["youtube_handle"] if platform == "youtube"
                else self.config["twitch_user"])
        ls_common.upsert_vod(cache, {
            "id":             video_id,
            "platform":       platform,
            "title":          obsidian_title,
            "start_time":     record_start.isoformat(),
            "channel":        channel,
            "obsidian_index": obsidian_index,
            # ── chat sync ────────────────────────────────────────────────
            # start_time is NOT usable for this: it holds the record start
            # here, but --refresh later overwrites it with the broadcast
            # start derived from release_timestamp. These two are unambiguous
            # and upsert_vod skips None, so a failed probe leaves no key
            # rather than a misleading zero.
            "record_start_epoch_ms": int(record_start.timestamp() * 1000),
            "stream_start_epoch_ms": stream_start * 1000 if stream_start else None,
            # ── what this id IS ──────────────────────────────────────────
            # On Twitch yt-dlp gives us the BROADCAST id, because that is the
            # only id in existence while she is live; the VOD is minted at the
            # end and numbered separately. So this row is keyed by an id that
            # will never be a video, and ls-audit has to be able to tell.
            # Without the mark `find_vod` matched it like any other row, the
            # "do I need to ask Helix" guard said "no, I know that id", and the
            # correction that turns a broadcast into its VOD never ran — the
            # entry kept a /videos/<stream id> url that 404s.
            #
            # YouTube gets no mark: there the live id and the VOD id are one
            # number, so the recorder's row IS the video's row. upsert_vod
            # drops None, so that costs no key.
            "id_is": "stream" if platform == "twitch" else None,
        })
        ls_common.save_cache(cache)

        # The archive gets the same two numbers, and it is the only place they
        # are ever written down permanently. Never fatal: a failure here queues
        # and the recording carries on.
        try:
            ls_archive.post_start(
                self.config,
                platform=platform,
                video_id=video_id,
                title=obsidian_title,
                url=obsidian_url,
                obsidian_index=obsidian_index,
                broadcast_started_at=stream_start,
                record_started_at=int(record_start.timestamp()),
                frame_zero_at=int(frame_zero),
                frame_zero_precision_s=frame_zero_precision,
            )
        except Exception as e:
            logger.warning(f"archive start packet failed: {e}")

        stream_title = f"{obsidian_index:03d}_{info['stream_title']}"
        stream_key   = f"{platform}_{video_id}"
        self.recorded_keys.add(stream_key)

        self.active_streams[stream_key] = {
            "url":             info["stream_url"],
            "platform":        platform,
            "identifier":      video_id,
            "stream_title":    stream_title,
            "obsidian_title":  obsidian_title,
            "start_time":      record_start,
            "video_process":   None,
            "chat_thread":     None,
            "chat_stop_event": None,
            "obsidian_index":  obsidian_index,
            # Health & watchdog
            "_samples":            deque(maxlen=SAMPLE_WINDOW),
            "_last_size":          0,
            "_last_growth_ts":     time.time(),
            "_bitrate_bps":        None,
            "_watchdog_triggered": False,
            "_restart_count":      0,
            # Two more budgets, kept apart from _restart_count on purpose.
            # That one counts a process that keeps dying; these count how far
            # we will follow a GUESS about whether she is still streaming.
            "_blind_rounds":       0,   # consecutive unprobeable liveness rounds
            "_assumed_rotations":  0,   # rotations taken on an assumed-live source
            # Recording lifecycle
            "_from_start":       (platform == "youtube"),
            "_part_num":         0,      # Twitch: incremented per part. from-start: pinned to 1.
            "_current_part_num": None,
            # Clip timebase. record_start is when WE started pulling bytes;
            # stream_start is when the broadcast began. They are not the same
            # number and the difference is exactly what makes a naive
            # "00:08:30 into the stream" point at the wrong frame -- Twitch
            # can be a full check_interval late, YouTube from-start is ~0.
            "_record_start_epoch": record_start.timestamp(),
            "_stream_start_epoch": float(stream_start) if stream_start else None,
            #  Kept beside them because the sidecar reports it and the audit
            #  reads it: the wall time of media t=0, which is the broadcast
            #  start under --live-from-start and the spawn time otherwise.
            "_frame_zero_epoch": frame_zero,
            "_frame_zero_precision_s": frame_zero_precision,
            "_part_history":       [],
        }
        self._record_video(stream_key)
        self._record_chat(stream_key)

        # Don't make the badge wait for the next tick. The poll loop would get
        # to it within check_interval anyway, but "she went live" is exactly the
        # moment anyone is looking at the page, and a minute of dark badge while
        # the stream is plainly running is the one lag people notice.
        ls_archive.post_live(self.config, self.active_streams)

    def _record_video(self, stream_key: str):
        """Spawn yt-dlp for this stream.

        Twitch (live-edge): each call writes a fresh `<title>.partNN.<ext>`, so
        failure restarts produce new files that are concatenated at completion.

        YouTube (--live-from-start): always part01. A restart re-invokes yt-dlp
        against the SAME output template so it resumes its own download from
        .ytdl state, rather than re-pulling from the broadcast start.
        """
        stream = self.active_streams.get(stream_key)
        if stream is None:
            return

        url      = stream["url"]
        platform = stream["platform"]
        title    = stream["stream_title"]

        if stream.get("_recover_now"):
            #  FROM THE START, INTO A NEW PART. The only spawn that is both:
            #  part01's own download cannot be resumed once yt-dlp has merged
            #  it, so the broadcast is fetched again beside it and the merge
            #  keeps whichever reaches the end — see `_overlapping_parts`,
            #  which exists to stop the two being concatenated.
            stream["_recover_now"] = False
            stream["_part_num"] += 1
            part_num = stream["_part_num"]
        elif stream["_from_start"]:
            part_num = 1
            stream["_part_num"] = 1
        elif stream.get("_retry_part"):
            # A failed restart is the same part again, not the next one.
            # Advancing here logged "restart 1/10" beside "Part 03 started"
            # and left a trail of empty parts for the concat to pick up.
            stream["_retry_part"] = False
            part_num = stream["_part_num"]
        else:
            stream["_part_num"] += 1
            part_num = stream["_part_num"]
        stream["_current_part_num"] = part_num
        self._note_part_start(stream, part_num)

        output_template = f"{title}.part{part_num:02d}.%(ext)s"
        log_path = os.path.join(
            self.config["output"], f"{title}.part{part_num:02d}.log",
        )

        try:
            cmd = ls_common.ytdlp_live_cmd(
                self.config, url, platform, output_template, 
                from_start=stream["_from_start"]
            )
            log_fh = open(log_path, "ab", buffering=0)
            process = subprocess.Popen(
                cmd, cwd=self.config["output"],
                stdout=log_fh, stderr=subprocess.STDOUT,
                start_new_session=True
            )
            stream["video_process"]       = process
            stream["_video_log_fh"]       = log_fh
            stream["_last_growth_ts"]     = time.time()
            stream["_watchdog_triggered"] = False
            stream["_part_started_ts"]    = time.time()
            #  What this process can do, not what the recorder can: see
            #  `_cookie_flip_check`, which is the only reader.
            stream["_cookies_at_spawn"]   = ls_common.youtube_anon_blocked()
            logger.info(
                f"Part {part_num:02d} started: {title} "
                f"(PID {process.pid}, log: {os.path.basename(log_path)})"
            )

            threading.Thread(
                target=self._video_monitor,
                args=(stream_key, process, log_fh, title, part_num),
                daemon=True,
            ).start()
        except Exception as e:
            logger.error(f"Video start error: {e}")
            self.active_streams.pop(stream_key, None)
        
    def _record_chat(self, stream_key: str):
        """Spawn a chat recording thread (IRC for Twitch, yt-dlp for YouTube)."""
        stream = self.active_streams[stream_key]
        platform = stream["platform"]
        title = stream["stream_title"]
        stop_event = threading.Event()
        stream["chat_stop_event"] = stop_event

        if platform == "twitch":
            channel = self.config["twitch_user"]
            start_ms = int(stream["start_time"].timestamp() * 1000)
            output = os.path.join(self.config["output"], f"{title}.json")

            def run():
                ls_common.record_twitch_chat(
                    channel, start_ms, output, stop_event, logger,
                )
        else:
            def run():
                acc = os.path.join(self.config["output"], f"{title}.live_chat.json")

                def fold(segbase: str) -> bool:
                    if not ls_common.merge_chat_fragments(self.config["output"], segbase):
                        return False
                    segjson = os.path.join(self.config["output"], f"{segbase}.json")
                    try:
                        with open(acc, "a", encoding="utf-8") as o, \
                             open(segjson, encoding="utf-8") as s:
                            o.write(s.read())
                        os.remove(segjson)
                    except Exception as e:
                        logger.error(f"Chat fold failed ({segbase}): {e}")
                    return True

                # Two, not five. The five empties in the 17 Sep incident were
                # all AFTER the broadcast ended — correct answers to a question
                # that had stopped making sense — and each one is another
                # yt-dlp hit at exactly the wrong moment, since the reason the
                # probe went blind in the first place was a bot-check. Two
                # still tells "briefly empty" from "gone".
                seg, idle = 0, 0
                IDLE_CAP = CHAT_IDLE_CAP
                while not stop_event.is_set() and idle < IDLE_CAP:
                    seg += 1
                    log_path = os.path.join(
                        self.config["output"], f"{title}.chatseg{seg:03d}.log")
                    log_fh = None
                    started = time.time()
                    try:
                        cmd = ls_common.ytdlp_chat_cmd(
                            self.config, stream["url"], f"{title}.chatseg{seg:03d}.%(ext)s",
                        )
                        # A log file, NOT subprocess.PIPE: nothing drains the
                        # pipes, so once the 64KB buffer fills yt-dlp blocks
                        # mid-write. It also threw away the only evidence of
                        # why a segment came back empty.
                        log_fh = open(log_path, "ab", buffering=0)
                        proc = subprocess.Popen(
                            cmd, cwd=self.config["output"],
                            stdout=log_fh, stderr=subprocess.STDOUT,
                        )
                        while proc.poll() is None:
                            if stop_event.is_set():
                                proc.terminate()
                                try: proc.wait(timeout=5)
                                except subprocess.TimeoutExpired: proc.kill()
                                break
                            time.sleep(0.5)
                    except Exception as e:
                        logger.error(f"Chat error (seg {seg:03d}): {e}")
                    finally:
                        if log_fh:
                            try: log_fh.close()
                            except Exception: pass

                    got = fold(f"{title}.chatseg{seg:03d}")
                    idle = 0 if got else idle + 1
                    logger.info(
                        f"Chat seg {seg:03d} ran {time.time() - started:.0f}s, "
                        f"{'produced chat' if got else f'EMPTY ({idle}/{IDLE_CAP})'}: "
                        f"{title}")
                    if not got:
                        # Keep the log of an empty segment; it is the only
                        # record of why. Successful segments' logs are noise.
                        pass
                    elif os.path.exists(log_path):
                        try: os.remove(log_path)
                        except OSError: pass

                    if stop_event.is_set():
                        break
                    if not self._source_still_live(stream):
                        logger.info(f"Chat: {title} no longer live; stopping")
                        break
                    time.sleep(30)

                if idle >= IDLE_CAP:
                    logger.warning(
                        f"Chat gave up after {IDLE_CAP} empty segments while "
                        f"still live: {title}. See .chatseg*.log for why.")

                ls_common.merge_chat_fragments(self.config["output"], title)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        stream["chat_thread"] = thread
        logger.info(f"Chat recording started: {title}")

    # ── monitor / watchdog ────────────────────────────────────────────────

    def _source_still_live(self, stream: dict, attempts: int = 3,
                           default: bool = True, with_confidence: bool = False):
        """
        Only believe "ended" when a probe actually says so.

        An offline channel is a definitive answer, not a failed probe. Without
        that distinction a Twitch stream could never be seen to end: yt-dlp
        exits non-zero saying "is offline", the probe returned None, and three
        Nones read as inconclusive -- so the recorder rotated into a broadcast
        that had already finished and burned its whole restart budget.

        `default` is what a genuinely inconclusive result means, and it differs
        by caller: the chat loop keeps capturing (cheap), the video rotate does
        not (a live-edge part against an ended stream re-downloads the VOD).
        """
        def answer(live: bool, conf: str):
            """`with_confidence` tells the caller WHY, not just what.

            The rotation decision needs the difference — an observed "still
            live" may rotate freely, an assumed one may not — and a bool
            cannot carry it. Off by default so the three cheap callers are
            unchanged.
            """
            return (live, conf) if with_confidence else live

        for i in range(attempts):
            data, reason = ls_common.ytdlp_probe(
                self.config, stream["url"], playlist_items="1", with_reason=True)
            if data and data.get("id") == stream["identifier"]:
                stream["_blind_rounds"] = 0
                return answer(bool(data.get("is_live")), "confirmed")
            if reason == "offline":
                stream["_blind_rounds"] = 0
                return answer(False, "offline")   # the platform said so
            if i < attempts - 1:
                time.sleep(20)

        # Inconclusive. Said ONCE, loudly, rather than every round: the real
        # incident logged this same line ten times over eighteen minutes, which
        # reads as noise and buries the one fact that matters — the probe is
        # not inconclusive any more, it is UNAVAILABLE, and a bot-check is the
        # usual reason.
        blind = stream["_blind_rounds"] = stream.get("_blind_rounds", 0) + 1
        if blind == BLIND_ROUNDS_LOUD:
            logger.error(
                f"Liveness probe has failed {blind} rounds running for "
                f"{stream['stream_title']} — treating it as UNAVAILABLE, not "
                f"inconclusive. Usually a bot-check (see the cookie warning "
                f"earlier); rotations are now bounded at {ASSUMED_ROTATE_MAX}.")
        elif blind < BLIND_ROUNDS_LOUD:
            logger.warning(f"Liveness probe inconclusive x{attempts} for "
                           f"{stream['stream_title']}; assuming "
                           f"{'still live' if default else 'ended'}")
        return answer(default, "assumed")

    def _partner_ended_clean(self, stream: dict) -> bool:
        """Did the OTHER half of this dual-stream finish of its own accord?

        Three conditions, and each one is there to stop a false positive:

          · a shared `obsidian_index`, which is what makes two captures one
            broadcast rather than two coincidences;
          · a DIFFERENT platform, so a stream cannot read its own completion
            back as corroboration;
          · recently, because an index is reused across a re-record and a
            month-old end is not news.

        And the writer only records rc=0 natural ends, which is the constraint
        that matters: Twitch crashing must not drag YouTube down with it.
        """
        idx = stream.get("obsidian_index")
        if idx is None:
            return False
        rec = self._ended_clean.get(idx)
        if not rec:
            return False
        when, platform = rec
        return (platform != stream.get("platform")
                and (time.time() - when) <= PARTNER_END_WINDOW_S)

    def _part_merged(self, title: str, part_num: int) -> bool:
        """Is this part's FINISHED video already on disk?

        yt-dlp merges `partNN.f137.mp4` + `partNN.f140.mp4` into `partNN.mp4`
        and deletes the inputs. From that moment a re-invocation against the
        same output template can only say `has already been downloaded`.

        The per-format files are deliberately NOT this. While they exist the
        download still has `.ytdl` state to resume from, which is exactly the
        case the from-start part pinning exists to serve — so testing for the
        merged file and nothing else is what keeps the two apart.
        """
        base = os.path.join(self.config.get("output") or "",
                            f"{title}.part{part_num:02d}")
        return any(os.path.exists(base + ext) for ext in ls_common.VIDEO_EXTS)

    def _video_monitor(self, stream_key, process, log_fh, title, part_num):
        """Wait for yt-dlp exit, then classify: superseded / natural-end / failure."""
        process.wait()
        rc = process.returncode
        try:
            log_fh.close()
        except Exception:
            pass

        stream = self.active_streams.get(stream_key)
        if stream is None:
            return

        #  Read BEFORE any branch below returns. A superseded or manually
        #  stopped part still wrote a log, and what that log says about
        #  truncation is true whatever this monitor decides to do next.
        #  Sticky and first-wins: one short part makes the capture short, and
        #  a later clean part does not un-say it.
        why = read_truncation(os.path.join(
            self.config.get("output") or "", f"{title}.part{part_num:02d}.log"))
        if why:
            if not stream.get("_truncated_why"):
                stream["_truncated_why"] = why
                logger.warning(
                    f"Part {part_num:02d} is SHORT at source — {why}: {title}")
        elif why == "" and "_truncated_why" not in stream:
            #  Asked and answered clean. Distinct from never asked, which
            #  leaves the key absent so the sidecar can say "unknown".
            stream["_truncated_why"] = ""

        # Stale-monitor guard: a newer process already supersedes this one.
        if stream.get("video_process") is not process:
            logger.info(f"Part {part_num:02d} superseded (rc={rc}): {title}")
            return

        if self.manual_termination_in_progress:
            logger.info(f"Part {part_num:02d} stopped (manual): {title}")
            self._handle_completion(stream_key)
            self._mark_termination_finished_if_idle()
            return

        if rc == 0:
            if self.manual_termination_in_progress:
                live, conf = False, "manual"
            else:
                live, conf = self._source_still_live(stream, with_confidence=True)
                # A dual partner that ended CLEANLY is the only outside
                # evidence available once the probe has gone blind, and it is
                # good evidence: the two halves share an index because they are
                # one broadcast. Only consulted when the answer is ASSUMED — a
                # confirmed live stream needs no corroboration, and a partner's
                # clean end must never override an observation.
                if live and conf == "assumed" and self._partner_ended_clean(stream):
                    logger.warning(
                        f"Part {part_num:02d} rc=0, liveness unprobeable, but the "
                        f"other half of #{stream.get('obsidian_index')} ended "
                        f"cleanly — treating the broadcast as over: {title}")
                    live = False
            if live:
                elapsed = time.time() - stream.get("_part_started_ts", 0)
                if elapsed < 30:
                    #  PERMANENT, not pathological. A from-start part whose
                    #  merged file is already on disk cannot be resumed: yt-dlp
                    #  answers `has already been downloaded` and exits 0 in
                    #  under a second, every time, for ever. Backing off and
                    #  retrying ten times is two and a half minutes spent
                    #  rediscovering that, and #775 spent them while the
                    #  broadcast ran on for another three and a half hours.
                    #
                    #  Completing is not giving up on the stream. `_check_
                    #  platforms` keys on `{platform}_{video_id}`, so if she
                    #  comes back under a NEW broadcast id it is a new
                    #  stream_key, absent from active_streams and
                    #  recorded_keys, and starts normally as the other half of
                    #  the same entry. Holding this one open cannot catch that
                    #  and stops nothing else.
                    if stream["_from_start"] and self._part_merged(title, part_num):
                        #  ── OR FETCH IT AGAIN, IF IT WAS LONG ENOUGH ──────
                        #
                        #  Completing here is right and is still what happens
                        #  to most captures: there is nothing to resume and a
                        #  restart would only rediscover that. What it costs
                        #  is the TAIL — the part died to an expired manifest
                        #  while the broadcast ran on, and nothing else will
                        #  ever fetch those hours.
                        #
                        #  So for a capture that has already run long enough
                        #  to be worth the bandwidth, the broadcast is pulled
                        #  from the start a second time, beside the first. Two
                        #  from-start parts are the same footage twice and
                        #  must never be concatenated: `_overlapping_parts`
                        #  names the shorter and `_merge_parts` keeps whichever
                        #  actually reaches the end.
                        #
                        #  ONCE. A recovery that dies the same way completes,
                        #  or this is a loop that re-downloads the stream for
                        #  as long as it stays live.
                        began = (stream.get("_record_start_epoch")
                                 or stream.get("_part_started_ts") or 0)
                        ran = time.time() - float(began or time.time())
                        if (stream.get("_truncated_why")
                                and not stream.get("_recovered")
                                and ran >= RECOVER_AFTER_S):
                            stream["_recovered"] = True
                            stream["_recover_now"] = True
                            stream["_restart_count"] = 0
                            logger.error(
                                f"Part {part_num:02d} died to its manifest "
                                f"{ran / 3600:.1f}h in and cannot be resumed; "
                                f"pulling the broadcast again from the start "
                                f"into the next part. The two are not "
                                f"concatenated — the complete one is kept: "
                                f"{title}")
                            self._record_video(stream_key)
                            return
                        logger.error(
                            f"Part {part_num:02d} rc=0 instantly and its merged "
                            f"file is already on disk — a restart cannot add "
                            f"to it. Completing: {title}")
                        self._handle_completion(stream_key)
                        return
                    # Pathological: rc=0 within seconds while still live = the
                    # 642 "already downloaded" loop. Charge the budget and back
                    # off so it can't spin; give up after RESTART_MAX.
                    stream["_restart_count"] = stream.get("_restart_count", 0) + 1
                    if stream["_restart_count"] >= RESTART_MAX:
                        logger.error(f"Part {part_num:02d} rc=0 instant-looping {RESTART_MAX}x; stopping: {title}")
                        self._handle_completion(stream_key)
                        return
                    logger.warning(f"Part {part_num:02d} rc=0 after {elapsed:.0f}s, still live; backoff {stream['_restart_count']}/{RESTART_MAX}: {title}")
                    time.sleep(RESTART_DELAY_S)
                else:
                    # Healthy-length part that ended while still live: genuine
                    # resume, reset the budget.
                    #
                    # ...unless "still live" is an ASSUMPTION. Then the rotation
                    # gets its own budget, separate from `_restart_count`,
                    # because the two failures are different: that one counts a
                    # process that keeps dying, this one counts how far we are
                    # willing to follow a guess. Spend it and complete —
                    # a blip survives two rotations, an ended-and-unprobeable
                    # broadcast stops instead of downloading until somebody
                    # notices. Reset on any CONFIRMED answer, so a long stream
                    # that goes briefly blind does not accumulate toward this.
                    if conf == "assumed":
                        spent = stream["_assumed_rotations"] = \
                            stream.get("_assumed_rotations", 0) + 1
                        if spent > ASSUMED_ROTATE_MAX:
                            logger.error(
                                f"Part {part_num:02d} rc=0 and liveness still "
                                f"unprobeable after {ASSUMED_ROTATE_MAX} "
                                f"rotations; completing rather than chasing it: "
                                f"{title}")
                            self._handle_completion(stream_key)
                            return
                        logger.warning(
                            f"Part {part_num:02d} ended rc=0, liveness ASSUMED "
                            f"(probe blind); "
                            + ("resuming" if stream["_from_start"] else "rotating")
                            + f" {spent}/{ASSUMED_ROTATE_MAX}: {title}")
                    else:
                        stream["_assumed_rotations"] = 0
                        logger.warning(
                            f"Part {part_num:02d} ended rc=0 but {title} still "
                            f"live; " + ("resuming part 01 from its own state"
                                         if stream["_from_start"]
                                         else "rotating to live-edge"))
                    #  `_from_start` used to be cleared here, and that one
                    #  line was the doubling. It is False for Twitch from
                    #  setup, so clearing it only ever did anything on
                    #  YouTube — where live-edge does not mean "from now" but
                    #  "from the start of the DVR window", which on a fully
                    #  buffered stream is the broadcast start. The next part
                    #  re-pulled the whole stream and the concat wrote the
                    #  broadcast into itself.
                    #
                    #  Left set, `_record_video` sends the restart back to
                    #  part01 against the same output template and yt-dlp
                    #  resumes from its own `.ytdl` state — what that
                    #  function's docstring has always said the design is.
                    #
                    #  The liveness gate above is untouched. It never could
                    #  have caught this: the stream really is still live in
                    #  both the good case and the bad one, so it answers yes
                    #  either way. It decides WHETHER to carry on; this was
                    #  about HOW, which nothing was asking. The anti-loop
                    #  budgets are equally unaffected — `_restart_count`
                    #  catches an rc=0 returning inside 30 seconds, and a
                    #  resume that runs longer than that is downloading.
                    stream["_restart_count"] = 0
                    time.sleep(3)
                if stream_key in self.active_streams and not self.manual_termination_in_progress:
                    self._record_video(stream_key)
                return
            logger.info(f"Part {part_num:02d} complete (rc=0): {title}")
            # `clean_end`: this is the ONE path that means the broadcast ended
            # of its own accord. It is what the other half of a dual-stream is
            # allowed to read as evidence — see _partner_ended_clean.
            self._handle_completion(stream_key, clean_end=True)
            return
        
        # Non-zero: restart within the same recording session if budget allows
        restart_count = stream.get("_restart_count", 0)
        if restart_count >= RESTART_MAX:
            logger.error(
                f"Recording failed after {RESTART_MAX} restarts "
                f"(rc={rc}, part {part_num:02d}): {title}"
            )
            # The chat is a separate process and may be perfectly healthy.
            # Completing here kills it, which is how a YouTube capture that
            # could not get video threw away a whole stream's chat three
            # minutes in. Video and chat fail independently; let chat run on
            # and finish the capture when the broadcast actually ends.
            chat = stream.get("chat_thread")
            if chat and chat.is_alive() and self._source_still_live(stream):
                logger.warning(
                    f"Video abandoned but {title} is still live; chat keeps "
                    f"recording until the stream ends")
                stream["_video_abandoned"] = True
                threading.Thread(target=self._wait_chat_then_complete,
                                 args=(stream_key,), daemon=True).start()
                return
            self._handle_completion(stream_key)
            return

        stream["_restart_count"] = restart_count + 1
        stream["_retry_part"] = True
        logger.warning(
            f"yt-dlp exited rc={rc}, restart "
            f"{restart_count + 1}/{RESTART_MAX} in {RESTART_DELAY_S}s: "
            f"{title} part {part_num:02d}"
        )
        time.sleep(RESTART_DELAY_S)

        if self.manual_termination_in_progress:
            self._handle_completion(stream_key)
            self._mark_termination_finished_if_idle()
            return
        if stream_key not in self.active_streams:
            return

        self._record_video(stream_key)

    def _monitor_loop(self):
        """Background sampler: file growth + watchdog, every SAMPLE_INTERVAL_S."""
        while not self._monitor_stop.is_set():
            if self._monitor_stop.wait(SAMPLE_INTERVAL_S):
                return
            try:
                if self.manual_termination_in_progress:
                    continue
                now = time.time()
                for stream_key, stream in list(self.active_streams.items()):
                    try:
                        self._sample_stream(stream, now)
                        self._watchdog_check(stream_key, stream, now)
                        self._cookie_flip_check(stream_key, stream)
                    except Exception as e:
                        logger.error(f"Monitor error on {stream_key}: {e}")
            except Exception as e:
                logger.error(f"Monitor loop error: {e}")

    def _current_growing_file(self, title: str, part_num: int) -> str | None:
        """Largest non-sidecar file matching this part's prefix.

        Under --live-from-start the file that grows mid-recording is yt-dlp's
        in-progress fragment (`<title>.partNN.f<code>.<ext>`), not the merged
        `<title>.partNN.<ext>` (which only exists after yt-dlp finishes). For
        Twitch live-edge it's the part file itself. Taking the largest match
        works for both without hard-coding yt-dlp's fragment naming.
        """
        pattern = os.path.join(
            self.config["output"], f"{glob.escape(title)}.part{part_num:02d}*",
        )
        best, best_size = None, -1
        for p in glob.glob(pattern):
            base = os.path.basename(p)
            # NB: keep `.part` — under --live-from-start the growing format file
            # is `<title>.partNN.f<code>.<ext>.part` until that format completes.
            if base.endswith((".log", ".ytdl", ".json", ".concat.txt",
                              ".frag.json")):
                continue
            try:
                sz = os.path.getsize(p)
            except OSError:
                continue
            if sz > best_size:
                best, best_size = p, sz
        return best

    def _sample_stream(self, stream: dict, now: float):
        """Sample the growing file's size for the watchdog and bitrate probe."""
        title    = stream["stream_title"]
        part_num = stream.get("_current_part_num")
        if part_num is None:
            return

        file_path = self._current_growing_file(title, part_num)
        if not file_path:
            return

        try:
            size = os.path.getsize(file_path)
        except OSError:
            return

        samples   = stream["_samples"]
        last_size = stream.get("_last_size", 0)
        samples.append((now, size))
        if size > last_size:
            stream["_last_growth_ts"]     = now
            stream["_watchdog_triggered"] = False
        stream["_last_size"] = size

        # Bitrate: probe once across the entire recording, not per part
        if (stream.get("_bitrate_bps") is None
                and size > BITRATE_PROBE_MIN_MB * 1024 * 1024):
            bitrate = ls_common.probe_bitrate(file_path)
            if bitrate:
                stream["_bitrate_bps"] = bitrate
                logger.info(
                    f"Bitrate probed for {title}: "
                    f"{bitrate / 1_000_000:.2f} Mbps"
                )

    def _cookie_flip_check(self, stream_key: str, stream: dict):
        """Restart a YouTube part that has outlived its own access.

        A CAPTURE CANNOT CHANGE ITS MIND MID-FLIGHT. The recorder learns that
        anonymous access has been bot-checked and switches to cookies for
        everything it starts AFTERWARDS -- probes, later parts -- while the
        yt-dlp already holding part01 keeps the session it was born with.
        That session is now worth nothing the moment its format urls expire:
        the refresh re-asks the same anonymous clients, they no longer answer
        with those formats, and yt-dlp finalises what it has and exits 0.

        Entry: a stream that started 11:03 anonymous, was bot-checked at
        14:08, and died at 16:04 five hours in -- with the merged part01 on
        disk by then, which cannot be resumed at all. Between 14:08 and 16:04
        it was still resumable and nothing acted on the two hours of warning.

        RESUMABLE IS THE WHOLE CONDITION. While the per-format files are
        there, `.ytdl` state is there with them and a restart continues the
        same download -- now with cookies, because `ytdlp_live_cmd` reads the
        same flag this does. Once the merge has happened there is nothing to
        continue and killing the process would only lose what is running.

        Killing is the mechanism rather than a new road: the monitor sees a
        non-zero exit, spends one restart from the budget and re-invokes the
        same part. The failure modes that budget was built for are unchanged.
        """
        if stream.get("platform") != "youtube":
            return
        blocked = ls_common.youtube_anon_blocked()
        had = stream.get("_cookies_at_spawn")
        if had is None or blocked == had:
            return
        #  Only ever anonymous -> cookies. The other direction is access being
        #  restored, which costs a running capture nothing.
        if not blocked:
            stream["_cookies_at_spawn"] = blocked
            return
        proc = stream.get("video_process")
        if proc is None or proc.poll() is not None:
            return
        title = stream.get("stream_title")
        part_num = stream.get("_current_part_num")
        if title is None or part_num is None:
            return
        if self._part_merged(title, part_num):
            logger.error(
                f"Part {part_num:02d} was started without cookies and YouTube "
                f"has since bot-checked, but its merged file is already on "
                f"disk — nothing left to resume: {title}")
            stream["_cookies_at_spawn"] = blocked
            return
        logger.warning(
            f"Part {part_num:02d} was started without cookies and YouTube has "
            f"since bot-checked; restarting it so it resumes WITH them before "
            f"its urls expire: {title}")
        stream["_cookies_at_spawn"] = blocked
        stream["_retry_part"] = True
        try:
            proc.terminate()
        except Exception as e:                           # noqa: BLE001
            logger.error(f"Could not stop part {part_num:02d}: {e}")

    def _watchdog_check(self, stream_key: str, stream: dict, now: float):
        """Kill yt-dlp if file hasn't grown in WATCHDOG_STALL_S seconds."""
        if stream.get("_watchdog_triggered"):
            return
        vp = stream.get("video_process")
        if not vp or vp.poll() is not None:
            return  # process gone; monitor() handles
        last_growth = stream.get("_last_growth_ts")
        if last_growth is None or (now - last_growth) < WATCHDOG_STALL_S:
            return
        stream["_watchdog_triggered"] = True
        logger.warning(
            f"Watchdog: no file growth for {WATCHDOG_STALL_S}s in "
            f"{stream['stream_title']}, killing yt-dlp (PID {vp.pid})"
        )
        try:
            threading.Thread(target=self._stop_process, args=(vp,), kwargs={"timeout": 10}, daemon=True).start()
        except Exception as e:
            logger.error(f"Watchdog terminate failed: {e}")

    def _find_part_files(self, stream_title: str) -> list[str]:
        """The parts THIS recorder wrote, and nothing else.

        Identified POSITIVELY. This used to be a denylist — glob everything
        matching `<title>.part*.*` and skip whatever looked like a yt-dlp
        intermediate, by the pattern `.partNN.fNNN.ext`.

        A denylist here is a doubled recording. yt-dlp writes a per-format
        file beside the merged one, and `f\d+` only recognises a numeric
        format id: anything else it emits under this template — an HLS or
        storyboard id, a suffix nobody anticipated — was not recognised, was
        taken for a second PART, and was concatenated onto the merged file
        that already contained the same footage. The output is then exactly
        twice as long as the stream, and every number downstream believes it:
        the vault duration, the card, the timeline, and the chat-coverage
        check, which then reports hours of chat missing from a complete log
        and offers to download them.

        The output template is `f"{title}.part{part_num:02d}.%(ext)s"`, so a
        part this recorder made is exactly that and nothing more — two
        digits, then one known video extension, then the end of the name. A
        file that does not match was written by something else, whatever it is
        called, and the concat is not the place to find out.
        """
        output_dir = self.config["output"]
        want = re.compile(
            r"^" + re.escape(stream_title) + r"\.part\d{2}"
            + r"(?:" + "|".join(re.escape(e) for e in ls_common.VIDEO_EXTS) + r")$",
            re.IGNORECASE)
        parts: list[str] = []
        skipped: list[str] = []
        for p in sorted(glob.glob(os.path.join(
                output_dir, f"{glob.escape(stream_title)}.part*.*"))):
            base = os.path.basename(p)
            if want.match(base):
                parts.append(p)
            elif not base.endswith((".log", ".part", ".ytdl", ".frag.json", ".temp")):
                skipped.append(base)
        #  Said out loud, because the bug this replaces was silent for months.
        #  A recording that leaves per-format files behind is normal; one that
        #  leaves something this does not recognise is worth a line in the log
        #  on the day somebody goes looking.
        if skipped:
            logger.info(f"parts: ignoring {len(skipped)} non-part file(s) "
                        f"beside {stream_title}: {', '.join(skipped[:4])}"
                        + (" …" if len(skipped) > 4 else ""))
        return parts

    def _cleanup(self, paths: list[str]):
        for p in paths:
            try:
                os.remove(p)
            except OSError:
                pass

    def _overlapping_parts(self, parts: list[str], history: list[dict] | None):
        """Which parts hold footage an earlier part already holds.

        THE DOUBLING. yt-dlp exits rc=0 while the broadcast is still live, so
        the recorder rotates off `--live-from-start` to live-edge and spawns
        the next part. That is right for Twitch, where the live edge means
        "from now". It is wrong for YouTube: the DVR window of a fully
        buffered stream reaches back to the broadcast start, so the new part
        re-pulls the WHOLE stream and the concat writes it twice. A recording
        that measures exactly 2.004x its own chat is this, every time.

        THE TEST IS WALL TIME, and it holds whatever the cause. A live-edge
        part records in realtime: it cannot contain more footage than the
        seconds it was actually running. One that pulled six hours of video in
        forty minutes was reading history, not recording. A from-start part is
        exempt by definition — downloading the past quickly is its whole job.

        Returns the paths to leave out. Never raises: a merge that cannot be
        checked is the merge this has always done.
        """
        if len(parts) < 2 or not history:
            return set()
        by_num = {}
        for h in history:
            by_num[h.get("num")] = h
        drop = set()
        now = time.time()

        #  ── AND TWO PARTS THAT BOTH START AT THE BROADCAST START ──────────
        #
        #  The clock test below cannot see this one, and says so: a from-start
        #  part downloads the past quickly by design, so holding more footage
        #  than it ran proves nothing about it. That exemption was written
        #  when only part01 was ever from-start. The truncation recovery makes
        #  a SECOND one — a part re-pulled from the start because the first
        #  died to an expired manifest — and two parts that both begin at zero
        #  are the same footage twice however honestly each was fetched.
        #
        #  One of them is a prefix of the other, so this names the shorter
        #  ones and `_merge_parts` keeps what is left. Which is the complete
        #  one is ITS question, not this one's: see the span check there,
        #  because "longest" and "reaches back to the start" are not the same
        #  claim and the difference is a recording with its head missing.
        froms = []
        for path in parts:
            m = re.search(r"\.part(\d{2})\.[^.]+$", os.path.basename(path))
            h = by_num.get(int(m.group(1))) if m else None
            if h and h.get("from_start"):
                froms.append((path, ls_common.probe_duration(path) or 0.0))
        if len(froms) > 1:
            longest = max(froms, key=lambda x: x[1])[0]
            for path, dur in froms:
                if path is longest:
                    continue
                logger.error(
                    f"parts: {os.path.basename(path)} and "
                    f"{os.path.basename(longest)} both start at the broadcast "
                    f"start ({int(dur)}s and "
                    f"{int(max(froms, key=lambda x: x[1])[1])}s) — one holds "
                    f"the other, so they must not be concatenated.")
                drop.add(path)
        for path in parts:
            m = re.search(r"\.part(\d{2})\.[^.]+$", os.path.basename(path))
            if not m:
                continue
            h = by_num.get(int(m.group(1)))
            if not h or h.get("from_start"):
                continue
            dur = ls_common.probe_duration(path)
            if not dur:
                continue
            #  How long it was running, from when it started to now — this is
            #  called at completion, so `now` is the end of the recording.
            ran = max(0.0, now - float(h.get("started_ts") or now))
            #  Five minutes of slack. Container durations and process
            #  bookkeeping differ by seconds legitimately, and the case this
            #  catches is off by hours.
            if dur > ran + 300:
                logger.error(
                    f"parts: {os.path.basename(path)} holds "
                    f"{int(dur)}s of video but was only recording for "
                    f"{int(ran)}s — it re-pulled the stream from the start "
                    f"instead of continuing, so it overlaps the part before it.")
                drop.add(path)
        return drop

    def _merge_parts(self, parts: list[str], dest_mp4: str,
                     history: list[dict] | None = None) -> tuple[bool, float | None]:
        if not parts:
            return False, None

        # Single part: YouTube from-start is already a merged mp4; Twitch wrote one file.
        if len(parts) == 1:
            src = parts[0]
            if src.lower().endswith(".mp4"):
                if os.path.abspath(src) != os.path.abspath(dest_mp4):
                    os.replace(src, dest_mp4)
            else:  # Twitch .ts → remux to mp4 (stream copy, no re-encode)
                r = subprocess.run(["ffmpeg", "-y", "-i", src, "-c", "copy", dest_mp4],
                                capture_output=True, text=True, timeout=1800)
                if not (os.path.exists(dest_mp4) and ls_common.probe_duration(dest_mp4)):
                    logger.error(f"Remux failed: {r.stderr[-300:]}")
                    return False, None      # leave src in place for recovery
                self._cleanup([src])
            dur = ls_common.probe_duration(dest_mp4)
            return (dur is not None), dur

        # Multi-part (Twitch restart recovery only): concat, stream copy.
        #
        #  A part that re-pulled the stream holds everything the parts before
        #  it hold. Concatenating them writes the broadcast twice, so the
        #  longest one is kept ALONE — it is the complete recording, and the
        #  others are prefixes of it.
        #
        #  Nothing is deleted here. `_cleanup` below only runs on the parts
        #  that were actually merged, so a part left out stays on disk where
        #  somebody can look at it, which is the whole point of noticing.
        overlap = self._overlapping_parts(parts, history)
        if overlap:
            keep = max(parts, key=lambda p: ls_common.probe_duration(p) or 0)
            #  ── LONGEST IS NOT THE SAME CLAIM AS COMPLETE ─────────────────
            #
            #  Keeping the longest alone is right when it reaches back to the
            #  broadcast start, which is what a re-pull does and why this
            #  branch exists. It is WRONG for one that starts late: YouTube's
            #  DVR window is not guaranteed to still hold the beginning hours
            #  later, and a part fetched from where the window now begins can
            #  be the longest file here while missing the first hour of the
            #  stream. Kept alone, that loses a head nothing can get back.
            #
            #  The span is the test. The first part started at the broadcast
            #  start; this runs at completion, so `now` is the end. Anything
            #  that genuinely covers the broadcast holds about that much.
            span = None
            if history:
                first = min((h.get("started_ts") for h in history
                             if h.get("started_ts")), default=None)
                if first:
                    span = time.time() - float(first)
            kdur = ls_common.probe_duration(keep) or 0.0
            if span and kdur < span - 300:
                #  The one that starts at zero is the first one. A correct
                #  short recording beats a longer one with its head missing,
                #  and both stay on disk either way.
                by_num_path = {}
                for p in parts:
                    m = re.search(r"\.part(\d{2})\.[^.]+$", os.path.basename(p))
                    if m:
                        by_num_path[int(m.group(1))] = p
                earliest = by_num_path.get(min(by_num_path)) if by_num_path else None
                if earliest and earliest != keep:
                    logger.error(
                        f"parts: {os.path.basename(keep)} is the longest "
                        f"({int(kdur)}s) but the broadcast ran {int(span)}s — "
                        f"it does not reach back to the start. Keeping "
                        f"{os.path.basename(earliest)} instead; everything "
                        f"stays on disk.")
                    keep = earliest
            logger.warning(
                f"parts: keeping {os.path.basename(keep)} alone and leaving "
                f"{len(parts) - 1} overlapping part(s) on disk rather than "
                f"concatenating the broadcast into itself.")
            return self._merge_parts([keep], dest_mp4)

        list_file = dest_mp4 + ".concat.txt"
        with open(list_file, "w") as f:
            for p in parts:
                f.write("file '%s'\n" % p.replace("'", r"'\''"))
        r = subprocess.run(["ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", list_file,
                            "-c", "copy", dest_mp4], capture_output=True, text=True, timeout=1800)
        dur = ls_common.probe_duration(dest_mp4)
        if os.path.exists(dest_mp4) and dur:
            self._cleanup(parts + [list_file])
            #  Named, not counted. "Merged 2 parts" is what this said while it
            #  was merging a file with its own duplicate, and a count cannot
            #  tell you that.
            logger.info(f"Merged {len(parts)} parts → {os.path.basename(dest_mp4)} "
                        f"[{', '.join(os.path.basename(x) for x in parts)}] "
                        f"= {int(dur)}s")
            return True, dur
        logger.error(f"Concat failed (rc={r.returncode}): {r.stderr[-300:]}")
        self._cleanup([list_file])           # leave parts in place for recovery
        return False, None


    # ══════════════════════════════════════════════════════════════════════
    #  CLIPPING
    # ══════════════════════════════════════════════════════════════════════
    #
    #  The bytes are already on local disk, so a clip is one ffmpeg stream
    #  copy: no network, no auth, no second download. Clipping therefore
    #  keeps working on days the extractor does not.
    #
    #  Clips go in their own directory, and that is load-bearing rather than
    #  tidiness. _current_growing_file() globs `<title>.partNN*` and takes
    #  the LARGEST match, so a clip left in the output dir under a matching
    #  prefix becomes the file the watchdog samples -- it would see no growth
    #  and force-restart a healthy recording. _find_part_files() would then
    #  sweep the same clip into the final concat.

    def _write_meta(self, stream: dict, platform: str, title: str,
                    duration, have_video: bool, have_chat: bool):
        """One capture's timings, beside the capture, in the audit's own words.

        The field names are `ls_audit._platform_timings`'s on purpose: a reader
        should not have to know which program wrote a sidecar in order to read
        one. What differs is the SOURCES — every value here is `recorder`,
        because the recorder measured it rather than ranking four guesses at it
        after the fact, and that is what makes this a witness.

        One file per capture rather than one per entry. A dual-stream completes
        twice, minutes apart and on different threads, and a shared per-entry
        file would be a read-modify-write race over the one record that cannot
        be rebuilt. `ls-audit` keeps writing the per-entry aggregate; that one
        is a derivation and may be rewritten freely.
        """
        nas = self.config.get("nas_path") or ""
        if not nas or not os.path.isdir(nas):
            return                       # nothing uploaded, nothing to sit beside
        stream_ms = stream.get("_stream_start_epoch")
        record_ms = stream.get("_record_start_epoch")
        doc = {
            "recorder": ls_common.CHAT_RECORDER_VERSION,
            "platform": platform,
            "video_id": stream.get("identifier"),
            "obsidian_index": stream.get("obsidian_index"),
            # Milliseconds, matching the sidecar the audit writes. The
            # recorder holds these as float seconds.
            "stream_start_epoch_ms": int(stream_ms * 1000) if stream_ms else None,
            "stream_start_source": "recorder (live probe)" if stream_ms else None,
            "stream_start_accuracy": "exact" if stream_ms else None,
            "record_start_epoch_ms": int(record_ms * 1000) if record_ms else None,
            "record_start_source": "recorder" if record_ms else None,
            "record_start_accuracy": "exact" if record_ms else None,
            #  FRAME ZERO, which the archive's `local_start_wall` is a reading
            #  of. Reported alongside the record start rather than instead of
            #  it: they are the same number on Twitch and up to ten minutes
            #  apart on a from-start YouTube pull, and the audit needs to know
            #  which it is holding. `from_start` says which axis frame zero is
            #  ON -- the broadcast start, or the moment we began pulling.
            "frame_zero_epoch_ms": (int(stream.get("_frame_zero_epoch") * 1000)
                                    if stream.get("_frame_zero_epoch") else None),
            "frame_zero_precision_s": stream.get("_frame_zero_precision_s"),
            "from_start": bool(stream.get("_from_start")),
            "duration_secs": duration,
            # The file's length as this recorder measured it on the way out,
            # which is a different fact from the platform's number for the
            # broadcast. Labelled, because one unlabelled duration is how those
            # two came to be compared as though they were one measurement.
            "duration_source": "recorder" if duration else None,
            #  SHORT, AND KNOWN TO BE SHORT. Without this the only evidence
            #  a capture was truncated is its length disagreeing with another
            #  recording of the same broadcast — which is an inference, is not
            #  available at all when there is no second recording, and cannot
            #  tell "this file is short" from "the other file is wrong".
            #  `read_truncation` has yt-dlp's own words for it. None means the
            #  log could not be read: not asked, which is not the same as no.
            "capture_truncated": (None if stream.get("_truncated_why") is None
                                  else bool(stream["_truncated_why"])),
            "capture_truncated_why": stream.get("_truncated_why") or None,
            "have_video": bool(have_video),
            "have_chat": bool(have_chat),
            "files": {"video": f"{title}.mp4" if have_video else None,
                      "chat": f"{title}.json" if have_chat else None},
        }
        path = os.path.join(nas, ls_common.meta_name(title))
        ls_common.write_meta(path, doc, by="recorder")
        logger.info(f"timings sidecar: {ls_common.meta_name(title)}")

    def _clips_dir(self) -> str:
        return (self.config.get("clips_dir")
                or os.path.join(self.config["output"], "clips"))

    # ── part timebase ─────────────────────────────────────────────────────

    def _note_part_start(self, stream: dict, part_num: int):
        """Record the wall time this part's file begins.

        `zero_epoch` is the wall time of media t=0 in the file being written:
        the broadcast start under --live-from-start (the file opens at the
        beginning of the stream), otherwise the moment yt-dlp was spawned
        (the file opens at the live edge).
        """
        hist = stream.setdefault("_part_history", [])
        now  = time.time()
        from_start = bool(stream.get("_from_start"))
        entry = {
            "num":        part_num,
            "started_ts": now,
            "from_start": from_start,
            #  The same rule the start packet uses, so the clip timebase and
            #  the archive's `local_start_wall` cannot drift apart again.
            "zero_epoch": ls_common.frame_zero(
                from_start, stream.get("_stream_start_epoch"), now)[0],
        }
        last = hist[-1] if hist else None
        if last and last["num"] == part_num and last["from_start"] == from_start:
            # Same part twice: --live-from-start resumes its own download from
            # .ytdl state and keeps its timebase; a Twitch retry rewrites the
            # part, so the timebase moves with it.
            if not from_start:
                hist[-1] = entry
            return
        hist.append(entry)

    def _resolve_part(self, stream: dict, epoch: float) -> tuple[dict, float] | None:
        """Absolute epoch -> (part entry, seconds into that part's file)."""
        hist = stream.get("_part_history") or []
        found = None
        for i, part in enumerate(hist):
            if epoch < part["zero_epoch"]:
                continue
            upper = hist[i + 1]["started_ts"] if i + 1 < len(hist) else None
            if upper is None or epoch < upper:
                found = (part, epoch - part["zero_epoch"])
        return found

    # ── source files ──────────────────────────────────────────────────────

    def _classify_media(self, path: str) -> str:
        """'muxed' | 'video' | 'audio' — what streams this file carries."""
        try:
            r = subprocess.run(
                ["ffprobe", "-v", "error", "-show_entries", "stream=codec_type",
                 "-of", "csv=p=0", path],
                capture_output=True, text=True, timeout=30,
            )
            types = {t.strip() for t in r.stdout.split() if t.strip()}
            if "video" in types and "audio" in types:
                return "muxed"
            if "video" in types:
                return "video"
            if "audio" in types:
                return "audio"
        except Exception:
            pass
        # ffprobe can refuse a half-written fragment; fall back to the name.
        base = os.path.basename(path).lower().removesuffix(".part")
        return "audio" if base.endswith((".m4a", ".opus", ".ogg", ".aac", ".mp3")) else "muxed"

    def _part_sources(self, title: str, part_num: int) -> list[tuple[str, str]]:
        """Media file(s) holding this part, as (path, kind).

        Twitch live-edge writes one file. YouTube --live-from-start writes
        video and audio as separate `.fNNN.` streams and only merges them when
        yt-dlp exits, so mid-recording there are two and the clip has to mux
        them back together itself.
        """
        pattern = os.path.join(
            self.config["output"], f"{glob.escape(title)}.part{part_num:02d}*")
        merged, frags = [], []
        for p in glob.glob(pattern):
            base = os.path.basename(p)
            if base.endswith((".log", ".ytdl", ".json", ".concat.txt",
                              ".frag.json", ".temp")):
                continue
            try:
                if os.path.getsize(p) <= 0:
                    continue
            except OSError:
                continue
            stem = base.removesuffix(".part")
            if re.search(r"\.part\d{2}\.f\d+(-\w+)?\.\w+$", stem):
                frags.append(p)
            elif re.fullmatch(rf"{re.escape(title)}\.part{part_num:02d}\.\w+", stem):
                merged.append(p)

        # A finished part beats the fragments it was built from.
        if merged:
            best = max(merged, key=os.path.getsize)
            return [(best, self._classify_media(best))]
        if not frags:
            return []

        picked: dict[str, tuple[str, int]] = {}
        for p in frags:
            kind = self._classify_media(p)
            size = os.path.getsize(p)
            if kind not in picked or size > picked[kind][1]:
                picked[kind] = (p, size)
        if "muxed" in picked:
            return [(picked["muxed"][0], "muxed")]
        return [(picked[k][0], k) for k in ("video", "audio") if k in picked]

    # ── the cut ───────────────────────────────────────────────────────────

    def _cut(self, sources: list[tuple[str, str]], offset: float,
             length: float, out_path: str) -> bool:
        """ffmpeg stream copy, on a worker thread. Input-side -ss to seek cheap.

        -c copy can only start on a keyframe, so the real start snaps back by
        up to one GOP (~2s Twitch, up to ~5s YouTube DASH). That is what the
        lead is for; re-encoding to land the frame exactly would cost minutes
        of CPU on a box already running two captures.
        """
        args = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y"]
        maps: list[str] = []
        for i, (path, kind) in enumerate(sources):
            args += ["-ss", f"{offset:.3f}", "-i", path]
            if kind in ("video", "muxed"):
                maps += ["-map", f"{i}:v:0?"]
            if kind in ("audio", "muxed"):
                maps += ["-map", f"{i}:a:0?"]
        args += maps + [
            "-t", f"{length:.3f}", "-c", "copy",
            "-avoid_negative_ts", "make_zero",
            "-movflags", "+faststart", out_path,
        ]
        name    = os.path.basename(out_path)
        started = time.time()
        try:
            r = subprocess.run(args, capture_output=True, text=True,
                               timeout=CLIP_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            logger.error(f"Clip timed out: {name}")
            return False
        took = time.time() - started
        got  = (ls_common.probe_duration(out_path)
                if os.path.exists(out_path) else None)
        if not got:
            logger.error(f"Clip failed: {name}: "
                         f"{(r.stderr or 'no output').strip()[-300:]}")
            return False
        # A short clip is not a failure: the recording simply does not reach
        # that far yet. Say so rather than pretending it is complete.
        short = f" (short: {_fmt_dur(got)} of {_fmt_dur(length)})" if got < length * 0.8 else ""
        logger.info(f"Clip written: {name} — {_fmt_dur(got)}, {took:.1f}s{short}")
        return True

    def _clip_out_path(self, stream: dict, start_epoch: float,
                       length: float, label: str | None) -> str:
        idx  = stream.get("obsidian_index")
        when = datetime.datetime.fromtimestamp(start_epoch).strftime("%Y-%m-%d_%H-%M-%S")
        bits = [f"{idx:03d}" if idx else stream["platform"], when, _fmt_dur(length)]
        if label:
            clean = sanitize_filename(label, restricted=True).strip("_")
            if clean:
                bits.append(clean[:60])
        base = "_".join(bits)
        path = os.path.join(self._clips_dir(), f"{base}.mp4")
        n = 2
        while os.path.exists(path):
            path = os.path.join(self._clips_dir(), f"{base}_{n}.mp4")
            n += 1
        return path

    # ── command ───────────────────────────────────────────────────────────

    def _pick_stream(self, platform: str | None) -> tuple[dict | None, str]:
        cands = [s for s in self.active_streams.values()
                 if platform is None or s["platform"] == platform]
        if not cands:
            if platform:
                return None, f"No active {platform} recording."
            return None, ("No active recording — `clip` and `mark` both work "
                          "on a live capture only.")
        # Twitch first: it records at the live edge, so its file always holds
        # the moment you just watched. A from-start YouTube capture can be
        # minutes behind and simply not have those frames yet.
        cands.sort(key=lambda s: s["platform"] != "twitch")
        return cands[0], ""

    def _cmd_mark(self, argv: list[str]) -> str:
        """ls-rec mark <text> [--tw|--yt]

        Writes a `!`-prefixed note into the stream's Obsidian entry, stamped
        with both timebases: the broadcast time a player shows, and the offset
        into the file we actually captured. Those differ by however late the
        daemon noticed the stream — up to a full check interval on Twitch —
        so writing only one of them would make the note readable in exactly
        one context and wrong in the other.
        """
        platform, words = None, []
        for a in argv:
            if a in ("--tw", "--twitch"):
                platform = "twitch"
            elif a in ("--yt", "--youtube"):
                platform = "youtube"
            else:
                words.append(a)
        text = " ".join(words).strip()
        if not text:
            return '\n  Usage: ls-rec mark "what happened" [--tw|--yt]\n'
        if text.startswith("["):
            # `![[...]]` is an Obsidian embed, not a note. Refusing beats
            # silently planting a broken transclusion in the vault.
            return "\n  Note cannot start with '[' — it would become an embed.\n"

        stream, err = self._pick_stream(platform)
        if stream is None:
            return f"\n  {err}\n"
        idx = stream.get("obsidian_index")
        if not idx:
            return "\n  That recording has no Obsidian entry to mark.\n"

        now  = time.time()
        rec0 = stream.get("_record_start_epoch")
        brd0 = stream.get("_stream_start_epoch")
        if not rec0:
            return "\n  No recording timebase for that stream.\n"
        rec   = _fmt_hms(now - rec0)
        brd   = _fmt_hms(now - brd0) if brd0 else None
        stamp = f"{brd} / r{rec}" if brd else f"r{rec}"
        note  = f"!{text} ({stamp})"

        if not ls_common.obsidian_append_note(self.config, idx, note):
            return f"\n  Could not write to Obsidian entry {idx:03d}.\n"
        logger.info(f"Mark on {stream['stream_title']}: {note}")

        out = ["", f"  {idx:03d}  {note}"]
        if not brd:
            out.append("  (broadcast start unknown — recording-relative only)")
        out += [f"  cut it with:  ls-rec clip @{brd or rec}", ""]
        return "\n".join(out)

    def _cmd_clip(self, argv: list[str]) -> str:
        """ls-rec clip <when> [length] [--tw|--yt] [--lead S] [--name T]"""
        platform = name = lead = None
        do_all = False
        pos: list[str] = []
        i = 0
        try:
            while i < len(argv):
                a = argv[i]
                if a in ("--tw", "--twitch"):
                    platform = "twitch"
                elif a in ("--yt", "--youtube"):
                    platform = "youtube"
                elif a in ("--all", "-a"):
                    do_all = True
                elif a in ("--lead", "-l"):
                    i += 1
                    lead = _parse_duration(argv[i], bare_seconds=True)
                    if lead is None:
                        return f"\n  Bad --lead value: {argv[i]!r}\n"
                elif a in ("--name", "-n"):
                    i += 1
                    name = argv[i]
                elif a.startswith("-") and not _looks_like_time(a):
                    return f"\n  Unknown option: {a}\n"
                else:
                    pos.append(a)
                i += 1
        except IndexError:
            return f"\n  Bad arguments: {' '.join(argv)}\n"

        if do_all and name:
            return "\n  --name has no meaning with --all (each note names its own).\n"
        if not pos and not do_all:
            return ("\n  Usage: ls-rec clip <when> [length] [--tw|--yt]\n"
                    "         ls-rec clip --all [length]\n"
                    "    -12m            12 minutes ago\n"
                    "    21:42           today, local time\n"
                    "    @1:23:45        that far into the broadcast\n"
                    '    "2026.08.20 21:42"\n')

        stream, err = self._pick_stream(platform)
        if stream is None:
            return f"\n  {err}\n"
        if not stream.get("_part_history"):
            return "\n  That recording has not written anything yet.\n"

        now = time.time()
        if lead is None:
            lead = float(self.config.get("clip_lead_s", 60))

        if do_all:
            all_len = None
            if pos:
                all_len = _parse_duration(pos[0])
                if all_len is None:
                    return f"\n  Bad length {pos[0]!r}.\n"
            return self._clip_all(stream, all_len, lead)

        brd = stream.get("_stream_start_epoch") or stream.get("_record_start_epoch")
        try:
            epoch, desc, pos = _parse_when(pos, now, brd)
        except ValueError as e:
            return f"\n  {e}\n"

        if pos:
            length = _parse_duration(pos[0])
            if length is None:
                return (f"\n  Bad length {pos[0]!r} — use 5 (minutes), 90s, "
                        f"5m, 1h30m or 00:05:00.\n")
        else:
            length = float(self.config.get("clip_length_s", 180))
        if length <= 0:
            return "\n  Length must be positive.\n"

        plan, err = self._plan_clip(stream, epoch, length, lead, name, now)
        if plan is None:
            # _plan_clip phrases reasons lowercase so --all can inline them
            # after an em dash; standing alone they want a capital.
            return f"\n  {err[:1].upper()}{err[1:]}\n"
        threading.Thread(target=self._cut,
                         args=(plan["sources"], plan["offset"],
                               plan["length"], plan["out"]),
                         daemon=True).start()

        lines = [
            "",
            "  Clip queued",
            f"    moment   {desc}",
            f"    from     {datetime.datetime.fromtimestamp(plan['start']):%Y-%m-%d %H:%M:%S}"
            f"  (−{_fmt_dur(lead)} lead)",
            f"    length   {_fmt_dur(plan['length'])}",
            f"    source   part {plan['part']:02d} @ {_fmt_hms(plan['offset'])}",
            f"    out      {plan['out']}",
        ]
        for n in plan["notes"]:
            lines.append(f"    note     {n}")
        lines += ["", "  (cutting in background — see the daemon log)", ""]
        return "\n".join(lines)

    # ── the archive's live cut ─────────────────────────────────────────────

    #: What the archive calls the two platforms, and what this file calls them.
    #: The archive's vocabulary is 'YT' / 'TW' — it is what `capture.platform`
    #: stores and what liveRecFor() returns — and the daemon's is the long name
    #: yt-dlp uses. A pass-through asks _pick_stream for an active "YT"
    #: recording and is told there is none, which is a confusing way to say
    #: "your two halves disagree about a two-value enum".
    #:
    #: DERIVED from ls_archive.PLATFORM, not typed out again. That table is the
    #: translation this project already had — five call sites on the outbound
    #: HTTP path use it, which is why the live badges in the browser have always
    #: said the right thing. The socket was simply a boundary nobody had crossed
    #: yet, so it never reached for it. Building the inbound direction from the
    #: outbound one means a third platform is added in one place: retyping a
    #: vocabulary is how db.js once refiled every tag in the archive as
    #: 'unknown', and the rule that came out of it applies here too.
    _PLATFORM_ALIASES = {
        **{long: long for long in ls_archive.PLATFORM},
        **{short.lower(): long for long, short in ls_archive.PLATFORM.items()},
    }

    def _cmd_clipjob(self, raw: str) -> str:
        """`ls-rec clip` for a machine: JSON in, JSON out.

        The archive's live-cut path ends here, and it is a thin verb over
        _plan_clip and _cut on purpose. The promise ls_jobs._clip_live makes on
        the other side is that "a clip from the browser is the same cut as one
        typed at `ls-rec clip`" — two planners would drift, and the one thing a
        clip must not be is a different two seconds depending on who asked.

        THE RAW LINE, not handle_command's `parts`. That dispatcher shlex-splits
        before reaching here and shlex eats quotes, so
        `clipjob {"at": 1, "name": "a b"}` arrives as
        ['clipjob', '{"at":', '1,', '"name":', 'a b}'] — the payload shredded
        before the handler sees it. The VERB is matched on the split form, where
        it is one bare word; the PAYLOAD comes off the original string.

        Every answer is JSON, refusals included, because the caller json.loads()
        it and reports anything else as "the recorder said: <text>". Not
        hypothetical: until this verb existed the dispatcher's human usage
        string came back, and that is exactly how it read from the far end.

        One thing this does NOT check: that the recording it picks is the
        broadcast the archive meant. The payload carries no stream id — the
        archive verified liveRecFor(stream) before enqueueing, so the only
        window is a stream ending and another starting between enqueue and
        execution, bounded by the five-minute lease. Recorded rather than
        guarded, because closing it means sending an id the daemon has no
        vocabulary for.
        """
        def no(why: str) -> str:
            return json.dumps({"ok": False, "error": why})

        bits = raw.split(None, 1)
        if len(bits) < 2:
            return no("the clip request carried no payload")
        try:
            req = json.loads(bits[1])
        except ValueError:
            return no("the clip request was not readable json")
        if not isinstance(req, dict):
            return no("the clip request was not an object")

        try:
            at = float(req["at"])
            length = float(req["length"])
        except (KeyError, TypeError, ValueError):
            return no("the request did not name a moment and a length")
        if length <= 0:
            return no("that is not a length")
        try:
            lead = (float(self.config.get("clip_lead_s", 60))
                    if req.get("lead") is None else float(req["lead"]))
        except (TypeError, ValueError):
            return no("that is not a lead")
        if lead < 0:
            return no("that is not a lead")

        asked = req.get("platform")
        platform = None
        if asked is not None:
            platform = self._PLATFORM_ALIASES.get(str(asked).strip().lower())
            if platform is None:
                return no(f"no such platform: {asked}")

        stream, err = self._pick_stream(platform)
        if stream is None:
            return no(err.rstrip(".").lower())
        if not stream.get("_part_history"):
            return no("that recording has not written anything yet")

        label = req.get("name")
        label = str(label)[:60] if label else None
        plan, err = self._plan_clip(stream, at, length, lead, label, time.time())
        if plan is None:
            return no(err)

        # Same thread launch as the CLI verb, so the daemon answers the socket
        # immediately and the caller waits on the FILE — which is what
        # _clip_live does, because ffmpeg writes the moov atom last and
        # +faststart rewrites the file to move it to the front.
        threading.Thread(target=self._cut,
                         args=(plan["sources"], plan["offset"],
                               plan["length"], plan["out"]),
                         daemon=True).start()
        logger.info(f"clipjob: part {plan['part']:02d} @ {_fmt_hms(plan['offset'])}"
                    f" for {_fmt_dur(plan['length'])} -> {plan['out']}")
        return json.dumps({
            "ok":       True,
            "out":      plan["out"],
            "part":     plan["part"],
            "offset":   plan["offset"],
            "start":    plan["start"],
            # `asked` is what was requested and `length` what the plan actually
            # cut — they differ whenever _plan_clip clamped at the live edge or
            # a part boundary, and the archive says so rather than handing over
            # a short file without comment.
            "asked":    length,
            "length":   plan["length"],
            "platform": stream["platform"],
            "notes":    plan["notes"],
        })

    def _plan_clip(self, stream: dict, epoch: float, length: float,
                   lead: float, label: str | None,
                   now: float) -> tuple[dict | None, str]:
        """Resolve one requested instant into a concrete ffmpeg job.

        Returns (plan, "") or (None, reason). Shared by the single-clip path
        and --all so both clamp, refuse and name files identically.
        """
        # The lead shifts the window earlier without lengthening it, so the
        # clip is exactly as long as asked and the named moment sits `lead`
        # seconds in. You notice a funny thing after it lands, and the
        # stream's own latency pushes the same way.
        start = epoch - lead
        notes = []

        first_zero = stream["_part_history"][0]["zero_epoch"]
        if start < first_zero:
            notes.append("clamped to the start of the recording")
            start = first_zero
        edge = now - CLIP_TAIL_GUARD_S
        if start >= edge:
            return None, (f"at (or past) the live edge — nothing on disk yet "
                          f"(wait {int(start - edge) + CLIP_TAIL_GUARD_S}s)")
        if start + length > edge:
            length = edge - start
            notes.append(f"trimmed to {_fmt_dur(length)} at the live edge")

        resolved = self._resolve_part(stream, start)
        if resolved is None:
            return None, "not inside any part of this recording"
        part, offset = resolved
        sources = self._part_sources(stream["stream_title"], part["num"])
        if not sources:
            return None, f"no media file on disk yet for part {part['num']:02d}"

        # A window starting in one part and ending after the next one began
        # would run off the end of the file it is cutting from.
        idx = stream["_part_history"].index(part)
        if idx + 1 < len(stream["_part_history"]):
            nxt = stream["_part_history"][idx + 1]["started_ts"]
            if start + length > nxt:
                length = nxt - start
                notes.append(f"trimmed to {_fmt_dur(length)} at the part boundary")

        return {
            "start":   start,
            "offset":  offset,
            "length":  length,
            "sources": sources,
            "part":    part["num"],
            "notes":   notes,
            "out":     self._clip_out_path(stream, start, length, label),
        }, ""

    # ── --all: cut every ! note on the current entry ───────────────────────

    def _clip_all(self, stream: dict, length: float | None,
                  lead: float) -> str:
        """Cut every `!` note under this stream's Obsidian entry, in order."""
        idx = stream.get("obsidian_index")
        if not idx:
            return "\n  That recording has no Obsidian entry to read.\n"
        pending = [n for n in ls_common.obsidian_entry_notes(self.config, idx)
                   if n.lstrip().startswith("!")]
        if not pending:
            return f"\n  No ! notes on entry {idx:03d}.\n"

        rec0 = stream.get("_record_start_epoch")
        brd0 = stream.get("_stream_start_epoch")
        now  = time.time()
        jobs, skipped = [], []
        for raw in pending:
            note = _parse_note(raw)
            if note is None:
                skipped.append((raw, "no timestamp"))
                continue
            zero = rec0 if note["from_record"] else brd0
            if not zero:
                skipped.append((raw, "no broadcast start for that timebase"))
                continue
            want = note["length"] or length or float(
                self.config.get("clip_length_s", 180))
            plan, err = self._plan_clip(stream, zero + note["offset"], want,
                                        lead, note["text"], now)
            if plan is None:
                skipped.append((raw, err))
                continue
            plan["raw"] = raw
            jobs.append(plan)

        if jobs:
            threading.Thread(target=self._run_all, args=(idx, jobs),
                             daemon=True).start()

        lines = ["", f"  Entry {idx:03d} — {len(jobs)} queued"
                     + (f", {len(skipped)} skipped" if skipped else "")]
        for p in jobs:
            lines.append(f"    {_fmt_hms(p['offset'])}  {_fmt_dur(p['length']):>6}  "
                         f"{os.path.basename(p['out'])}")
            for n in p["notes"]:
                lines.append(f"              ↳ {n}")
        for raw, why in skipped:
            lines.append(f"    skipped   {raw[:48]} — {why}")
        lines += ["", "  (cutting in order — ! clears as each one lands)", ""]
        return "\n".join(lines)

    def _run_all(self, index: int, jobs: list[dict]):
        """Cut queued clips one at a time, clearing each note as it lands.

        Sequential on purpose: they are stream copies off one disk so there
        is nothing to win by racing them, and one worker means only one
        writer touching the Obsidian file. A failed cut keeps its `!`, so
        the next --all retries it instead of losing it silently.
        """
        for p in jobs:
            if not self._cut(p["sources"], p["offset"], p["length"], p["out"]):
                continue
            cleared = p["raw"].lstrip()[1:].lstrip()
            if not ls_common.obsidian_replace_note(self.config, index,
                                                   p["raw"], cleared):
                logger.warning(f"Clip cut but ! not cleared: {p['raw'][:60]}")

    # ── completion & upload ───────────────────────────────────────────────

    def _stop_process(self, process, timeout=45):
        if process is None or process.poll() is not None:
            return
        try:
            pgid = os.getpgid(process.pid)
        except ProcessLookupError:
            return

        for sig, wait_s in ((signal.SIGINT, timeout),
                            (signal.SIGTERM, 15),
                            (signal.SIGKILL, 10)):
            try:
                os.killpg(pgid, sig)
            except ProcessLookupError:
                return            # group already gone — clean exit
            try:
                process.wait(timeout=wait_s)
                return
            except subprocess.TimeoutExpired:
                continue

    # Hard cap on holding a capture open for chat alone. Chat cannot reliably
    # see the broadcast end by itself, so liveness is what ends this, and the
    # cap is only a backstop against a probe that never gives a clear answer.
    ABANDONED_MAX_S = 12 * 3600

    def _wait_chat_then_complete(self, stream_key: str):
        """
        Hold the capture open for a chat whose video gave up — but only while
        the broadcast is actually live.

        Liveness decides, not the chat thread: chat has no view of the video
        stream ending and would otherwise sit in a segment loop indefinitely.
        Polls at the platform's own configured interval so this adds no
        traffic beyond what monitoring would have done anyway, and an
        inconclusive probe keeps waiting rather than discarding a live chat —
        ABANDONED_MAX_S is what guarantees it ends.
        """
        stream = self.active_streams.get(stream_key)
        if not stream:
            return
        title = stream["stream_title"]
        interval = self._platform_interval(stream["platform"])
        deadline = time.time() + self.ABANDONED_MAX_S
        reason = "cap reached"

        while time.time() < deadline:
            stream = self.active_streams.get(stream_key)
            if not stream:
                return                          # completed elsewhere
            chat = stream.get("chat_thread")
            if not (chat and chat.is_alive()):
                reason = "chat ended"
                break
            if not self._source_still_live(stream):
                reason = "stream ended"
                break
            time.sleep(interval)

        logger.info(f"Video abandoned, {reason}; completing: {title}")
        self._handle_completion(stream_key)     # sets chat_stop_event

    def _handle_completion(self, stream_key: str, upload: bool = True,
                           clean_end: bool = False):
        """Stop chat, merge parts, upload, write final metadata.

        `clean_end` means the broadcast ended by itself — rc=0 with the source
        confirmed or believed gone — as opposed to a manual stop, an exhausted
        restart budget, or a rotation we declined to follow. Only that case is
        published for the other half of a dual-stream to read.
        """
        if stream_key not in self.active_streams:
            return
        stream   = self.active_streams[stream_key]
        title    = stream["stream_title"]
        platform = stream["platform"]
        obs_idx  = stream.get("obsidian_index")
        logger.info(f"Completing: {title}")
        # Recorded BEFORE the work below, which uploads and can take minutes:
        # the partner's monitor may be deciding whether to rotate right now,
        # and evidence that arrives after it has already guessed is no use.
        if clean_end and obs_idx is not None:
            self._ended_clean[obs_idx] = (time.time(), platform)

        # Tracked out here because every `return` below is a real outcome the
        # archive wants: no parts, merge failed, upload failed, upload=False.
        # The packet fires from `finally` with whatever turned out to be true,
        # so a broadcast that happened and produced no file is recorded as a
        # broadcast with no file rather than as silence.
        _have_video = False
        _have_chat  = False
        _duration   = None

        try:
            self._stop_process(stream.get("video_process"))

            if stream.get("chat_stop_event"):
                stream["chat_stop_event"].set()
                chat = stream.get("chat_thread")
                if chat and chat is not threading.current_thread():
                    chat.join(timeout=15)

            if not upload or not os.path.exists(self.config["nas_path"]):
                return

            # ── Chat (.json) ──
            chat_file = os.path.join(self.config["output"], f"{title}.json")
            if os.path.exists(chat_file) and os.path.getsize(chat_file) > 100:
                chat_dst = os.path.join(self.config["nas_path"], f"{title}.json")
                _have_chat = self._upload(chat_file, chat_dst)

            # ── Video: merge parts → .mp4 with faststart → upload ──
            parts = self._find_part_files(title)
            if not parts:
                if stream.get("_from_start") and glob.glob(os.path.join(
                        self.config["output"], f"{glob.escape(title)}.part*.f*.*")):
                    logger.warning(
                        f"No merged file for {title}: yt-dlp left unmerged from-start "
                        f"fragments (stopped before its own merge). Fragments preserved; "
                        f"re-run yt-dlp to resume+finalize, or merge the f-streams manually."
                    )
                else:
                    logger.warning(f"No video parts found for: {title}")
                return

            merged_local = os.path.join(self.config["output"], f"{title}.mp4")
            ok, duration = self._merge_parts(parts, merged_local,
                                              stream.get("_part_history"))
            if not ok:
                logger.error(f"Merge failed; parts left in place for: {title}")
                return
            # A duration measured off the merged file is true whether or not the
            # upload then works, so it is claimed here rather than at the end.
            _duration = duration

            dst = os.path.join(self.config["nas_path"], f"{title}.mp4")
            if not self._upload(merged_local, dst):
                return
            _have_video = True

            # ── Obsidian + cache ──
            if obs_idx:
                ls_common.obsidian_update_entry(
                    self.config, obs_idx, platform,
                    stream_title=title, duration_seconds=duration,
                    video_ext=".mp4",
                )
            if duration:
                cache = ls_common.load_cache()
                vod   = ls_common.find_vod(cache, stream["identifier"], platform)
                if vod:
                    vod["duration"] = int(duration)
                    ls_common.save_cache(cache)
            logger.info(f"Uploaded and logged: {title}")

        except Exception as e:
            logger.error(f"Completion error for {title}: {e}")
        finally:
            try:
                ls_archive.post_done(
                    self.config,
                    platform=platform,
                    video_id=stream["identifier"],
                    stream_title=title,
                    duration_seconds=_duration,
                    video_ext=".mp4",
                    have_video=_have_video,
                    have_chat=_have_chat,
                )
            except Exception as e:
                logger.warning(f"archive completion packet failed: {e}")
            # The sidecar, here for the same reason the packet above is here:
            # it has to be written with whatever turned out to be true, and it
            # has to be written whether or not the archive took the packet.
            #
            # That second half is the point. `post_done` and `post_start` both
            # queue on a network failure or a 5xx, but a 4xx is logged and
            # DROPPED — deliberately, because retrying an identical bad packet
            # forever is worse. The cost of that, for one field, is specific:
            # after a refused start packet the broadcast start existed only in
            # vods.json, which is a cache and is going away. The live probe's
            # payload is discarded after `_make_stream_info`, and on Twitch the
            # number cannot be recovered once the stream ends — so this file is
            # its local durable copy, sitting beside the recording it measures.
            #
            # Never fatal: a sidecar that could not be written must not take a
            # finished recording down with it.
            try:
                self._write_meta(stream, platform, title, _duration,
                                 _have_video, _have_chat)
            except Exception as e:
                logger.warning(f"timings sidecar failed for {title}: {e}")
            # yt-dlp leaves fragments behind when a chat segment is killed
            # mid-write (.part-FragNN, orphan .live_chat.json), and an empty
            # part log per failed retry. None of it is recoverable data, and
            # left alone it accumulates in the output dir forever.
            out = self.config["output"]
            esc = glob.escape(title)
            junk = (glob.glob(os.path.join(out, f"{esc}.chatseg*.part-Frag*"))
                    + glob.glob(os.path.join(out, f"{esc}.chatseg*.ytdl"))
                    + glob.glob(os.path.join(out, f"{esc}.chatseg*.live_chat.json")))
            for lg in glob.glob(os.path.join(out, f"{esc}.part*.log")):
                try:
                    if os.path.getsize(lg) == 0:
                        junk.append(lg)
                except OSError:
                    pass
            if junk:
                self._cleanup(junk)
                logger.info(f"Removed {len(junk)} leftover temp file(s): {title}")

            self.active_streams.pop(stream_key, None)
            # AFTER the pop, not before: the heartbeat sends whatever this dict
            # holds, and sending it a line earlier would announce the stream
            # that just finished as still running.
            ls_archive.post_live(self.config, self.active_streams)
            logger.info(f"Cleanup done: {title}")

    def _upload(self, src: str, dst: str) -> bool:
        """Move file to NAS via rsync. Merge step already handles mp4 faststart,
        so this is just file transport now.
        """
        try:
            if os.path.exists(dst):
                logger.info(f"Already on NAS: {os.path.basename(src)}")
                os.remove(src)
                return True
            subprocess.run(
                ["rsync", "-av", "--remove-source-files", src, dst], check=True,
            )
            logger.info(f"Uploaded: {os.path.basename(src)}")
            return True
        except Exception as e:
            logger.error(f"Upload failed: {os.path.basename(src)}: {e}")
            return False

    # ── main loop ─────────────────────────────────────────────────────────

    def run(self):
        logger.info("=" * 60)
        logger.info("ls-rec starting")
        logger.info("=" * 60)
        logger.info(f"  > Check interval: YT {self._platform_interval('youtube')}s / "
                    f"TW {self._platform_interval('twitch')}s")
        logger.info(f"  > Cooldown: {self.config['cooldown_duration']}s")
        logger.info(f"  > Watchdog stall threshold: {WATCHDOG_STALL_S}s")
        logger.info("  > Archive: "
                    + (self.config.get("archive_url") if ls_archive.enabled(self.config)
                       else "off (archive_url/archive_token unset)"))
        self.command_server.start()
        print("-" * 80)

        try:
            while True:
                # Drain anything the archive missed while it was down. Before
                # the cooldown check on purpose: a backlog should clear whether
                # or not we are currently allowed to record.
                try:
                    ls_archive.flush(self.config)
                except Exception as e:
                    logger.warning(f"archive flush failed: {e}")

                # Say what is recording, every tick, whether or not anything
                # is. Up here beside flush() and above the cooldown check for
                # the same reason that one is: the `continue` below skips the
                # rest of the loop, and a tick that sends nothing reads to the
                # archive as "the recorder has gone quiet" rather than "nothing
                # is running" — which are different states and drawn
                # differently. Never fatal; post_live swallows its own failures.
                ls_archive.post_live(self.config, self.active_streams)

                # Cooldown after manual termination
                if not self._is_monitoring_allowed():
                    now = datetime.datetime.now()
                    remain = max(
                        0,
                        (self.monitoring_cooldown_until - now).total_seconds(),
                    )
                    pct = int(
                        20 * (1 - remain / self.config["cooldown_duration"])
                    )
                    ts = now.strftime("%H:%M:%S")
                    print(
                        f"[{ts}] Cooldown: "
                        f"[{'#' * pct}{'.' * (20 - pct)}] {remain:.0f}s"
                    )
                    time.sleep(self.config["check_interval"])
                    continue

                # Always probe, even while already recording
                self._check_streams()

                if self.active_streams:
                    if not self.was_streaming:
                        logger.info(f"Active: {len(self.active_streams)}")
                        self.was_streaming = True
                else:
                    if self.was_streaming:
                        logger.info("All streams ended, resuming monitoring")
                        self.was_streaming = False
                    now = datetime.datetime.now()
                    nxt = now + datetime.timedelta(
                        seconds=self.config["check_interval"],
                    )
                    print(
                        f"[{now.strftime('%H:%M:%S')}] "
                        f"No streams. Next: {nxt.strftime('%H:%M:%S')}"
                    )

                # Watch list
                if self.watch_list:
                    self._probe_watchlist()

                time.sleep(self.config["check_interval"])

        except KeyboardInterrupt:
            logger.info("Keyboard interrupt")
            self._shutdown()

    def _log_disk_space(self):
        try:
            stat = os.statvfs(self.config["output"])
            free = (stat.f_bavail * stat.f_frsize) / (1024 ** 3)
            logger.info(f"  > Disk: {free:.1f} GB free")
            if free < 10:
                logger.warning(f"Low disk space: {free:.1f} GB")
        except Exception:
            pass

    def _shutdown(self):
        logger.info("Shutting down...")
        self._monitor_stop.set()
        self.command_server.stop()
        for key in list(self.active_streams):
            self._handle_completion(key, upload=False)
        # A farewell, so a planned restart drops the badge now instead of three
        # intervals from now. Belt and braces — each _handle_completion above
        # already beat on its way out — but it also covers the case where one
        # of them threw, and it costs one request on a path taken once.
        ls_archive.post_live(self.config, self.active_streams)
        logger.info("Shutdown complete.")


def _count_chat_lines(path: str) -> int:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        return sum(1 for ln in f if ln.strip())


def _find_live_chat(nas_path: str, video_id: str,
                    exclude: str | None = None) -> str | None:
    """Existing non-posthoc chat json on NAS for this video_id."""
    ex = os.path.abspath(exclude) if exclude else None
    for path in sorted(glob.glob(os.path.join(nas_path, "*.json"))):
        if path.endswith(".posthoc.json"):
            continue
        if ex and os.path.abspath(path) == ex:
            continue
        if ls_common.extract_video_id_from_filename(os.path.basename(path)) == video_id:
            return path
    return None

def _merge_posthoc_chat(nas_path: str, video_id: str, posthoc: str):
    """Merge posthoc YT chat into the live capture in place.

    Live's pre-stream chat + any dropped middle ← backfilled by posthoc.
    Output replaces the live file under its existing name, so obsidian /
    audit links stay valid. No live capture → posthoc becomes canonical.
    """
    if not os.path.exists(posthoc):
        print("  ⚠ Posthoc chat not produced.")
        return

    live = _find_live_chat(nas_path, video_id, exclude=posthoc)
    if not live:
        canonical = posthoc[: -len(".posthoc.json")] + ".json"
        os.replace(posthoc, canonical)
        print(f"  ✔ Chat (posthoc only): {os.path.basename(canonical)}")
        return

    merge_script = os.path.join(ls_common.SCRIPT_DIR, "merge_yt_chats.py")
    tmp = live + ".merging"
    r = subprocess.run([sys.executable, merge_script, live, posthoc, "-o", tmp])

    # Safety: never let a bad merge shrink the live capture.
    if (r.returncode == 0 and os.path.exists(tmp)
            and _count_chat_lines(tmp) >= _count_chat_lines(live)):
        os.replace(tmp, live)
        os.remove(posthoc)
        print(f"  ✔ Chat merged → {os.path.basename(live)}")
    else:
        if os.path.exists(tmp):
            os.remove(tmp)
        print("  ⚠ Merge failed/suspect; live + posthoc both kept for manual merge.")

# ═══════════════════════════════════════════════════════════════════════════
#  MANDO  (direct VOD download — runs in your terminal, no daemon)
# ═══════════════════════════════════════════════════════════════════════════

def cmd_mando(args):
    config = ls_common.load_config()
    url = args.url
    dl_type = args.type or "both"
    prefix = args.index

    print("  ⌛ Fetching metadata...")
    data = ls_common.ytdlp_probe(config, url)
    if not data:
        print(f"  ✗ Could not fetch: {url}")
        sys.exit(1)

    title = data.get("title") or "Unknown"
    video_id = data.get("id", "unknown")
    platform = "twitch" if "twitch.tv" in url else "youtube"

    release_ts = ls_common.stream_start_epoch(data)
    upload_date = data.get("upload_date", "")
    if release_ts:
        ts_str = datetime.datetime.fromtimestamp(release_ts).strftime("%Y-%m-%d_%H-%M")
        start_iso = datetime.datetime.fromtimestamp(release_ts).isoformat()
    elif upload_date:
        ts_str = f"{upload_date[:4]}-{upload_date[4:6]}-{upload_date[6:]}_00-00"
        start_iso = datetime.datetime.strptime(upload_date, "%Y%m%d").isoformat()
    else:
        ts_str = datetime.datetime.now().strftime("%Y-%m-%d_%H-%M")
        start_iso = datetime.datetime.now().isoformat()

    safe_title = sanitize_filename(f"{title} [{video_id}] @ {ts_str}")
    if prefix is not None:
        safe_title = f"{int(prefix):03d}_{safe_title}"

    nas_path = config["nas_path"]
    os.makedirs(nas_path, exist_ok=True)

    print(f"  Title    : {title}")
    print(f"  ID       : {video_id}")
    print(f"  Platform : {platform}")
    print(f"  Saving as: {safe_title}")
    print(f"  Output   : {nas_path}")
    print("  " + "-" * 50)

    if dl_type in ("video", "both"):
        print("\n  ↓ Downloading video...")
        cmd = ls_common.ytdlp_vod_cmd(config, url, f"{safe_title}.%(ext)s")
        subprocess.run(cmd, cwd=nas_path)

    if dl_type in ("chat", "both"):
        print("\n  ↓ Downloading chat...")
        tdl = config.get("twitch_downloader_cli")
        if platform == "twitch" and tdl and os.path.exists(tdl):
            vod_id = url.rstrip("/").split("/")[-1]
            # Beside the live capture, not over it. See ls_common for why.
            chat_out = os.path.join(nas_path,
                                    ls_common.offline_pull_name(safe_title))
            subprocess.run([tdl, "chatdownload", "--id", vod_id, "-o", chat_out])
            if os.path.exists(chat_out):
                print(f"  ✔ Chat: {os.path.basename(chat_out)}")
                print("    Union it with whatever else is held: "
                      "ls-audit N --merge-chat")
        else:
            # Pull posthoc to a distinct name so it can't clobber a live capture.
            cmd = ls_common.ytdlp_chat_cmd(
                config, url, f"{safe_title}.posthoc.%(ext)s",
            )
            subprocess.run(cmd, cwd=nas_path)
            lc = os.path.join(nas_path, f"{safe_title}.posthoc.live_chat.json")
            posthoc = os.path.join(nas_path, f"{safe_title}.posthoc.json")
            if os.path.exists(lc):
                os.rename(lc, posthoc)

            if platform == "youtube":
                _merge_posthoc_chat(nas_path, video_id, posthoc)
            elif os.path.exists(posthoc):
                # This used to replace the canonical name, which on Twitch
                # meant the live IRC capture -- the only copy of the deletions
                # and the moderation record -- was overwritten by a VOD
                # download that by construction has neither. Now it lands
                # beside it and `--merge-chat` unions the two.
                landed = os.path.join(nas_path,
                                      ls_common.offline_pull_name(safe_title))
                os.replace(posthoc, landed)
                print(f"  ✔ Chat: {os.path.basename(landed)}")
                print("    Union it with whatever else is held: "
                      "ls-audit N --merge-chat")

    # Update cache
    cache = ls_common.load_cache()
    vod: dict = {
        "id":         video_id,
        "platform":   platform,
        "title":      title,
        "start_time": start_iso,
        "channel":    (data.get("channel") or data.get("uploader")
                       or config.get("youtube_handle", "")),
        "duration":   data.get("duration"),
    }
    if prefix is not None:
        vod["obsidian_index"] = int(prefix)
    ls_common.upsert_vod(cache, vod)
    ls_common.save_cache(cache)

    print("\n  ✔ Done. Cache updated.")


# ═══════════════════════════════════════════════════════════════════════════
#  CLI ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════════

def main():
    if len(sys.argv) < 2 or sys.argv[1] == "run":
        _setup_logging()
        recorder = LivestreamRecorder()
        recorder.run()
        return

    cmd = sys.argv[1]

    # Mando: direct download, no daemon
    if cmd == "mando":
        parser = argparse.ArgumentParser(prog="ls-rec mando")
        parser.add_argument("url", help="Stream/VOD URL")
        parser.add_argument("--index", type=int, help="Index prefix (e.g. 557)")
        parser.add_argument(
            "--type", choices=["video", "chat", "both"], default="both",
        )
        args = parser.parse_args(sys.argv[2:])
        cmd_mando(args)
        return

    # Tail: socket roundtrip, then exec tail -F
    if cmd == "tail":
        target = sys.argv[2] if len(sys.argv) > 2 else None
        do_tail(target)
        return

    # Everything else → daemon over socket.
    # shlex.join, not " ".join: `clip "2026.08.20 21:42" 5` and
    # `clip -12m 3 --name "monkey bit"` both have to arrive as the same
    # argv the shell handed us, not as a re-split word soup.
    send_command_and_print(shlex.join(sys.argv[1:]))


if __name__ == "__main__":
    main()
