import asyncio
from collections import deque
import json
import logging
import os
import random
import re
import tempfile
import time
from urllib.parse import quote

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, StreamingResponse

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("music-bridge")

app = FastAPI(title="XiaoZhi Free Cloud Music Bridge")

RADIO_MIRRORS = [
    "https://de1.api.radio-browser.info",
    "https://nl1.api.radio-browser.info",
    "https://at1.api.radio-browser.info",
]

RADIO_KEYWORDS = ("радіо", "радио", "radio", " fm", " фм", "fm ", "фм ")
UA_KEYWORDS = ("україн", "украин", "ukrain")

GENRE_TAG_MAP = {
    "рок": "rock",
    "поп": "pop",
    "джаз": "jazz",
    "блюз": "blues",
    "класич": "classical",
    "електрон": "electronic",
    "техно": "techno",
    "транс": "trance",
    "чил": "chill",
    "спокійн": "chill",
    "релакс": "chill",
    "для сну": "ambient",
    "сну": "ambient",
    "лофай": "lofi",
    "лоуфай": "lofi",
    "хіп": "hiphop",
    "реп": "rap",
    "новин": "news",
    "хіт": "hits",
    "диско": "disco",
    "метал": "metal",
    "драйв": "dance",
    "танц": "dance",
}

SURPRISE_QUERIES = [
    ("українська музика хіти", "music"),
    ("chill electronic lofi", "music"),
    ("classic rock hits", "music"),
    ("українське радіо", "radio"),
    ("synthwave retrowave", "music"),
    ("pop hits", "music"),
]

# Remember last 80 played track keys/titles to avoid repeats for 2-3+ hours
RECENT_PLAYED: deque[str] = deque(maxlen=80)

# Cache flat search results for 30 min so "Next" switches in ~1-2 seconds!
# key -> (timestamp, list of (webpage_or_direct_url, title, needs_ytdlp_resolve))
SEARCH_CACHE: dict[str, tuple[float, list[tuple[str, str, bool]]]] = {}
SEARCH_CACHE_TTL_SEC = 1800.0

COOKIES_FILE: str | None = None
_yt_cookies_env = os.environ.get("YT_COOKIES", "").strip()
if _yt_cookies_env:
    _tmp = tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False, encoding="utf-8")
    _tmp.write(_yt_cookies_env)
    _tmp.close()
    COOKIES_FILE = _tmp.name
    logger.info("Loaded YT_COOKIES secret into %s", COOKIES_FILE)


def _normalize_key(title: str) -> str:
    return re.sub(r"[^a-zа-яіїєґ0-9]+", "", (title or "").lower())[:60]


def _mark_played(title: str) -> None:
    key = _normalize_key(title)
    if key and key not in RECENT_PLAYED:
        RECENT_PLAYED.append(key)


def _order_unplayed_first(
    tracks: list[tuple[str, str, bool]], shuffle_pool: bool
) -> list[tuple[str, str, bool]]:
    seen_local: set[str] = set()
    fresh: list[tuple[str, str, bool]] = []
    older: list[tuple[str, str, bool]] = []

    for item in tracks:
        url, title, _ = item
        key = _normalize_key(title) or url
        if key in seen_local:
            continue
        seen_local.add(key)
        if key in RECENT_PLAYED:
            older.append(item)
        else:
            fresh.append(item)

    if shuffle_pool:
        random.shuffle(fresh)
        random.shuffle(older)

    return fresh + older


def _clean_header_title(title: str) -> str:
    cleaned = re.sub(r"[\r\n\t]+", " ", title or "").strip()
    return quote(cleaned[:120], safe=" -_()[].,!?'")


def _extract_genre_tag(text: str) -> str | None:
    low = text.lower()
    for key, tag in GENRE_TAG_MAP.items():
        if key in low:
            return tag
    return None


def _pick_stations(stations: list[dict], randomize: bool) -> list[tuple[str, str, bool]]:
    valid: list[tuple[int, str, str]] = []
    for st in stations:
        url = (st.get("url_resolved") or st.get("url") or "").strip()
        bitrate = st.get("bitrate") or 0
        if not url.startswith(("http://", "https://")):
            continue
        if url.lower().endswith((".pls", ".m3u", ".m3u8")):
            continue
        valid.append((bitrate, url, (st.get("name") or "Radio").strip()))

    if not valid:
        return []
    if not randomize:
        valid.sort(key=lambda item: item[0], reverse=True)
    items = [(url, name, False) for _, url, name in valid[:20]]
    return _order_unplayed_first(items, shuffle_pool=randomize)


async def _search_radio(query: str, skip: bool = False) -> list[tuple[str, str, bool]]:
    low = query.lower()
    wants_ua = any(k in low for k in UA_KEYWORDS)
    genre_tag = _extract_genre_tag(low)

    cleaned = re.sub(
        r"\b(радіо|радио|radio|включи|увімкни|постав|play|якесь|будь-яке|інше|українське|украинское|ukrainian|музика|музику)\b",
        "",
        query,
        flags=re.IGNORECASE,
    ).strip()

    async with httpx.AsyncClient(timeout=6.0, follow_redirects=True) as client:
        for mirror in RADIO_MIRRORS:
            try:
                if wants_ua and (not cleaned or genre_tag):
                    params = {
                        "countrycode": "UA",
                        "limit": 30,
                        "order": "clickcount",
                        "reverse": "true",
                        "hidebroken": "true",
                    }
                    if genre_tag:
                        params["tag"] = genre_tag
                    resp = await client.get(
                        f"{mirror}/json/stations/search",
                        params=params,
                        headers={"User-Agent": "XiaoZhiMusicBridge/1.0"},
                    )
                    if resp.status_code == 200:
                        picked = _pick_stations(resp.json(), randomize=True)
                        if picked:
                            logger.info("UA radio match: %s (pool=%d)", picked[0][1], len(picked))
                            return picked

                search_term = cleaned or query.strip()
                endpoints = [
                    (
                        f"{mirror}/json/stations/byname/{quote(search_term)}",
                        {"limit": 15, "order": "clickcount", "reverse": "true", "hidebroken": "true"},
                        skip,
                    ),
                ]
                if genre_tag:
                    endpoints.append(
                        (
                            f"{mirror}/json/stations/bytag/{quote(genre_tag)}",
                            {"limit": 20, "order": "clickcount", "reverse": "true", "hidebroken": "true"},
                            True,
                        )
                    )
                endpoints.append(
                    (
                        f"{mirror}/json/stations/search",
                        {"name": search_term, "limit": 15, "order": "clickcount", "reverse": "true", "hidebroken": "true"},
                        skip,
                    )
                )

                for endpoint, params, randomize in endpoints:
                    resp = await client.get(
                        endpoint,
                        params=params,
                        headers={"User-Agent": "XiaoZhiMusicBridge/1.0"},
                    )
                    if resp.status_code != 200:
                        continue
                    picked = _pick_stations(resp.json(), randomize=randomize)
                    if picked:
                        logger.info("Radio match: %s (pool=%d)", picked[0][1], len(picked))
                        return picked
            except Exception as exc:
                logger.warning("Radio search failed on %s: %s", mirror, exc)
                continue
    return []


async def _flat_ytdlp_search(
    search_expr: str,
    extra_args: list[str] | None = None,
    timeout_sec: float = 8.0,
) -> list[tuple[str, str, bool]]:
    """Super-fast flat search (~1s for 15 tracks!): returns webpage URLs to resolve lazily."""
    cmd = [
        "yt-dlp",
        "--flat-playlist",
        "--no-warnings",
        "--ignore-errors",
        "-J",
        "--socket-timeout",
        "6",
    ]
    if extra_args:
        cmd.extend(extra_args)
    cmd.append(search_expr)

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout_sec)
        raw = stdout.decode("utf-8", errors="ignore").strip()
        if not raw.startswith("{"):
            err_msg = stderr.decode("utf-8", errors="ignore").strip().splitlines()
            logger.warning("Flat search failed for %s: %s", search_expr, err_msg[-1] if err_msg else proc.returncode)
            return []

        data = json.loads(raw)
        entries = data.get("entries") or []
        full_tracks: list[tuple[str, str, bool]] = []
        any_tracks: list[tuple[str, str, bool]] = []

        for entry in entries:
            if not isinstance(entry, dict):
                continue
            page_url = (entry.get("url") or entry.get("webpage_url") or "").strip()
            if not page_url:
                vid = entry.get("id")
                if vid and search_expr.startswith("ytsearch"):
                    page_url = f"https://www.youtube.com/watch?v={vid}"
            if not page_url.startswith(("http://", "https://")):
                continue
            title = (entry.get("title") or "Track").strip()
            duration = entry.get("duration") or 0
            any_tracks.append((page_url, title, True))
            # Filter out SoundCloud Go+ 30s previews when duration is available
            if duration == 0 or (75 <= duration <= 900):
                full_tracks.append((page_url, title, True))

        result = full_tracks if full_tracks else any_tracks
        logger.info("Flat search '%s' found %d tracks", search_expr, len(result))
        return result
    except asyncio.TimeoutError:
        logger.warning("Flat search timed out for %s", search_expr)
    except Exception as exc:
        logger.warning("Flat search error for %s: %s", search_expr, exc)
    return []


async def _resolve_single_audio_url(page_url: str) -> str | None:
    """Resolve one track's direct audio URL (~1-2s instead of resolving 15 tracks upfront)."""
    cmd = [
        "yt-dlp",
        "--no-playlist",
        "--no-warnings",
        "-f",
        "bestaudio[protocol^=http][ext=mp3]/bestaudio[ext=m4a]/bestaudio[ext=webm]/bestaudio/best",
        "-g",
        "--socket-timeout",
        "8",
    ]
    if "youtube.com" in page_url or "youtu.be" in page_url:
        if COOKIES_FILE:
            cmd.extend(["--cookies", COOKIES_FILE])
        else:
            cmd.extend(["--extractor-args", "youtube:player_client=android_vr,ios,tv_embedded"])
    cmd.append(page_url)

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        lines = [line.strip() for line in stdout.decode("utf-8", errors="ignore").splitlines() if line.strip()]
        for line in lines:
            if line.startswith(("http://", "https://")):
                return line
        err_msg = stderr.decode("utf-8", errors="ignore").strip().splitlines()
        logger.warning("Resolve failed for %s: %s", page_url, err_msg[-1] if err_msg else proc.returncode)
    except asyncio.TimeoutError:
        logger.warning("Resolve timed out for %s", page_url)
    except Exception as exc:
        logger.warning("Resolve error for %s: %s", page_url, exc)
    return None


async def _search_audius(query: str, limit: int = 12) -> list[tuple[str, str, bool]]:
    try:
        async with httpx.AsyncClient(timeout=6.0, follow_redirects=True) as client:
            host_resp = await client.get("https://api.audius.co")
            if host_resp.status_code != 200:
                return []
            hosts = host_resp.json().get("data") or []
            for host in hosts[:2]:
                try:
                    search_resp = await client.get(
                        f"{host}/v1/tracks/search",
                        params={"query": query, "app_name": "xiaozhi_bridge"},
                    )
                    if search_resp.status_code != 200:
                        continue
                    tracks = (search_resp.json().get("data") or [])[:limit]
                    resolved: list[tuple[str, str, bool]] = []
                    for track in tracks:
                        track_id = track.get("id")
                        duration = track.get("duration") or 0
                        if not track_id or (duration and duration < 60):
                            continue
                        title = track.get("title") or query
                        artist = (track.get("user") or {}).get("name")
                        full_title = f"{artist} - {title}" if artist else title
                        stream_url = f"{host}/v1/tracks/{track_id}/stream?app_name=xiaozhi_bridge"
                        resolved.append((stream_url, full_title, False))
                    if resolved:
                        logger.info("Audius returned %d tracks for '%s'", len(resolved), query)
                        return resolved
                except Exception:
                    continue
    except Exception as exc:
        logger.warning("Audius search failed: %s", exc)
    return []


async def resolve_playlist(
    query: str, mode: str = "auto", skip: bool = False
) -> tuple[list[tuple[str, str, bool]], bool]:
    """Fast flat playlist discovery (~1-2s). Returns ([(url_or_page, title, needs_resolve)], is_live_radio)."""
    q = query.strip()
    if not q or q.lower() in ("random", "surprise", "anything", "щось інше", "будь-що"):
        q, mode = random.choice(SURPRISE_QUERIES)
        logger.info("Surprise query chosen: '%s' (mode=%s)", q, mode)

    if q.startswith(("http://", "https://")):
        return [(q, "Direct Stream", False)], True

    low = f" {q.lower()} "
    wants_radio = mode == "radio" or any(kw in low for kw in RADIO_KEYWORDS)

    if wants_radio:
        stations = await _search_radio(q, skip=skip)
        if stations:
            return stations[:1], True

    words = q.split()
    is_broad = skip or len(words) <= 2 or any(
        w in low for w in ("музик", "music", "пісн", "трек", "mix", "мікс", "best", "top", "хіти", "щось")
    )

    cache_key = f"{mode}:{q.lower()}"
    now = time.monotonic()
    cached = SEARCH_CACHE.get(cache_key)
    playlist: list[tuple[str, str, bool]] = []
    if cached and (now - cached[0]) < SEARCH_CACHE_TTL_SEC:
        playlist = list(cached[1])
        logger.info("Cache HIT for '%s' (%d tracks)", q, len(playlist))
    else:
        # Fast path:
        # - If YT_COOKIES is provided, go straight to YouTube (100% original studio catalog, ~1s flat search!)
        # - Otherwise go straight to SoundCloud (~1s flat search!) so we don't waste 15s on blocked datacenter YouTube
        if COOKIES_FILE:
            playlist = await _flat_ytdlp_search(f"ytsearch15:{q}", ["--cookies", COOKIES_FILE])
        if not playlist:
            playlist = await _flat_ytdlp_search(f"scsearch15:{q}")
        if not playlist and not COOKIES_FILE:
            playlist = await _flat_ytdlp_search(
                f"ytsearch10:{q}",
                ["--extractor-args", "youtube:player_client=android_vr,ios,tv_embedded"],
            )
        if not playlist:
            playlist = await _search_audius(q, limit=12)

        if playlist:
            SEARCH_CACHE[cache_key] = (now, list(playlist))
            # Prevent unbounded cache growth
            if len(SEARCH_CACHE) > 50:
                oldest_key = min(SEARCH_CACHE, key=lambda k: SEARCH_CACHE[k][0])
                SEARCH_CACHE.pop(oldest_key, None)

    if playlist:
        if not is_broad and len(playlist) > 1:
            first = playlist[0]
            rest = _order_unplayed_first(playlist[1:], shuffle_pool=True)
            ordered = [first] + [
                item for item in rest if _normalize_key(item[1]) != _normalize_key(first[1])
            ]
        else:
            ordered = _order_unplayed_first(playlist, shuffle_pool=True)
        return ordered, False

    stations = await _search_radio(q, skip=skip)
    if stations:
        return stations[:1], True

    raise HTTPException(status_code=404, detail=f"No playable audio found for: {q}")


@app.get("/", response_class=HTMLResponse)
async def index():
    yt_status = "YouTube (YT_COOKIES активні ✓)" if COOKIES_FILE else "SoundCloud + Radio (додайте YT_COOKIES для 100% YouTube)"
    return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>XiaoZhi Music Bridge</title>
<style>body{{font-family:sans-serif;max-width:600px;margin:40px auto;padding:0 16px;background:#111;color:#eee}}
input{{width:68%;padding:10px;border-radius:6px;border:1px solid #444;background:#222;color:#fff}}
button{{padding:10px 14px;border-radius:6px;border:0;background:#2b7;color:#fff;cursor:pointer;margin-left:4px}}
audio{{width:100%;margin-top:20px}}</style></head><body>
<h2>XiaoZhi Free Cloud Music Bridge</h2>
<p>Джерело: <b>{yt_status}</b></p>
<form onsubmit="play(event,0)">
<input id="q" placeholder="Alan Walker, Океан Ельзи, або українське радіо" required>
<button type="submit">Слухати</button>
<button type="button" onclick="play(event,1)">Наступний</button>
</form>
<audio id="player" controls></audio>
<script>
function play(e,skip){{e.preventDefault();const q=encodeURIComponent(document.getElementById('q').value);
const p=document.getElementById('player');p.src='/play?q='+q+'&skip='+skip+'&t='+Date.now();p.play();}}
</script></body></html>"""


@app.get("/health")
async def health():
    return {"status": "ok", "youtube_cookies": COOKIES_FILE is not None, "recent_history": len(RECENT_PLAYED)}


async def _terminate_proc(proc: asyncio.subprocess.Process | None) -> None:
    if proc is not None and proc.returncode is None:
        proc.terminate()
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            proc.kill()


@app.get("/play")
async def play(
    q: str = Query(..., min_length=1, max_length=200),
    mode: str = Query("auto", pattern="^(auto|music|radio)$"),
    skip: int = Query(0, ge=0, le=1),
):
    t0 = time.monotonic()
    playlist, is_live_radio = await resolve_playlist(q, mode=mode, skip=bool(skip))

    # Resolve ONLY the first playable track upfront so playback starts in ~2-3s!
    first_stream_url: str | None = None
    first_title = playlist[0][1]
    start_index = 0

    for idx, (url_or_page, title, needs_resolve) in enumerate(playlist[:5]):
        resolved = await _resolve_single_audio_url(url_or_page) if needs_resolve else url_or_page
        if resolved:
            first_stream_url = resolved
            first_title = title
            start_index = idx
            break

    if not first_stream_url:
        raise HTTPException(status_code=502, detail=f"Could not resolve audio stream for: {q}")

    _mark_played(first_title)
    logger.info(
        "Ready in %.2fs: '%s' (%s, queue=%d)",
        time.monotonic() - t0,
        first_title,
        "radio" if is_live_radio else "playlist",
        len(playlist) - start_index,
    )

    if is_live_radio or (len(playlist) - start_index) <= 1:
        ffmpeg_cmd = [
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5",
            "-i", first_stream_url,
            "-vn", "-ac", "1", "-ar", "24000",
            "-c:a", "libopus", "-b:a", "64k", "-compression_level", "5",
            "-frame_duration", "60", "-application", "audio",
            "-f", "ogg", "pipe:1",
        ]
        proc = await asyncio.create_subprocess_exec(
            *ffmpeg_cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        async def single_generator():
            try:
                assert proc.stdout is not None
                while True:
                    chunk = await proc.stdout.read(4096)
                    if not chunk:
                        break
                    yield chunk
            finally:
                await _terminate_proc(proc)

        return StreamingResponse(
            single_generator(),
            media_type="audio/ogg",
            headers={
                "X-Track-Title": _clean_header_title(first_title),
                "Cache-Control": "no-store",
            },
        )

    # Continuous multi-track playlist: resolve remaining tracks lazily while previous track plays!
    remaining_tracks = playlist[start_index + 1 :]
    encoder = await asyncio.create_subprocess_exec(
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-f", "s16le", "-ar", "24000", "-ac", "1", "-i", "pipe:0",
        "-c:a", "libopus", "-b:a", "64k", "-compression_level", "5",
        "-frame_duration", "60", "-application", "audio",
        "-f", "ogg", "pipe:1",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    stop_event = asyncio.Event()
    active_decoder: list[asyncio.subprocess.Process | None] = [None]

    async def stream_one_pcm(audio_url: str) -> bool:
        assert encoder.stdin is not None
        dec = await asyncio.create_subprocess_exec(
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5",
            "-i", audio_url,
            "-vn", "-f", "s16le", "-ar", "24000", "-ac", "1", "pipe:1",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        active_decoder[0] = dec
        try:
            assert dec.stdout is not None
            while not stop_event.is_set():
                pcm = await dec.stdout.read(8192)
                if not pcm:
                    break
                encoder.stdin.write(pcm)
                await encoder.stdin.drain()
            return True
        except (BrokenPipeError, ConnectionResetError):
            return False
        finally:
            await _terminate_proc(dec)
            active_decoder[0] = None

    async def pcm_feeder():
        try:
            # Play track #1 immediately (already resolved)
            if not await stream_one_pcm(first_stream_url):
                return
            # Lazily resolve and play tracks #2..N
            for idx, (url_or_page, track_title, needs_resolve) in enumerate(remaining_tracks, start=2):
                if stop_event.is_set():
                    break
                next_url = await _resolve_single_audio_url(url_or_page) if needs_resolve else url_or_page
                if not next_url:
                    continue
                _mark_played(track_title)
                logger.info("Auto-advancing to track %d: '%s'", idx, track_title)
                if not await stream_one_pcm(next_url):
                    break
        finally:
            if encoder.stdin and not encoder.stdin.is_closing():
                try:
                    encoder.stdin.close()
                except Exception:
                    pass

    feeder_task = asyncio.create_task(pcm_feeder())

    async def playlist_generator():
        try:
            assert encoder.stdout is not None
            while True:
                chunk = await encoder.stdout.read(4096)
                if not chunk:
                    break
                yield chunk
        finally:
            stop_event.set()
            await _terminate_proc(active_decoder[0])
            await _terminate_proc(encoder)
            feeder_task.cancel()
            try:
                await feeder_task
            except BaseException:
                pass

    return StreamingResponse(
        playlist_generator(),
        media_type="audio/ogg",
        headers={
            "X-Track-Title": _clean_header_title(first_title),
            "Cache-Control": "no-store",
        },
    )
