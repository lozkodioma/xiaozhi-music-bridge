import asyncio
import logging
import os
import re
import tempfile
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

COOKIES_FILE: str | None = None
_yt_cookies_env = os.environ.get("YT_COOKIES", "").strip()
if _yt_cookies_env:
    _tmp = tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False, encoding="utf-8")
    _tmp.write(_yt_cookies_env)
    _tmp.close()
    COOKIES_FILE = _tmp.name
    logger.info("Loaded YT_COOKIES secret into %s", COOKIES_FILE)


def _clean_header_title(title: str) -> str:
    cleaned = re.sub(r"[\r\n\t]+", " ", title or "").strip()
    return quote(cleaned[:120], safe=" -_()[].,!?'")


async def _search_radio(query: str) -> tuple[str, str] | None:
    cleaned = re.sub(r"\b(радіо|радио|radio|включи|увімкни|постав|play)\b", "", query, flags=re.IGNORECASE).strip()
    if not cleaned:
        cleaned = query.strip()

    async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
        for mirror in RADIO_MIRRORS:
            for endpoint, params in (
                (f"{mirror}/json/stations/byname/{quote(cleaned)}", {"limit": 10, "order": "clickcount", "reverse": "true", "hidebroken": "true"}),
                (f"{mirror}/json/stations/bytag/{quote(cleaned)}", {"limit": 10, "order": "clickcount", "reverse": "true", "hidebroken": "true"}),
                (f"{mirror}/json/stations/search", {"name": cleaned, "limit": 10, "order": "clickcount", "reverse": "true", "hidebroken": "true"}),
            ):
                try:
                    resp = await client.get(endpoint, params=params, headers={"User-Agent": "XiaoZhiMusicBridge/1.0"})
                    if resp.status_code != 200:
                        continue
                    stations = resp.json()
                    for st in stations:
                        url = (st.get("url_resolved") or st.get("url") or "").strip()
                        if url.startswith(("http://", "https://")) and not url.lower().endswith(".pls"):
                            name = st.get("name") or cleaned
                            logger.info("Radio match: %s -> %s", name, url)
                            return url, name.strip()
                except Exception as exc:
                    logger.warning("Radio search failed on %s: %s", mirror, exc)
                    break
    return None


async def _run_ytdlp(search_expr: str, extra_args: list[str] | None = None) -> tuple[str, str] | None:
    cmd = [
        "yt-dlp",
        "--no-playlist",
        "--no-warnings",
        "-f",
        "bestaudio[ext=m4a]/bestaudio[ext=webm]/bestaudio/best",
        "--print",
        "%(title)s",
        "--print",
        "%(url)s",
        "--socket-timeout",
        "10",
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
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=18.0)
        if proc.returncode != 0:
            err_msg = stderr.decode("utf-8", errors="ignore").strip().splitlines()
            logger.warning("yt-dlp failed for %s: %s", search_expr, err_msg[-1] if err_msg else proc.returncode)
            return None
        lines = [line.strip() for line in stdout.decode("utf-8", errors="ignore").splitlines() if line.strip()]
        if len(lines) >= 2 and lines[-1].startswith(("http://", "https://")):
            title = lines[-2]
            url = lines[-1]
            logger.info("yt-dlp match for %s: %s", search_expr, title)
            return url, title
    except asyncio.TimeoutError:
        logger.warning("yt-dlp timed out for %s", search_expr)
    except Exception as exc:
        logger.warning("yt-dlp error for %s: %s", search_expr, exc)
    return None


async def _search_audius(query: str) -> tuple[str, str] | None:
    try:
        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            host_resp = await client.get("https://api.audius.co")
            if host_resp.status_code != 200:
                return None
            hosts = host_resp.json().get("data") or []
            for host in hosts[:3]:
                try:
                    search_resp = await client.get(
                        f"{host}/v1/tracks/search",
                        params={"query": query, "app_name": "xiaozhi_bridge"},
                    )
                    if search_resp.status_code != 200:
                        continue
                    tracks = search_resp.json().get("data") or []
                    if not tracks:
                        continue
                    track = tracks[0]
                    track_id = track.get("id")
                    title = track.get("title") or query
                    artist = (track.get("user") or {}).get("name")
                    full_title = f"{artist} - {title}" if artist else title
                    if track_id:
                        stream_url = f"{host}/v1/tracks/{track_id}/stream?app_name=xiaozhi_bridge"
                        logger.info("Audius match: %s", full_title)
                        return stream_url, full_title
                except Exception:
                    continue
    except Exception as exc:
        logger.warning("Audius search failed: %s", exc)
    return None


async def resolve_stream(query: str, mode: str = "auto") -> tuple[str, str]:
    q = query.strip()
    if not q:
        raise HTTPException(status_code=400, detail="Query is empty")

    if q.startswith(("http://", "https://")):
        return q, "Direct Stream"

    low = f" {q.lower()} "
    wants_radio = mode == "radio" or any(kw in low for kw in RADIO_KEYWORDS)

    if wants_radio:
        res = await _search_radio(q)
        if res:
            return res

    # If user provided YouTube cookies in Space Secrets, prioritize YouTube first
    if COOKIES_FILE:
        res = await _run_ytdlp(f"ytsearch1:{q}", ["--cookies", COOKIES_FILE])
        if res:
            return res

    # SoundCloud works reliably from datacenter IPs with huge Western/Ukrainian/electronic catalog
    res = await _run_ytdlp(f"scsearch1:{q}")
    if res:
        return res

    # Try YouTube via mobile/tv extractor clients (often bypasses simple datacenter checks)
    res = await _run_ytdlp(
        f"ytsearch1:{q}",
        ["--extractor-args", "youtube:player_client=android_vr,ios,tv_embedded"],
    )
    if res:
        return res

    # Audius decentralized open music fallback
    res = await _search_audius(q)
    if res:
        return res

    # Final fallback: Radio Browser by genre/name
    res = await _search_radio(q)
    if res:
        return res

    raise HTTPException(status_code=404, detail=f"No playable audio found for: {q}")


@app.get("/", response_class=HTMLResponse)
async def index():
    return """<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>XiaoZhi Music Bridge</title>
<style>body{font-family:sans-serif;max-width:600px;margin:40px auto;padding:0 16px;background:#111;color:#eee}
input{width:70%;padding:10px;border-radius:6px;border:1px solid #444;background:#222;color:#fff}
button{padding:10px 16px;border-radius:6px;border:0;background:#2b7;color:#fff;cursor:pointer}
audio{width:100%;margin-top:20px}</style></head><body>
<h2>XiaoZhi Free Cloud Music Bridge</h2>
<p>Статус: <b>Працює</b>. Введіть назву пісні, виконавця або радіостанцію для тесту:</p>
<form onsubmit="play(event)">
<input id="q" placeholder="Alan Walker Faded або Radio ROKS" required>
<button type="submit">Слухати</button>
</form>
<audio id="player" controls></audio>
<script>
function play(e){e.preventDefault();const q=encodeURIComponent(document.getElementById('q').value);
const p=document.getElementById('player');p.src='/play?q='+q;p.play();}
</script></body></html>"""


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/play")
async def play(
    q: str = Query(..., min_length=1, max_length=200),
    mode: str = Query("auto", pattern="^(auto|music|radio)$"),
):
    stream_url, title = await resolve_stream(q, mode=mode)
    logger.info("Streaming '%s' -> Ogg/Opus 24kHz mono", title)

    ffmpeg_cmd = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-reconnect",
        "1",
        "-reconnect_streamed",
        "1",
        "-reconnect_delay_max",
        "5",
        "-i",
        stream_url,
        "-vn",
        "-ac",
        "1",
        "-ar",
        "24000",
        "-c:a",
        "libopus",
        "-b:a",
        "36k",
        "-frame_duration",
        "60",
        "-application",
        "audio",
        "-f",
        "ogg",
        "pipe:1",
    ]

    proc = await asyncio.create_subprocess_exec(
        *ffmpeg_cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    async def audio_generator():
        try:
            assert proc.stdout is not None
            while True:
                chunk = await proc.stdout.read(4096)
                if not chunk:
                    break
                yield chunk
        finally:
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    proc.kill()

    return StreamingResponse(
        audio_generator(),
        media_type="audio/ogg",
        headers={
            "X-Track-Title": _clean_header_title(title),
            "Cache-Control": "no-store",
        },
    )
