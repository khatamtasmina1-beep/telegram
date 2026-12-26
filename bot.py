import os
import io
import re
import math
import time
import random
import shutil
import asyncio
import logging
import imageio_ffmpeg
from curl_cffi import requests as cffi_requests
import yt_dlp
from yt_dlp.networking.impersonate import ImpersonateTarget
from rich.progress import (
    Progress,
    BarColumn,
    DownloadColumn,
    TextColumn,
)
from telethon import TelegramClient
from telethon.crypto import AuthKey
from telethon.errors import FloodWaitError
from telethon.network import MTProtoSender
from telethon.tl.functions.auth import ExportAuthorizationRequest, ImportAuthorizationRequest
from telethon.tl.functions.upload import SaveFilePartRequest, SaveBigFilePartRequest
from telethon.tl.types import (
    InputFile,
    InputFileBig,
    InputMediaUploadedPhoto,
    InputMediaUploadedDocument,
    DocumentAttributeVideo,
)
from telegram import (
    Update,
    ReplyKeyboardRemove,
)
from telegram.error import RetryAfter, BadRequest
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    filters,
    ContextTypes,
)

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# Silence noisy Telethon/HTTPX logs so terminal progress stays clean
logging.getLogger("telethon").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)

try:
    from PIL import Image
    HAS_PIL = True
except ImportError:
    HAS_PIL = False

try:
    import cv2
    HAS_CV2 = True
except ImportError:
    HAS_CV2 = False

try:
    import cryptg
    HAS_CRYPTG = True
except ImportError:
    HAS_CRYPTG = False

# ================= CONFIGURATION =================
API_ID = 25399723
API_HASH = "49bf6c6103c8eb427911362c6d5d5bf3"
BOT_TOKEN = "7072312985:AAHgR5Lc87DxZANKH2cIeXCgd1PuSInMYD0"

MAIN_CHANNEL = "@twitterpanu1"
FORWARD_CHANNELS = ["@twitterpanu2", "@twitterpanu3", "@twitterpanu4"]

ALLOWED_USER_IDS = {2007860433}

WORK_DIR = os.path.dirname(os.path.abspath(__file__))
DOWN_PATH = os.path.join(WORK_DIR, "downloads")
MAX_BYTES_ABOVE_1080P = 2 * 1024 * 1024 * 1024  # 2 GiB
FFMPEG_PATH = imageio_ffmpeg.get_ffmpeg_exe()

HQ_HEADERS = {
    "Referer": "https://hqporner.com/",
    "Accept-Language": "en-US,en;q=0.9",
}

PARALLEL_WORKERS = 4             # Parallel MTProto chunk upload connections (4-6 is optimal)
CHUNK_SIZE_KB = 512              # 512 KB max allowed by Telegram MTProto
SINGLE_FILE_DELAY = 1.5
TERMINAL_UPDATE_INTERVAL = 3.0   # Terminal refreshes every 3 seconds
TELEGRAM_UPDATE_INTERVAL = 5.0   # Telegram chat message edits every 5 seconds
UPLOAD_TIMEOUT = 1800.0          # 30 minutes for large 500MB+ videos
# =================================================

SESSION_DIR = os.path.join(os.environ.get("LOCALAPPDATA", WORK_DIR), "TelegramBotSession")
os.makedirs(SESSION_DIR, exist_ok=True)
os.makedirs(DOWN_PATH, exist_ok=True)
SESSION_PATH = os.path.join(SESSION_DIR, "indianreelsszz_bot")

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp"}
VIDEO_EXTS = {".mp4", ".mkv", ".mov", ".avi", ".webm", ".m4v"}
MEDIA_EXTS = IMAGE_EXTS | VIDEO_EXTS

telethon_client = TelegramClient(
    SESSION_PATH,
    API_ID,
    API_HASH,
    use_ipv6=False,
    connection_retries=10,
    retry_delay=2,
    timeout=30,
    flood_sleep_threshold=5
)

main_entity = None
forward_entities = {}

cpu_semaphore = asyncio.Semaphore(2)
progress_info = {"uploaded": 0, "total": 0}
progress_tracker = {}
tg_flood_until = 0.0

# FIFO queue storing dicts: {"bot": bot, "chat_id": int, "message_id": int, "urls": list[str]}
job_queue: asyncio.Queue = asyncio.Queue()
queue_worker_task = None


# ================= URL PARSING & DOWNLOADER =================
def extract_urls_from_text(text: str) -> list[str]:
    lines = [
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    urls = []
    for line in lines:
        found = re.findall(r"https?://[^\s]+", line)
        urls.extend(found)
    return list(dict.fromkeys(urls))


def resolve_hqporner_url(page_url):
    try:
        resp = cffi_requests.get(
            page_url,
            headers=HQ_HEADERS,
            impersonate="chrome",
            timeout=25,
        )
        if resp.status_code != 200:
            print(f"  -> HQPorner page returned HTTP {resp.status_code}")
            return None, None
        html = resp.text

        title_match = re.search(r"<h1[^>]*class=['\"]main-h1['\"][^>]*>(.*?)</h1>", html, re.S | re.I)
        if not title_match:
            title_match = re.search(r"<title>(.*?)</title>", html, re.S | re.I)
        title = re.sub(r"<[^>]+>", "", title_match.group(1)).strip() if title_match else None
        if title:
            title = re.sub(r"\s*-\s*HQPorner.*$", "", title, flags=re.I).strip()

        iframe_match = re.search(r'src=["\'](//[^"\'\\]*mydaddy\.cc/video/[^"\'\\]+)["\']', html, re.I)
        if not iframe_match:
            iframe_match = re.search(r'<iframe[^>]+src=["\']([^"\'\\]+)["\']', html, re.I)
        if not iframe_match:
            return None, title

        iframe_url = iframe_match.group(1).strip().rstrip("\\\"'")
        if iframe_url.startswith("//"):
            iframe_url = "https:" + iframe_url
        elif iframe_url.startswith("/"):
            iframe_url = "https://hqporner.com" + iframe_url

        iframe_resp = None
        for attempt in range(1, 3):
            try:
                iframe_resp = cffi_requests.get(
                    iframe_url,
                    headers={**HQ_HEADERS, "Referer": page_url},
                    impersonate="chrome",
                    timeout=30,
                )
                if iframe_resp.status_code == 200:
                    break
            except Exception as e:
                if attempt == 2:
                    print(f"  -> Iframe fetch failed after 2 attempts: {e}")

        if iframe_resp and iframe_resp.status_code == 200:
            sources = re.findall(
                r'(?:https?:)?//[^\s"\'<>\\]+\.mp4(?:[^\s"\'<>\\]*)?',
                iframe_resp.text,
                re.I,
            )
            if sources:
                def quality_score(u):
                    m = re.search(r"(\d{3,4})\.mp4", u)
                    return int(m.group(1)) if m else 0

                cleaned = []
                for s in sources:
                    s = s.strip().rstrip("\\\"'")
                    if s.startswith("//"):
                        s = "https:" + s
                    cleaned.append(s)

                sources_unique = list(dict.fromkeys(cleaned))
                sources_unique.sort(key=quality_score, reverse=True)
                under_1080 = [s for s in sources_unique if quality_score(s) <= 1080]
                best_url = under_1080[0] if under_1080 else sources_unique[0]
                return best_url, title

        return iframe_url, title
    except Exception as e:
        print(f"  -> HQPorner resolver error: {e}")
        return None, None


def pick_format(info):
    formats = info.get("formats") or []
    duration = info.get("duration") or 0

    def get_size(f):
        if f.get("filesize"):
            return f["filesize"]
        if f.get("filesize_approx"):
            return f["filesize_approx"]
        if f.get("tbr") and duration:
            return int((f["tbr"] * 1000 / 8) * duration)
        return None

    audio_formats = [
        f for f in formats
        if f.get("acodec") != "none" and f.get("vcodec") == "none"
    ]
    best_audio = max(audio_formats, key=lambda f: f.get("abr") or f.get("tbr") or 0, default=None)
    best_audio_size = get_size(best_audio) if best_audio else 0

    high_res_videos = [
        f for f in formats
        if (f.get("height") or 0) > 1080 and f.get("vcodec") != "none"
    ]

    if high_res_videos:
        high_res_videos.sort(
            key=lambda f: (f.get("height") or 0, f.get("tbr") or 0),
            reverse=True,
        )
        best_high = high_res_videos[0]
        video_size = get_size(best_high)
        is_muxed = best_high.get("acodec") != "none"

        if video_size is not None:
            total_size = video_size if is_muxed else (video_size + (best_audio_size or 0))
            if total_size <= MAX_BYTES_ABOVE_1080P:
                print(
                    f"  -> Found {best_high.get('height')}p (~{total_size / (1024**3):.2f} GB <= 2 GB). "
                    f"Downloading highest quality."
                )
                return f"{best_high['format_id']}+bestaudio" if not is_muxed else best_high["format_id"]
            else:
                print(
                    f"  -> Found {best_high.get('height')}p (~{total_size / (1024**3):.2f} GB > 2 GB). "
                    f"Skipping >1080p and defaulting to 1080p."
                )
        else:
            print(
                f"  -> Found {best_high.get('height')}p, but file size could not be determined. "
                f"Defaulting to 1080p."
            )

    return "bestvideo[height<=1080]+bestaudio/best[height<=1080]/best[height<=720]/best"


def format_speed(bps):
    if not bps or bps <= 0:
        return "0.0 MB/s"
    if bps >= 1024 * 1024:
        return f"{bps / (1024 * 1024):.1f} MB/s"
    return f"{bps / 1024:.1f} KB/s"


def format_eta(seconds):
    if seconds is None or seconds < 0:
        return "--:--:--"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}"


def download_single_with_progress(
    url,
    base_opts,
    chosen_format,
    title,
    custom_outtmpl=None,
    referer=None,
    progress_key=None,
):
    progress = Progress(
        TextColumn("  "),
        BarColumn(bar_width=40),
        DownloadColumn(),
        TextColumn("[red]{task.fields[speed]}[/red]"),
        TextColumn("[dim]eta[/dim]"),
        TextColumn("[cyan]{task.fields[eta]}[/cyan]"),
    )

    task_id = None
    saved_path = None

    def progress_hook(d):
        nonlocal task_id, saved_path
        status = d.get("status")

        if status == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            downloaded = d.get("downloaded_bytes") or 0
            speed_bps = d.get("speed") or 0
            eta_sec = d.get("eta") or 0
            speed_str = format_speed(speed_bps)
            eta_str = format_eta(eta_sec)

            if progress_key is not None:
                percent = (downloaded / total * 100.0) if total > 0 else 0.0
                progress_tracker[progress_key] = {
                    "file_name": title[:45],
                    "current": downloaded,
                    "total": total,
                    "percent": percent,
                    "speed": speed_bps / (1024 * 1024),
                    "time_left": float(eta_sec) if eta_sec else 0.0,
                }

            if task_id is None:
                task_id = progress.add_task(
                    title[:40],
                    total=total or None,
                    speed=speed_str,
                    eta=eta_str,
                )
            progress.update(
                task_id,
                total=total or None,
                completed=downloaded,
                speed=speed_str,
                eta=eta_str,
            )
        elif status == "finished":
            saved_path = d.get("filename")
            if task_id is not None:
                total = d.get("total_bytes") or d.get("downloaded_bytes") or 0
                progress.update(
                    task_id,
                    total=total,
                    completed=total,
                    speed="Done ✔️",
                    eta="--:--:--",
                )

    dl_opts = {
        **base_opts,
        "format": chosen_format,
        "noprogress": True,
        "quiet": True,
        "no_warnings": True,
        "progress_hooks": [progress_hook],
    }
    if custom_outtmpl:
        dl_opts["outtmpl"] = custom_outtmpl
    if referer:
        dl_opts["http_headers"] = {"Referer": referer}

    with progress:
        with yt_dlp.YoutubeDL(dl_opts) as dl_ydl:
            dl_ydl.download([url])

    print()
    if saved_path:
        print(f"Saved to ✔️ : {saved_path}\n")
    else:
        print("Saved to ✔️ : unknown location\n")


def download_single_url(url, output_dir, progress_key=None):
    """Downloads a single URL into output_dir and returns list of downloaded file paths."""
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)

    url = url.replace("pornhub.org", "pornhub.com")
    before_files = set(os.listdir(output_dir))

    base_opts = {
        "ffmpeg_location": FFMPEG_PATH,
        "merge_output_format": "mp4",
        "outtmpl": os.path.join(output_dir, "%(title)s.%(ext)s"),
        "windowsfilenames": True,
        "impersonate": ImpersonateTarget("chrome"),
        "concurrent_fragment_downloads": 12,
        "buffersize": 1024 * 64,
        "continuedl": True,
        "nooverwrites": True,
        "download_archive": os.path.join(output_dir, "downloaded_history.txt"),
        "retries": 15,
        "fragment_retries": 15,
        "socket_timeout": 20,
        "ignoreerrors": True,
    }

    print(f"\nChecking: {url}")

    if "hqporner.com" in url.lower():
        direct_url, hq_title = resolve_hqporner_url(url)
        if not direct_url:
            print("  -> Could not extract embedded video URL from HQPorner, skipping.")
            return []
        safe_title = re.sub(r'[<>:"/\\|?*]', "_", hq_title or "hqporner_video").strip(" _")
        custom_out = os.path.join(output_dir, f"{safe_title}.%(ext)s")
        print(f"\nDownloading ⬇️ {safe_title}\n")
        download_single_with_progress(
            direct_url,
            base_opts,
            "best",
            safe_title,
            custom_outtmpl=custom_out,
            referer="https://mydaddy.cc/",
            progress_key=progress_key,
        )
    else:
        with yt_dlp.YoutubeDL({**base_opts, "no_warnings": True}) as ydl:
            info = ydl.extract_info(url, download=False)
            if not info:
                print("  -> Could not retrieve video info, skipping.")
                return []

            entries = info.get("entries") if "entries" in info else [info]
            for entry in entries:
                if not entry:
                    continue
                target_url = entry.get("webpage_url") or url
                title = entry.get("title") or target_url
                chosen_format = pick_format(entry)
                print(f"\nDownloading ⬇️ {title}\n")
                download_single_with_progress(
                    target_url,
                    base_opts,
                    chosen_format,
                    title,
                    progress_key=progress_key,
                )

    after_files = set(os.listdir(output_dir))
    new_media = []
    for fname in sorted(after_files - before_files):
        full_path = os.path.join(output_dir, fname)
        if not os.path.isfile(full_path):
            continue
        ext = os.path.splitext(fname)[1].lower()
        if ext in MEDIA_EXTS:
            if os.path.getsize(full_path) == 0:
                move_to_corrupted(full_path, "0 bytes")
            else:
                new_media.append(full_path)
    return new_media


# ================= PARALLEL CHUNK UPLOAD ENGINE =================
class ParallelUploadSender:
    """Manages a pool of parallel MTProtoSender connections to saturate upload bandwidth."""

    def __init__(self, client: TelegramClient, connection_count: int = PARALLEL_WORKERS):
        self.client = client
        self.connection_count = connection_count
        self.senders = []

    async def _create_sender(self) -> MTProtoSender:
        dc_id = self.client.session.dc_id
        dc = await self.client._get_dc(dc_id)
        auth_key = AuthKey(self.client.session.auth_key.key)
        sender = MTProtoSender(auth_key, loggers=self.client._log)
        await sender.connect(
            self.client._connection(
                dc.ip_address,
                dc.port,
                dc_id,
                loggers=self.client._log,
                proxy=self.client._proxy,
            )
        )
        if self.client.session.dc_id != dc_id:
            auth = await self.client(ExportAuthorizationRequest(dc_id))
            await sender.send(ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes))
        return sender

    async def init_senders(self):
        self.senders = await asyncio.gather(
            *(self._create_sender() for _ in range(self.connection_count))
        )

    async def cleanup(self):
        for sender in self.senders:
            try:
                await sender.disconnect()
            except Exception:
                pass
        self.senders.clear()


async def parallel_upload_file(
    client: TelegramClient,
    file_path: str,
    progress_callback=None,
    workers: int = PARALLEL_WORKERS
):
    """Uploads a file using parallel MTProto connections and 512 KB chunks."""
    file_size = os.path.getsize(file_path)
    file_name = os.path.basename(file_path)

    if file_size < 10 * 1024 * 1024 or workers <= 1:
        return await client.upload_file(
            file_path,
            part_size_kb=CHUNK_SIZE_KB,
            progress_callback=progress_callback
        )

    part_size = CHUNK_SIZE_KB * 1024
    part_count = math.ceil(file_size / part_size)
    is_big = file_size > 10 * 1024 * 1024
    file_id = random.randint(-2**63, 2**63 - 1)

    pool = ParallelUploadSender(client, connection_count=workers)
    await pool.init_senders()

    queue = asyncio.Queue()
    for part_index in range(part_count):
        queue.put_nowait(part_index)

    uploaded_bytes = 0
    progress_lock = asyncio.Lock()
    file_lock = asyncio.Lock()

    try:
        with open(file_path, "rb") as f:
            async def worker(sender: MTProtoSender):
                nonlocal uploaded_bytes
                while True:
                    try:
                        part_index = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break

                    offset = part_index * part_size
                    async with file_lock:
                        f.seek(offset)
                        chunk = f.read(part_size)

                    if is_big:
                        request = SaveBigFilePartRequest(
                            file_id=file_id,
                            file_part=part_index,
                            file_total_parts=part_count,
                            bytes=chunk
                        )
                    else:
                        request = SaveFilePartRequest(
                            file_id=file_id,
                            file_part=part_index,
                            bytes=chunk
                        )

                    for attempt in range(5):
                        try:
                            await sender.send(request)
                            break
                        except FloodWaitError as fw:
                            await asyncio.sleep(fw.seconds + 3)
                        except Exception:
                            if attempt == 4:
                                raise
                            await asyncio.sleep(1.5 * (attempt + 1))

                    async with progress_lock:
                        uploaded_bytes += len(chunk)
                        if progress_callback:
                            progress_callback(min(uploaded_bytes, file_size), file_size)

                    queue.task_done()

            await asyncio.gather(*(worker(sender) for sender in pool.senders))

        if is_big:
            return InputFileBig(id=file_id, parts=part_count, name=file_name)
        return InputFile(id=file_id, parts=part_count, name=file_name, md5_checksum="")
    finally:
        await pool.cleanup()


def format_progress_text(p: dict, typ: str = "upload") -> str:
    percent = p.get("percent", 0.0)
    filled = max(0, min(10, int(percent / 10)))
    bar = f"[{'█' * filled}{'░' * (10 - filled)}]"
    cur_mb = p.get("current", 0) / (1024 * 1024)
    tot_mb = p.get("total", 0) / (1024 * 1024)
    speed = p.get("speed", 0.0)
    eta = p.get("time_left", 0.0)
    mode_tag = f" ({PARALLEL_WORKERS}x Parallel)" if typ == "upload" else ""

    return (
        f" 𝗖𝘂𝗿𝗿𝗲𝗻𝘁𝗹𝘆  > {typ.capitalize()}ing..... Your File{mode_tag}\n\n"
        f"𝗙𝗶𝗟𝗘 𝗡𝗔𝗠𝗘 >  {p.get('file_name', 'Unknown')}\n\n"
        f"{bar} {percent:.2f}%\n\n"
        f"> {cur_mb:.2f} 𝗠𝗕 𝗼𝗳 {tot_mb:.2f} 𝗠𝗕\n"
        f"> 𝗦𝗣𝗘𝗘𝗗 : {speed:.2f} MB/s\n"
        f"> 𝗘 𝗧 𝗔 : {eta:.1f}s"
    )


async def safe_send(bot, chat_id: int, text: str, reply_to_message_id=None, reply_markup=None):
    for attempt in range(3):
        try:
            return await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode="Markdown",
                reply_to_message_id=reply_to_message_id,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
                read_timeout=25,
                write_timeout=25,
                connect_timeout=25
            )
        except RetryAfter as ra:
            await asyncio.sleep(ra.retry_after + 1)
        except Exception as e:
            logger.warning(f"[Send retry {attempt + 1}/3] {e}")
            await asyncio.sleep(2)
    return None


async def safe_reply(update: Update, text: str, reply_markup=None):
    return await safe_send(
        update.get_bot(),
        update.effective_chat.id,
        text,
        reply_to_message_id=update.message.message_id if update.message else None,
        reply_markup=reply_markup,
    )


async def safe_edit(status_msg, text: str):
    global tg_flood_until
    if status_msg is None or time.time() < tg_flood_until:
        return

    try:
        await status_msg.edit_text(
            text,
            parse_mode="Markdown",
            disable_web_page_preview=True,
            read_timeout=15,
            write_timeout=15,
            connect_timeout=15
        )
    except RetryAfter as ra:
        tg_flood_until = time.time() + ra.retry_after + 2
        logger.warning(f"[Telegram Edit FloodWait] Pausing chat edits for {ra.retry_after + 2}s")
    except BadRequest:
        pass
    except Exception:
        pass


async def safe_delete(msg):
    if msg is None:
        return
    try:
        await msg.delete()
    except Exception:
        pass


async def terminal_progress_loop(key, typ: str = "upload"):
    while key in progress_tracker:
        p = progress_tracker.get(key)
        if p:
            print("\n" + "=" * 56)
            print(format_progress_text(p, typ=typ))
            print("=" * 56)
        await asyncio.sleep(TERMINAL_UPDATE_INTERVAL)


async def telegram_progress_loop(key, status_msg, typ: str = "upload"):
    last_text = ""
    while key in progress_tracker:
        await asyncio.sleep(TELEGRAM_UPDATE_INTERVAL)
        p = progress_tracker.get(key)
        if not p or status_msg is None:
            continue

        card_text = (
            f"⏳ **𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚 :** `{progress_info['uploaded']} / {progress_info['total']}` links done.\n\n"
            f"```\n{format_progress_text(p, typ=typ)}\n```"
        )
        if card_text != last_text:
            last_text = card_text
            await safe_edit(status_msg, card_text)


async def resolve_channels():
    global main_entity, forward_entities
    if not telethon_client.is_connected():
        await telethon_client.start(bot_token=BOT_TOKEN)

    if main_entity is None:
        main_entity = await telethon_client.get_entity(MAIN_CHANNEL)
        logger.info(f"Resolved MAIN_CHANNEL: {MAIN_CHANNEL}")

    for ch in FORWARD_CHANNELS:
        if ch not in forward_entities:
            try:
                forward_entities[ch] = await telethon_client.get_entity(ch)
                logger.info(f"Resolved FORWARD_CHANNEL: {ch}")
            except Exception as e:
                logger.error(f"Could not resolve {ch}: {e}")


async def forward_to_channels(uploaded_msg):
    if uploaded_msg is None or uploaded_msg.media is None:
        return

    for channel in FORWARD_CHANNELS:
        target = forward_entities.get(channel)
        if target is None:
            try:
                target = await telethon_client.get_entity(channel)
                forward_entities[channel] = target
            except Exception as e:
                logger.error(f"Forward failed to {channel} (entity lookup): {e}")
                continue

        for attempt in range(3):
            try:
                await asyncio.wait_for(
                    telethon_client.send_file(
                        entity=target,
                        file=uploaded_msg.media,
                        caption="",
                        supports_streaming=True,
                        force_document=False
                    ),
                    timeout=45.0
                )
                print(f"  [Copied without forward tag] -> {channel}")
                break
            except FloodWaitError as fw:
                wait_time = fw.seconds + 5
                logger.warning(f"[FloodWait sending to {channel}] Sleeping {wait_time}s...")
                await asyncio.sleep(wait_time)
            except (asyncio.TimeoutError, TimeoutError, ConnectionError) as net_err:
                logger.warning(f"[Retry {attempt + 1}/3 for {channel}] {net_err}")
                await asyncio.sleep(2)
            except Exception as e:
                logger.error(f"Copy failed to {channel}: {e}")
                break


def move_to_corrupted(file_path: str, reason: str = ""):
    bad_dir = os.path.join(DOWN_PATH, "CORRUPTED_SKIPPED")
    os.makedirs(bad_dir, exist_ok=True)
    dest = os.path.join(bad_dir, os.path.basename(file_path))
    if os.path.exists(file_path):
        try:
            shutil.move(file_path, dest)
            tag = f" ({reason})" if reason else ""
            print(f"  [MOVED TO CORRUPTED{tag}] {os.path.basename(file_path)}")
        except Exception as move_err:
            print(f"  [Could not move locked file] {os.path.basename(file_path)}: {move_err}")


def sanitize_image_to_jpeg_bytes(file_path: str) -> io.BytesIO:
    with Image.open(file_path) as img:
        img.verify()

    with Image.open(file_path) as img:
        if img.mode in ("RGBA", "P", "LA"):
            background = Image.new("RGB", img.size, (255, 255, 255))
            rgba = img.convert("RGBA")
            background.paste(rgba, mask=rgba.split()[3])
            img = background
        elif img.mode != "RGB":
            img = img.convert("RGB")

        w, h = img.size
        if w < 10 or h < 10:
            raise ValueError(f"Image too small ({w}x{h})")
        if max(w, h) > 2560:
            img.thumbnail((2560, 2560), Image.Resampling.LANCZOS)

        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=92)
        buf.seek(0)
        buf.name = os.path.splitext(os.path.basename(file_path))[0] + ".jpg"
        return buf


def extract_video_meta_and_thumb(file_path: str):
    duration, width, height = 1, 720, 1280
    thumb_buf = None

    if HAS_CV2:
        cap = cv2.VideoCapture(file_path)
        try:
            if not cap.isOpened():
                raise ValueError("OpenCV could not open video stream")

            w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
            h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
            fps = cap.get(cv2.CAP_PROP_FPS)
            frame_count = cap.get(cv2.CAP_PROP_FRAME_COUNT)

            if w > 0 and h > 0:
                width, height = w, h
            if fps and fps > 0 and frame_count and frame_count > 0:
                duration = max(1, int(round(frame_count / fps)))

            ret, frame = cap.read()
            if ret and frame is not None and frame.mean() < 12 and frame_count > 15:
                target_frame = min(int(frame_count * 0.1), int(fps) if fps > 0 else 15)
                cap.set(cv2.CAP_PROP_POS_FRAMES, target_frame)
                ret2, frame2 = cap.read()
                if ret2 and frame2 is not None:
                    frame = frame2

            if ret and frame is not None:
                max_side = max(frame.shape[0], frame.shape[1])
                if max_side > 320:
                    scale = 320.0 / max_side
                    new_w = max(1, int(frame.shape[1] * scale))
                    new_h = max(1, int(frame.shape[0] * scale))
                    frame = cv2.resize(frame, (new_w, new_h), interpolation=cv2.INTER_AREA)

                ok, encoded = cv2.imencode(".jpg", frame, [int(cv2.IMWRITE_JPEG_QUALITY), 88])
                if ok:
                    thumb_buf = io.BytesIO(encoded.tobytes())
                    thumb_buf.name = "thumb.jpg"
        finally:
            cap.release()

    if thumb_buf is None and HAS_PIL:
        aspect = width / max(1, height)
        if aspect >= 1:
            tw, th = 320, max(1, int(320 / aspect))
        else:
            th, tw = 320, max(1, int(320 * aspect))
        fallback_img = Image.new("RGB", (tw, th), (24, 24, 28))
        thumb_buf = io.BytesIO()
        fallback_img.save(thumb_buf, format="JPEG", quality=85)
        thumb_buf.seek(0)
        thumb_buf.name = "thumb.jpg"

    return duration, width, height, thumb_buf


async def upload_and_wrap_media(
    file_path: str,
    chat_id: int,
    file_id: str,
    status_msg=None
):
    name = os.path.basename(file_path)
    ext = os.path.splitext(file_path)[1].lower()
    key = (chat_id, f"upload_{file_id}")

    for attempt in range(3):
        start_time = time.time()
        file_size = os.path.getsize(file_path)
        progress_tracker[key] = {
            "file_name": name,
            "current": 0,
            "total": file_size,
            "percent": 0.0,
            "speed": 0.0,
            "time_left": 0.0,
        }

        initial_card = (
            f"⏳ **𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚 :** `{progress_info['uploaded']} / {progress_info['total']}` links done.\n\n"
            f"```\n{format_progress_text(progress_tracker[key], typ='upload')}\n```"
        )
        await safe_edit(status_msg, initial_card)

        def progress_cb(current, total):
            elapsed = max(0.001, time.time() - start_time)
            speed_bps = current / elapsed
            speed_mbps = speed_bps / (1024 * 1024)
            remaining_bytes = max(0, total - current)
            eta = remaining_bytes / speed_bps if speed_bps > 0 else 0.0
            percent = (current / total * 100.0) if total > 0 else 0.0

            progress_tracker[key] = {
                "file_name": name,
                "current": current,
                "total": total,
                "percent": percent,
                "speed": speed_mbps,
                "time_left": eta,
            }

        term_task = asyncio.create_task(terminal_progress_loop(key, typ="upload"))
        tg_task = asyncio.create_task(telegram_progress_loop(key, status_msg, typ="upload"))

        try:
            if ext in IMAGE_EXTS:
                if HAS_PIL:
                    try:
                        async with cpu_semaphore:
                            jpeg_buf = await asyncio.wait_for(
                                asyncio.to_thread(sanitize_image_to_jpeg_bytes, file_path),
                                timeout=15.0
                            )
                    except Exception as img_err:
                        move_to_corrupted(file_path, f"Bad image: {img_err}")
                        return None

                    uploaded_file = await asyncio.wait_for(
                        telethon_client.upload_file(
                            jpeg_buf,
                            part_size_kb=CHUNK_SIZE_KB,
                            progress_callback=progress_cb
                        ),
                        timeout=120.0
                    )
                else:
                    uploaded_file = await asyncio.wait_for(
                        telethon_client.upload_file(
                            file_path,
                            part_size_kb=CHUNK_SIZE_KB,
                            progress_callback=progress_cb
                        ),
                        timeout=120.0
                    )

                print(f"\n  [Uploaded Photo] {name}")
                return InputMediaUploadedPhoto(file=uploaded_file)

            else:
                try:
                    async with cpu_semaphore:
                        duration, width, height, thumb_buf = await asyncio.wait_for(
                            asyncio.to_thread(extract_video_meta_and_thumb, file_path),
                            timeout=15.0
                        )
                except asyncio.TimeoutError:
                    move_to_corrupted(file_path, "OpenCV hung >15s")
                    return None
                except Exception as vid_err:
                    move_to_corrupted(file_path, f"Bad video: {vid_err}")
                    return None

                if thumb_buf is not None:
                    uploaded_file, uploaded_thumb = await asyncio.wait_for(
                        asyncio.gather(
                            parallel_upload_file(
                                telethon_client,
                                file_path,
                                progress_callback=progress_cb,
                                workers=PARALLEL_WORKERS
                            ),
                            telethon_client.upload_file(thumb_buf)
                        ),
                        timeout=UPLOAD_TIMEOUT
                    )
                else:
                    uploaded_file = await asyncio.wait_for(
                        parallel_upload_file(
                            telethon_client,
                            file_path,
                            progress_callback=progress_cb,
                            workers=PARALLEL_WORKERS
                        ),
                        timeout=UPLOAD_TIMEOUT
                    )
                    uploaded_thumb = None

                if ext != ".mp4":
                    uploaded_file.name = os.path.splitext(uploaded_file.name)[0] + ".mp4"

                video_attr = DocumentAttributeVideo(
                    duration=duration,
                    w=width,
                    h=height,
                    supports_streaming=True,
                    nosound=False
                )
                print(f"\n  [Uploaded Video] {name} ({width}x{height}, {duration}s)")
                return InputMediaUploadedDocument(
                    file=uploaded_file,
                    thumb=uploaded_thumb,
                    mime_type="video/mp4",
                    attributes=[video_attr],
                    nosound_video=False,
                    force_file=False
                )

        except FloodWaitError as fw:
            wait_time = fw.seconds + 5
            print(f"\n  [FloodWait during upload] Sleeping {wait_time}s...")
            await asyncio.sleep(wait_time)
        except (asyncio.TimeoutError, TimeoutError, ConnectionError) as net_err:
            if attempt == 2:
                print(f"\n  [Upload failed after 3 timeouts] {name}")
                return None
            print(f"\n  [Timeout retry {attempt + 1}/3] {name}: {net_err}")
            await asyncio.sleep(2)
        finally:
            progress_tracker.pop(key, None)
            term_task.cancel()
            tg_task.cancel()


# ================= FIFO QUEUE WORKER =================
async def process_job(job: dict):
    """Processes every link in a single user message sequentially: download -> upload -> copy -> delete -> notify."""
    global progress_info
    bot = job["bot"]
    chat_id = job["chat_id"]
    orig_msg_id = job["message_id"]
    urls = job["urls"]
    total_links = len(urls)

    progress_info = {"uploaded": 0, "total": total_links}
    await resolve_channels()

    for idx, url in enumerate(urls, start=1):
        dl_key = (chat_id, f"download_{idx}")
        progress_tracker[dl_key] = {
            "file_name": url[:45],
            "current": 0,
            "total": 0,
            "percent": 0.0,
            "speed": 0.0,
            "time_left": 0.0,
        }

        initial_dl_card = (
            f"⏳ **𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚 :** `{progress_info['uploaded']} / {progress_info['total']}` links done.\n\n"
            f"```\n{format_progress_text(progress_tracker[dl_key], typ='download')}\n```"
        )
        status_msg = await safe_send(bot, chat_id, initial_dl_card)

        # 1. Download single link with live Telegram progress card
        dl_tg_task = asyncio.create_task(telegram_progress_loop(dl_key, status_msg, typ="download"))
        try:
            downloaded_files = await asyncio.to_thread(download_single_url, url, DOWN_PATH, dl_key)
        finally:
            progress_tracker.pop(dl_key, None)
            dl_tg_task.cancel()

        if not downloaded_files:
            await safe_delete(status_msg)
            await safe_send(
                bot,
                chat_id,
                f"⚠️ **Skipped link `{idx}/{total_links}`** (already downloaded or failed):\n`{url}`"
            )
            progress_info["uploaded"] += 1
            continue

        # 2. Upload, forward, and delete each file produced by this link before moving to next link
        uploaded_count_for_link = 0
        for file_idx, file_path in enumerate(downloaded_files, start=1):
            if not os.path.exists(file_path):
                continue

            file_name = os.path.basename(file_path)
            print(f"\n[Link {idx}/{total_links} | File {file_idx}/{len(downloaded_files)}] Starting: {file_name}")

            while True:
                try:
                    media = await upload_and_wrap_media(
                        file_path,
                        chat_id,
                        f"{idx}_{file_idx}",
                        status_msg=status_msg
                    )
                    if media is None:
                        break

                    await safe_edit(
                        status_msg,
                        f"📤 **Sending & Copying ({idx}/{total_links}) :** `{file_name}`"
                    )

                    uploaded_msg = await asyncio.wait_for(
                        telethon_client.send_file(
                            main_entity,
                            media,
                            force_document=False,
                            supports_streaming=True
                        ),
                        timeout=60.0
                    )

                    await forward_to_channels(uploaded_msg)

                    if os.path.exists(file_path):
                        os.remove(file_path)

                    uploaded_count_for_link += 1
                    print(f"  [Done & Deleted] {file_name}")

                    if file_idx < len(downloaded_files):
                        await asyncio.sleep(SINGLE_FILE_DELAY)
                    break

                except FloodWaitError as fw:
                    wait_time = fw.seconds + 5
                    print(f"  [FloodWait on send] Sleeping {wait_time}s...")
                    await asyncio.sleep(wait_time)
                except (asyncio.TimeoutError, TimeoutError):
                    print(f"  [Send timeout] {file_name}, retrying in 3s...")
                    await asyncio.sleep(3)
                except Exception as single_err:
                    logger.error(f"[Skipped due to error] {file_name}: {single_err}")
                    break

        await safe_delete(status_msg)
        progress_info["uploaded"] += 1

        # 3. Standalone processing notification (NO reply) before starting next link
        await safe_send(
            bot,
            chat_id,
            f"✅ **Link `{idx}/{total_links}` downloaded, uploaded & deleted ({uploaded_count_for_link} file(s)):**\n`{url}`"
        )

    # 4. All links in this message finished -> REPLY to the user's original message
    await safe_send(
        bot,
        chat_id,
        f"🎉 **All links has been downloaded & processed (`{total_links}/{total_links}`)!**",
        reply_to_message_id=orig_msg_id
    )


async def queue_worker():
    """Runs continuously in the background, processing one queued message at a time in FIFO order."""
    while True:
        job = await job_queue.get()
        try:
            await process_job(job)
        except Exception as err:
            logger.error(f"Queue job failed: {err}")
            await safe_send(
                job["bot"],
                job["chat_id"],
                f"❌ Error while processing job: `{err}`",
                reply_to_message_id=job["message_id"]
            )
        finally:
            job_queue.task_done()


def ensure_worker_started():
    global queue_worker_task
    if queue_worker_task is None or queue_worker_task.done():
        queue_worker_task = asyncio.create_task(queue_worker())


# ================= TELEGRAM HANDLERS =================
async def handle_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Accepts a sent .txt file (like list.txt), queues it in FIFO order, and starts immediately."""
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await safe_reply(update, f"Unauthorized user.\nYour Telegram ID is: `{user_id}`")
        return

    doc = update.message.document
    if not doc or not (doc.file_name or "").lower().endswith(".txt"):
        await safe_reply(update, "Please send a `.txt` file containing one URL per line.")
        return

    tg_file = await doc.get_file()
    raw_bytes = await tg_file.download_as_bytearray()
    text = raw_bytes.decode("utf-8", errors="ignore")
    urls = extract_urls_from_text(text)

    if not urls:
        await safe_reply(update, "No valid `http/https` URLs found in that `.txt` file.")
        return

    position = job_queue.qsize() + 1
    await job_queue.put({
        "bot": context.bot,
        "chat_id": update.effective_chat.id,
        "message_id": update.message.message_id,
        "urls": urls,
    })
    ensure_worker_started()

    await safe_reply(
        update,
        f"📄 Queued `{doc.file_name}` (**{len(urls)}** link(s)) — starting in order (queue position #{position})."
    )


async def handle_url_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Accepts URLs pasted directly in a Telegram chat message, queues them in FIFO order, and starts immediately."""
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await safe_reply(update, f"Unauthorized user.\nYour Telegram ID is: `{user_id}`")
        return

    text = update.message.text or ""
    urls = extract_urls_from_text(text)
    if not urls:
        return

    position = job_queue.qsize() + 1
    await job_queue.put({
        "bot": context.bot,
        "chat_id": update.effective_chat.id,
        "message_id": update.message.message_id,
        "urls": urls,
    })
    ensure_worker_started()

    await safe_reply(
        update,
        f"🔗 Queued **{len(urls)}** link(s) — starting in order (queue position #{position})."
    )


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await safe_reply(update, f"Unauthorized user.\nYour Telegram ID is: `{user_id}`")
        return

    await safe_reply(
        update,
        "Ready! Send a **`.txt` file** (like `list.txt`) or **paste URLs directly** in chat.\n"
        "Downloads and uploads will start automatically in strict queue order, one link at a time.",
        reply_markup=ReplyKeyboardRemove()
    )


async def post_init(application):
    await resolve_channels()
    ensure_worker_started()
    print(f"Connected to Telegram & resolved {MAIN_CHANNEL} + {len(forward_entities)} forward channels!")


async def post_shutdown(application):
    if queue_worker_task and not queue_worker_task.done():
        queue_worker_task.cancel()
    if telethon_client.is_connected():
        await telethon_client.disconnect()


def main():
    print(f"Download/Upload folder: {DOWN_PATH}")
    print(f"Using FFmpeg: {FFMPEG_PATH}")
    print(f"Main Channel: {MAIN_CHANNEL}")
    print(f"Forward Channels: {FORWARD_CHANNELS}")
    print(f"Parallel Workers: {PARALLEL_WORKERS} connections ({CHUNK_SIZE_KB} KB chunks)")
    print(f"cryptg C-extension: {'Enabled' if HAS_CRYPTG else 'Not installed'}")
    print(f"Pillow support: {'Enabled' if HAS_PIL else 'Not installed'}")
    print(f"OpenCV Thumbnails: {'Enabled' if HAS_CV2 else 'Not installed'}")

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .connect_timeout(30.0)
        .read_timeout(30.0)
        .write_timeout(30.0)
        .pool_timeout(30.0)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(MessageHandler(filters.Document.ALL, handle_document))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_url_message))
    app.run_polling()


if __name__ == "__main__":
    main()
