import os
import io
import re
import math
import time
import random
import shutil
import asyncio
import logging
import yt_dlp
from yt_dlp.networking.impersonate import ImpersonateTarget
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
    ReplyKeyboardMarkup,
    KeyboardButton,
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
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

# Silence noisy Telethon/HTTPX logs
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
API_ID = int(os.environ.get("API_ID", 25399723))
API_HASH = os.environ.get("API_HASH", "49bf6c6103c8eb427911362c6d5d5bf3")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "7072312985:AAHgR5Lc87DxZANKH2cIeXCgd1PuSInMYD0")

MAIN_CHANNEL = os.environ.get("MAIN_CHANNEL", "@twitterpanu1")
FORWARD_CHANNELS = [
    ch.strip()
    for ch in os.environ.get(
        "FORWARD_CHANNELS", "@twitterpanu2,@twitterpanu3,@twitterpanu4"
    ).split(",")
    if ch.strip()
]

ALLOWED_USER_IDS = {
    int(uid.strip())
    for uid in os.environ.get("ALLOWED_USER_IDS", "2007860433").split(",")
    if uid.strip()
}

# Optional proxy for Railway if needed (e.g., http://user:pass@host:port or socks5://...)
PROXY_URL = os.environ.get("PROXY_URL", "").strip() or None

PARALLEL_WORKERS = int(os.environ.get("PARALLEL_WORKERS", 4))
CHUNK_SIZE_KB = 512
SINGLE_FILE_DELAY = 1.5
UPLOAD_TIMEOUT = 1800.0
MAX_PREFETCH_QUEUE = 2  # Keeps at most 2 downloaded videos buffered on Railway disk at once
# =================================================

# Railway-safe writable directory (/tmp on Linux, script folder on Windows)
BASE_DIR = (
    os.path.join("/tmp", "tg_media_pipeline")
    if os.name != "nt"
    else os.path.dirname(os.path.abspath(__file__))
)
DOWNLOAD_DIR = os.path.join(BASE_DIR, "downloads")
SESSION_DIR = os.path.join(BASE_DIR, "TelegramBotSession")
os.makedirs(DOWNLOAD_DIR, exist_ok=True)
os.makedirs(SESSION_DIR, exist_ok=True)
SESSION_PATH = os.path.join(SESSION_DIR, "indianreelsszz_bot")

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp"}

HELP_BTN_TEXT = "📋 Send Links"
MAIN_KEYBOARD = ReplyKeyboardMarkup(
    [[KeyboardButton(HELP_BTN_TEXT)]],
    resize_keyboard=True,
    is_persistent=True,
)

telethon_client = TelegramClient(
    SESSION_PATH,
    API_ID,
    API_HASH,
    use_ipv6=False,
    connection_retries=10,
    retry_delay=2,
    timeout=30,
    flood_sleep_threshold=5,
)

main_entity = None
forward_entities = {}
cpu_semaphore = asyncio.Semaphore(2)
is_running = False
URL_REGEX = re.compile(r"https?://[^\s<>\"']+")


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
    workers: int = PARALLEL_WORKERS,
):
    """Uploads a file using parallel MTProto connections and 512 KB chunks."""
    file_size = os.path.getsize(file_path)
    file_name = os.path.basename(file_path)

    if file_size < 10 * 1024 * 1024 or workers <= 1:
        return await client.upload_file(file_path, part_size_kb=CHUNK_SIZE_KB)

    part_size = CHUNK_SIZE_KB * 1024
    part_count = math.ceil(file_size / part_size)
    is_big = file_size > 10 * 1024 * 1024
    file_id = random.randint(-2**63, 2**63 - 1)

    pool = ParallelUploadSender(client, connection_count=workers)
    await pool.init_senders()

    queue = asyncio.Queue()
    for part_index in range(part_count):
        queue.put_nowait(part_index)

    file_lock = asyncio.Lock()

    try:
        with open(file_path, "rb") as f:
            async def worker(sender: MTProtoSender):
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
                            bytes=chunk,
                        )
                    else:
                        request = SaveFilePartRequest(
                            file_id=file_id,
                            file_part=part_index,
                            bytes=chunk,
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

                    queue.task_done()

            await asyncio.gather(*(worker(sender) for sender in pool.senders))

        if is_big:
            return InputFileBig(id=file_id, parts=part_count, name=file_name)
        return InputFile(id=file_id, parts=part_count, name=file_name, md5_checksum="")
    finally:
        await pool.cleanup()
# ================================================================


# ================= TELEGRAM MESSAGE HELPERS =================
async def safe_send(bot, chat_id: int, text: str, parse_mode: str = None, reply_markup=None):
    for attempt in range(4):
        try:
            return await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=parse_mode,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
                read_timeout=25,
                write_timeout=25,
                connect_timeout=25,
            )
        except RetryAfter as ra:
            await asyncio.sleep(ra.retry_after + 1)
        except Exception as e:
            logger.warning(f"[Send retry {attempt + 1}/4] {e}")
            await asyncio.sleep(2)
    return None


async def safe_delete(msg):
    if msg is None:
        return
    for attempt in range(3):
        try:
            await msg.delete()
            return
        except RetryAfter as ra:
            await asyncio.sleep(ra.retry_after + 1)
        except BadRequest:
            return
        except Exception:
            await asyncio.sleep(1)
# ================================================================


# ================= YT-DLP DOWNLOADER =================
def _probe_filename_sync(url: str) -> str:
    ydl_opts = {
        "format": "bestvideo[height<=1080]+bestaudio/best[height<=1080]/best[height<=720]/best",
        "merge_output_format": "mp4",
        "outtmpl": "%(title).120s.mp4",
        "windowsfilenames": True,
        "impersonate": ImpersonateTarget("chrome"),
        "socket_timeout": 15,
        "quiet": True,
        "no_warnings": True,
    }
    if PROXY_URL:
        ydl_opts["proxy"] = PROXY_URL

    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            if info:
                if "entries" in info and info["entries"]:
                    info = next((e for e in info["entries"] if e), info)
                raw = os.path.basename(ydl.prepare_filename(info))
                return os.path.splitext(raw)[0] + ".mp4"
    except Exception:
        pass
    return "video.mp4"


def _download_single_url_sync(url: str, item_dir: str):
    os.makedirs(item_dir, exist_ok=True)
    ydl_opts = {
        "format": "bestvideo[height<=1080]+bestaudio/best[height<=1080]/best[height<=720]/best",
        "merge_output_format": "mp4",
        "outtmpl": os.path.join(item_dir, "%(title).120s.%(ext)s"),
        "windowsfilenames": True,
        "impersonate": ImpersonateTarget("chrome"),
        "concurrent_fragment_downloads": 12,
        "buffersize": 1024 * 64,
        "continuedl": True,
        "nooverwrites": False,
        "retries": 15,
        "fragment_retries": 15,
        "socket_timeout": 20,
        "ignoreerrors": False,
        "quiet": True,
        "no_warnings": True,
    }
    if PROXY_URL:
        ydl_opts["proxy"] = PROXY_URL

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        if not info:
            raise ValueError("Failed to extract video info")

        if "entries" in info and info["entries"]:
            info = next((e for e in info["entries"] if e), None)
            if not info:
                raise ValueError("Empty playlist entry")

        expected_path = ydl.prepare_filename(info)
        base, _ = os.path.splitext(expected_path)
        mp4_path = base + ".mp4"

        if os.path.exists(mp4_path) and os.path.getsize(mp4_path) > 0:
            final_path = mp4_path
        elif os.path.exists(expected_path) and os.path.getsize(expected_path) > 0:
            final_path = expected_path
        else:
            candidates = [
                os.path.join(item_dir, f)
                for f in os.listdir(item_dir)
                if os.path.isfile(os.path.join(item_dir, f))
                and not f.endswith((".part", ".ytdl", ".temp"))
            ]
            if not candidates:
                raise FileNotFoundError("Downloaded file missing on disk")
            final_path = max(candidates, key=os.path.getsize)

        return final_path, os.path.basename(final_path)
# ================================================================


# ================= CHANNEL & MEDIA PROCESSING =================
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
    """Copies the uploaded media to all FORWARD_CHANNELS without the 'Forwarded from' tag or caption."""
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
                        force_document=False,
                    ),
                    timeout=45.0,
                )
                logger.info(f"[Copied without forward tag] -> {channel}")
                break
            except FloodWaitError as fw:
                await asyncio.sleep(fw.seconds + 5)
            except (asyncio.TimeoutError, TimeoutError, ConnectionError):
                await asyncio.sleep(2)
            except Exception as e:
                logger.error(f"Copy failed to {channel}: {e}")
                break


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
    """Extracts exact video dimensions, duration, and a non-black JPEG thumbnail."""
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


async def upload_and_wrap_media(file_path: str):
    """Uploads a single photo or streamable video using parallel chunk connections."""
    name = os.path.basename(file_path)
    ext = os.path.splitext(file_path)[1].lower()

    for attempt in range(3):
        try:
            if ext in IMAGE_EXTS:
                if HAS_PIL:
                    async with cpu_semaphore:
                        jpeg_buf = await asyncio.wait_for(
                            asyncio.to_thread(sanitize_image_to_jpeg_bytes, file_path),
                            timeout=15.0,
                        )
                    uploaded_file = await asyncio.wait_for(
                        telethon_client.upload_file(jpeg_buf, part_size_kb=CHUNK_SIZE_KB),
                        timeout=120.0,
                    )
                else:
                    uploaded_file = await asyncio.wait_for(
                        telethon_client.upload_file(file_path, part_size_kb=CHUNK_SIZE_KB),
                        timeout=120.0,
                    )
                return InputMediaUploadedPhoto(file=uploaded_file)

            async with cpu_semaphore:
                duration, width, height, thumb_buf = await asyncio.wait_for(
                    asyncio.to_thread(extract_video_meta_and_thumb, file_path),
                    timeout=15.0,
                )

            if thumb_buf is not None:
                uploaded_file, uploaded_thumb = await asyncio.wait_for(
                    asyncio.gather(
                        parallel_upload_file(
                            telethon_client, file_path, workers=PARALLEL_WORKERS
                        ),
                        telethon_client.upload_file(thumb_buf),
                    ),
                    timeout=UPLOAD_TIMEOUT,
                )
            else:
                uploaded_file = await asyncio.wait_for(
                    parallel_upload_file(
                        telethon_client, file_path, workers=PARALLEL_WORKERS
                    ),
                    timeout=UPLOAD_TIMEOUT,
                )
                uploaded_thumb = None

            if ext != ".mp4":
                uploaded_file.name = os.path.splitext(uploaded_file.name)[0] + ".mp4"

            video_attr = DocumentAttributeVideo(
                duration=duration,
                w=width,
                h=height,
                supports_streaming=True,
                nosound=False,
            )
            logger.info(f"[Uploaded Video] {name} ({width}x{height}, {duration}s)")
            return InputMediaUploadedDocument(
                file=uploaded_file,
                thumb=uploaded_thumb,
                mime_type="video/mp4",
                attributes=[video_attr],
                nosound_video=False,
                force_file=False,
            )

        except FloodWaitError as fw:
            await asyncio.sleep(fw.seconds + 5)
        except (asyncio.TimeoutError, TimeoutError, ConnectionError) as net_err:
            if attempt == 2:
                logger.error(f"[Upload failed after 3 timeouts] {name}")
                return None
            logger.warning(f"[Timeout retry {attempt + 1}/3] {name}: {net_err}")
            await asyncio.sleep(2)
        except Exception as err:
            logger.error(f"[Upload error] {name}: {err}")
            return None
    return None
# ================================================================


# ================= SIMULTANEOUS DOWNLOAD + UPLOAD PIPELINE =================
async def run_pipeline(bot, chat_id: int, urls: list[str]):
    global is_running
    try:
        await resolve_channels()

        total = len(urls)
        await safe_send(bot, chat_id, f"{total} links found")

        upload_queue: asyncio.Queue = asyncio.Queue(maxsize=MAX_PREFETCH_QUEUE)
        done_messages = []
        completed_items = []

        async def downloader_worker():
            for idx, url in enumerate(urls, start=1):
                item_dir = os.path.join(DOWNLOAD_DIR, f"item_{int(time.time())}_{idx}")
                probed_name = await asyncio.to_thread(_probe_filename_sync, url)

                # 2nd message: downloading {link | filename}
                dl_msg = await safe_send(
                    bot, chat_id, f"downloading {url} | {probed_name}"
                )

                try:
                    file_path, filename = await asyncio.to_thread(
                        _download_single_url_sync, url, item_dir
                    )
                    # Delete 2nd message immediately after download
                    await safe_delete(dl_msg)

                    # Hand off to uploader worker and immediately start downloading next link
                    await upload_queue.put((url, file_path, filename, item_dir))

                except Exception as dl_err:
                    logger.error(f"Download failed for {url}: {dl_err}")
                    await safe_delete(dl_msg)
                    shutil.rmtree(item_dir, ignore_errors=True)
                    fail_msg = await safe_send(
                        bot, chat_id, f"done processing {url} | FAILED ({dl_err})"
                    )
                    if fail_msg:
                        done_messages.append(fail_msg)

            await upload_queue.put(None)

        async def uploader_worker():
            while True:
                job = await upload_queue.get()
                if job is None:
                    upload_queue.task_done()
                    break

                url, file_path, filename, item_dir = job

                # 3rd message: uploading {link | filename}
                ul_msg = await safe_send(
                    bot, chat_id, f"uploading {url} | {filename}"
                )

                try:
                    media = await upload_and_wrap_media(file_path)
                    if media is not None:
                        for attempt in range(3):
                            try:
                                uploaded_msg = await asyncio.wait_for(
                                    telethon_client.send_file(
                                        main_entity,
                                        media,
                                        force_document=False,
                                        supports_streaming=True,
                                    ),
                                    timeout=60.0,
                                )
                                await forward_to_channels(uploaded_msg)
                                completed_items.append((url, filename))
                                break
                            except FloodWaitError as fw:
                                await asyncio.sleep(fw.seconds + 5)
                            except (asyncio.TimeoutError, TimeoutError):
                                if attempt == 2:
                                    raise
                                await asyncio.sleep(3)

                    # Delete local file right after uploading and copying
                    if os.path.exists(file_path):
                        os.remove(file_path)
                    shutil.rmtree(item_dir, ignore_errors=True)

                    # Delete 3rd message and send done processing {link | filename}
                    await safe_delete(ul_msg)
                    done_msg = await safe_send(
                        bot, chat_id, f"done processing {url} | {filename}"
                    )
                    if done_msg:
                        done_messages.append(done_msg)

                    await asyncio.sleep(SINGLE_FILE_DELAY)

                except Exception as ul_err:
                    logger.error(f"Upload failed for {filename}: {ul_err}")
                    if os.path.exists(file_path):
                        os.remove(file_path)
                    shutil.rmtree(item_dir, ignore_errors=True)
                    await safe_delete(ul_msg)
                    done_msg = await safe_send(
                        bot, chat_id, f"done processing {url} | FAILED"
                    )
                    if done_msg:
                        done_messages.append(done_msg)
                finally:
                    upload_queue.task_done()

        await asyncio.gather(downloader_worker(), uploader_worker())

        # Delete all "done processing" messages in current run
        for msg in done_messages:
            await safe_delete(msg)

        # Final message
        if completed_items:
            formatted_list = "\n".join(
                f"`{link} | {fname}`" for link, fname in completed_items
            )
            final_text = f"processed all links given by user\n\n{formatted_list}"
        else:
            final_text = "processed all links given by user\n\n(No files succeeded)"

        if len(final_text) <= 4000:
            await safe_send(bot, chat_id, final_text, parse_mode="Markdown")
        else:
            await safe_send(bot, chat_id, "processed all links given by user\n")
            chunk = ""
            for link, fname in completed_items:
                line = f"`{link} | {fname}`\n"
                if len(chunk) + len(line) > 3800:
                    await safe_send(bot, chat_id, chunk, parse_mode="Markdown")
                    chunk = line
                else:
                    chunk += line
            if chunk:
                await safe_send(bot, chat_id, chunk, parse_mode="Markdown")

    except Exception as fatal_err:
        logger.error(f"Pipeline fatal error: {fatal_err}")
        await safe_send(bot, chat_id, f"❌ Error: {fatal_err}")
    finally:
        is_running = False
# ================================================================


# ================= BOT HANDLERS =================
def extract_urls(text: str) -> list[str]:
    if not text:
        return []
    urls = [u.rstrip(".,);]") for u in URL_REGEX.findall(text)]
    return list(dict.fromkeys(urls))


async def handle_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await update.message.reply_text(
            f"Unauthorized user.\nYour Telegram ID is: `{user_id}`",
            parse_mode="Markdown",
        )
        return

    await update.message.reply_text(
        "Paste your links directly here (one per line or space-separated), or send a `list.txt` file.",
        parse_mode="Markdown",
        reply_markup=MAIN_KEYBOARD,
    )


async def handle_text_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global is_running
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await update.message.reply_text(
            f"Unauthorized user.\nYour Telegram ID is: `{user_id}`",
            parse_mode="Markdown",
        )
        return

    text = update.message.text or ""
    if text.strip() == HELP_BTN_TEXT:
        await handle_start(update, context)
        return

    urls = extract_urls(text)
    if not urls:
        await update.message.reply_text("No valid links found. Paste one or more URLs.")
        return

    if is_running:
        await update.message.reply_text("⏳ A batch is already running. Please wait until it completes.")
        return

    is_running = True
    asyncio.create_task(run_pipeline(context.bot, update.effective_chat.id, urls))


async def handle_document_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global is_running
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        return

    doc = update.message.document
    if not doc or not (doc.file_name or "").lower().endswith(".txt"):
        await update.message.reply_text("Please send a `.txt` file containing links or paste them directly.")
        return

    if is_running:
        await update.message.reply_text("⏳ A batch is already running. Please wait until it completes.")
        return

    tg_file = await doc.get_file()
    data = await tg_file.download_as_bytearray()
    urls = extract_urls(data.decode("utf-8", errors="ignore"))
    if not urls:
        await update.message.reply_text("No valid links found inside the `.txt` file.")
        return

    is_running = True
    asyncio.create_task(run_pipeline(context.bot, update.effective_chat.id, urls))


async def post_init(application):
    await resolve_channels()
    logger.info(
        f"Connected to Telegram & resolved {MAIN_CHANNEL} + {len(forward_entities)} forward channels!"
    )


async def post_shutdown(application):
    if telethon_client.is_connected():
        await telethon_client.disconnect()


def main():
    logger.info(f"Base Temp Folder: {BASE_DIR}")
    logger.info(f"Main Channel: {MAIN_CHANNEL}")
    logger.info(f"Forward Channels: {FORWARD_CHANNELS}")
    logger.info(f"Parallel Workers: {PARALLEL_WORKERS} connections ({CHUNK_SIZE_KB} KB chunks)")
    logger.info(f"cryptg C-extension: {'Enabled' if HAS_CRYPTG else 'Not installed'}")
    logger.info(f"Pillow support: {'Enabled' if HAS_PIL else 'Not installed'}")
    logger.info(f"OpenCV Thumbnails: {'Enabled' if HAS_CV2 else 'Not installed'}")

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
    app.add_handler(CommandHandler("start", handle_start))
    app.add_handler(MessageHandler(filters.Document.ALL, handle_document_message))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_message))
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
