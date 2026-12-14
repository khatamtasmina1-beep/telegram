import os
import io
import re
import json
import math
import time
import random
import shutil
import asyncio
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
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
from telegram import Update, ReplyKeyboardMarkup, KeyboardButton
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

PROXY_URL = os.environ.get("PROXY_URL", "").strip() or None
PARALLEL_WORKERS = int(os.environ.get("PARALLEL_WORKERS", 10))
INFLIGHT_PER_WORKER = 2
CHUNK_SIZE_KB = 512
SINGLE_FILE_DELAY = 0.5
UPLOAD_TIMEOUT = 1800.0
HISTORY_SCAN_DEPTH = 150  # How many recent message IDs backwards to scan for unfinished batches
# =================================================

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
ANCHOR_FILE = os.path.join(BASE_DIR, "chat_anchors.json")

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp"}
HELP_BTN_TEXT = "📋 Send Links"
RECOVER_BTN_TEXT = "🔄 Resume Unfinished"
MAIN_KEYBOARD = ReplyKeyboardMarkup(
    [[KeyboardButton(HELP_BTN_TEXT), KeyboardButton(RECOVER_BTN_TEXT)]],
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
bot_user_id = None
cpu_semaphore = asyncio.Semaphore(2)
URL_REGEX = re.compile(r"https?://[^\s<>\"'`]+")

# Global sequential queue for incoming user messages (batches)
# Queue items are tuples: (chat_id, urls, existing_done_msg_ids, existing_completed_pairs)
BATCH_QUEUE: asyncio.Queue = None
worker_task: asyncio.Task = None
is_worker_busy = False
recovery_lock = asyncio.Lock()

# ================= LIVE WEB STATUS STATE =================
STATUS_STATE = {
    "status": "Idle — Ready for links",
    "cryptg": HAS_CRYPTG,
    "workers": PARALLEL_WORKERS,
    "queued_batches": 0,
    "total": 0,
    "completed": 0,
    "downloading": "None",
    "download_percent": 0.0,
    "download_speed": "0.00 MB/s",
    "download_eta": "0.0s",
    "uploading": "None",
    "upload_percent": 0.0,
    "upload_speed": "0.00 MB/s",
    "upload_eta": "0.0s",
    "recent_logs": [],
}


def push_web_log(msg: str):
    timestamp = time.strftime("%H:%M:%S")
    STATUS_STATE["recent_logs"].append(f"[{timestamp}] {msg}")
    if len(STATUS_STATE["recent_logs"]) > 60:
        STATUS_STATE["recent_logs"] = STATUS_STATE["recent_logs"][-60:]


def _load_anchors() -> dict:
    if os.path.exists(ANCHOR_FILE):
        try:
            with open(ANCHOR_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def update_chat_anchor(chat_id: int, msg_id: int):
    if not chat_id or not msg_id:
        return
    anchors = _load_anchors()
    key = str(chat_id)
    if msg_id > anchors.get(key, 0):
        anchors[key] = msg_id
        try:
            with open(ANCHOR_FILE, "w", encoding="utf-8") as f:
                json.dump(anchors, f)
        except Exception:
            pass


class StatusPageHandler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()

    def do_GET(self):
        if self.path == "/status":
            q_size = BATCH_QUEUE.qsize() if BATCH_QUEUE is not None else 0
            payload = json.dumps({
                "status": STATUS_STATE["status"],
                "cryptg": STATUS_STATE["cryptg"],
                "workers": STATUS_STATE["workers"],
                "queued_batches": q_size,
                "total": STATUS_STATE["total"],
                "completed": STATUS_STATE["completed"],
                "downloading": STATUS_STATE["downloading"],
                "download_percent": round(STATUS_STATE["download_percent"], 1),
                "download_speed": STATUS_STATE["download_speed"],
                "download_eta": STATUS_STATE["download_eta"],
                "uploading": STATUS_STATE["uploading"],
                "upload_percent": round(STATUS_STATE["upload_percent"], 1),
                "upload_speed": STATUS_STATE["upload_speed"],
                "upload_eta": STATUS_STATE["upload_eta"],
                "recent_logs": list(reversed(STATUS_STATE["recent_logs"])),
            }).encode("utf-8")

            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        page = """<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Telegram Media Sequential Queue Status</title>
  <style>
    body { background:#0d1117; color:#e6edf3; font-family:Consolas,monospace; padding:24px; margin:0; }
    .card { background:#161b22; border:1px solid #30363d; border-radius:8px; padding:18px; margin-bottom:16px; }
    h2 { margin:0 0 12px 0; color:#58a6ff; }
    .row { margin:6px 0; font-size:14px; }
    .label { color:#8b949e; display:inline-block; width:165px; }
    .bar-bg { background:#21262d; border-radius:6px; height:16px; width:100%; overflow:hidden; margin:6px 0 14px 0; }
    .bar-dl { background:#1f6feb; height:100%; width:0%; transition:width 0.25s ease; }
    .bar-ul { background:#2ea043; height:100%; width:0%; transition:width 0.25s ease; }
    pre { background:#010409; border:1px solid #30363d; padding:14px; border-radius:6px; max-height:420px; overflow-y:auto; font-size:13px; line-height:1.45; white-space:pre-wrap; word-break:break-word; }
    .dot { display:inline-block; width:8px; height:8px; border-radius:50%; background:#2ea043; margin-right:8px; }
  </style>
</head>
<body>
  <div class="card">
    <h2><span class="dot" id="liveDot"></span>Telegram Sequential Queue (Auto-Recovery Enabled)</h2>
    <div class="row"><span class="label">State:</span> <b id="stateText">Connecting...</b> &nbsp;|&nbsp; <span id="engineInfo" style="color:#8b949e;"></span></div>
    <div class="row"><span class="label">Current Batch:</span> <span id="batchText">0 / 0 links</span> &nbsp;|&nbsp; <b>Waiting Batches in Stack:</b> <span id="queuedText">0</span></div>

    <div class="row" style="margin-top:12px;"><span class="label">Downloading:</span> <span id="dlName">None</span></div>
    <div class="row"><span class="label">Download Speed:</span> <span id="dlSpeed">0.00 MB/s</span> &nbsp;|&nbsp; <b>ETA:</b> <span id="dlEta">0.0s</span> &nbsp;|&nbsp; <b id="dlPctText">0.0%</b></div>
    <div class="bar-bg"><div class="bar-dl" id="dlBar"></div></div>

    <div class="row"><span class="label">Uploading:</span> <span id="ulName">None</span></div>
    <div class="row"><span class="label">Upload Speed:</span> <span id="ulSpeed">0.00 MB/s</span> &nbsp;|&nbsp; <b>ETA:</b> <span id="ulEta">0.0s</span> &nbsp;|&nbsp; <b id="ulPctText">0.0%</b></div>
    <div class="bar-bg"><div class="bar-ul" id="ulBar"></div></div>
  </div>
  <div class="card">
    <h2>Live Logs</h2>
    <pre id="logsBox">Waiting for logs...</pre>
  </div>

  <script>
    async function pollStatus() {
      try {
        const res = await fetch('/status', { cache: 'no-store' });
        if (!res.ok) throw new Error('HTTP ' + res.status);
        const data = await res.json();

        document.getElementById('liveDot').style.background = '#2ea043';
        document.getElementById('stateText').textContent = data.status;
        document.getElementById('engineInfo').textContent = 'Workers: ' + data.workers + 'x | cryptg: ' + (data.cryptg ? 'ON' : 'OFF');
        document.getElementById('batchText').textContent = data.completed + ' / ' + data.total + ' links';
        document.getElementById('queuedText').textContent = data.queued_batches;

        document.getElementById('dlName').textContent = data.downloading;
        document.getElementById('dlSpeed').textContent = data.download_speed;
        document.getElementById('dlEta').textContent = data.download_eta;
        document.getElementById('dlPctText').textContent = data.download_percent.toFixed(1) + '%';
        document.getElementById('dlBar').style.width = data.download_percent + '%';

        document.getElementById('ulName').textContent = data.uploading;
        document.getElementById('ulSpeed').textContent = data.upload_speed;
        document.getElementById('ulEta').textContent = data.upload_eta;
        document.getElementById('ulPctText').textContent = data.upload_percent.toFixed(1) + '%';
        document.getElementById('ulBar').style.width = data.upload_percent + '%';

        const logsBox = document.getElementById('logsBox');
        logsBox.textContent = data.recent_logs.length
          ? data.recent_logs.join('\\n')
          : 'No activity yet. Send links to your Telegram bot to begin.';
      } catch (e) {
        document.getElementById('liveDot').style.background = '#f85149';
      }
    }

    pollStatus();
    setInterval(pollStatus, 1000);
  </script>
</body>
</html>"""
        body = page.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        return


def start_web_server():
    port = int(os.environ.get("PORT", 10000))
    server = ThreadingHTTPServer(("0.0.0.0", port), StatusPageHandler)
    logger.info(f"Live status web server listening on 0.0.0.0:{port}")
    server.serve_forever()
# =========================================================


# ================= PERSISTENT HIGH-THROUGHPUT UPLOAD POOL =================
class PersistentUploadPool:
    def __init__(self, client: TelegramClient, connection_count: int = PARALLEL_WORKERS):
        self.client = client
        self.connection_count = connection_count
        self.senders: list[MTProtoSender] = []
        self._lock = asyncio.Lock()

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

    async def ensure_ready(self):
        async with self._lock:
            alive = [s for s in self.senders if s.is_connected()]
            missing = self.connection_count - len(alive)
            if missing > 0:
                new_senders = await asyncio.gather(
                    *(self._create_sender() for _ in range(missing)),
                    return_exceptions=True,
                )
                for s in new_senders:
                    if isinstance(s, MTProtoSender):
                        alive.append(s)
            self.senders = alive
            if not self.senders:
                raise ConnectionError("Could not initialize any MTProto upload senders")
            return self.senders

    async def reset(self):
        async with self._lock:
            for s in self.senders:
                try:
                    await s.disconnect()
                except Exception:
                    pass
            self.senders.clear()


upload_pool = PersistentUploadPool(telethon_client, connection_count=PARALLEL_WORKERS)


async def parallel_upload_file(
    client: TelegramClient,
    file_path: str,
    progress_callback=None,
    workers: int = PARALLEL_WORKERS,
):
    file_size = os.path.getsize(file_path)
    file_name = os.path.basename(file_path)

    if file_size < 5 * 1024 * 1024 or workers <= 1:
        return await client.upload_file(
            file_path,
            part_size_kb=CHUNK_SIZE_KB,
            progress_callback=progress_callback,
        )

    senders = await upload_pool.ensure_ready()
    part_size = CHUNK_SIZE_KB * 1024
    part_count = math.ceil(file_size / part_size)
    is_big = file_size > 10 * 1024 * 1024
    file_id = random.randint(-2**63, 2**63 - 1)

    queue = asyncio.Queue()
    for part_index in range(part_count):
        queue.put_nowait(part_index)

    uploaded_bytes = 0
    fd = os.open(file_path, os.O_RDONLY | getattr(os, "O_BINARY", 0))

    try:
        async def send_single_chunk(sender: MTProtoSender, part_index: int):
            nonlocal uploaded_bytes
            offset = part_index * part_size
            if hasattr(os, "pread"):
                chunk = os.pread(fd, part_size, offset)
            else:
                os.lseek(fd, offset, os.SEEK_SET)
                chunk = os.read(fd, part_size)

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
                    if not sender.is_connected():
                        await sender.connect(sender._connection)
                    await asyncio.sleep(1.0 * (attempt + 1))

            uploaded_bytes += len(chunk)
            if progress_callback:
                progress_callback(min(uploaded_bytes, file_size), file_size)

        async def worker(sender: MTProtoSender):
            pending = set()
            while True:
                while len(pending) < INFLIGHT_PER_WORKER:
                    try:
                        part_index = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    task = asyncio.create_task(send_single_chunk(sender, part_index))
                    pending.add(task)

                if not pending:
                    break

                done, pending = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    await task
                    queue.task_done()

        await asyncio.gather(*(worker(sender) for sender in senders))

        if is_big:
            return InputFileBig(id=file_id, parts=part_count, name=file_name)
        return InputFile(id=file_id, parts=part_count, name=file_name, md5_checksum="")
    except Exception:
        await upload_pool.reset()
        raise
    finally:
        os.close(fd)
# ================================================================


# ================= TELEGRAM MESSAGE HELPERS =================
async def safe_send(bot, chat_id: int, text: str, parse_mode: str = None, reply_markup=None):
    for attempt in range(4):
        try:
            msg = await bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=parse_mode,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
                read_timeout=25,
                write_timeout=25,
                connect_timeout=25,
            )
            if msg:
                update_chat_anchor(chat_id, msg.message_id)
            return msg
        except RetryAfter as ra:
            await asyncio.sleep(ra.retry_after + 1)
        except Exception as e:
            logger.warning(f"[Send retry {attempt + 1}/4] {e}")
            await asyncio.sleep(2)
    return None


async def safe_delete_by_id(bot, chat_id: int, message_id: int):
    if not chat_id or not message_id:
        return
    for attempt in range(3):
        try:
            await bot.delete_message(chat_id=chat_id, message_id=message_id)
            return
        except RetryAfter as ra:
            await asyncio.sleep(ra.retry_after + 1)
        except BadRequest:
            return
        except Exception:
            await asyncio.sleep(1)


async def safe_delete(msg):
    if msg is None:
        return
    await safe_delete_by_id(msg.get_bot(), msg.chat_id, msg.message_id)
# ================================================================


# ================= CHAT HISTORY AUTO-RECOVERY ENGINE =================
def normalize_url(url: str) -> str:
    return url.strip().rstrip(".,);]`")


async def recover_unfinished_from_chat(bot, chat_id: int, known_msg_id: int = 0) -> int:
    """
    Scans recent Telegram chat messages using Telethon get_messages(ids=...) to recover:
    1) Any interrupted '⬇️ 𝗗𝗼𝗪𝗡𝗟𝗢𝗔𝗗𝗶𝗡𝗚 :' or '⬆️ 𝗨𝗣𝗟𝗢𝗔𝗗𝗶𝗡𝗚 :' message -> deletes it and retries its URL.
    2) Any unfinished links from the user's original batch message(s) that do not yet have a
       '✅ 𝗗𝗼𝗡𝗘 𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚 :' message after them.
    """
    global bot_user_id
    async with recovery_lock:
        try:
            await resolve_channels()
            if bot_user_id is None:
                me = await telethon_client.get_me()
                bot_user_id = me.id

            anchors = _load_anchors()
            anchor_id = max(known_msg_id, anchors.get(str(chat_id), 0))
            if anchor_id <= 0:
                # Probe latest message ID by sending & immediately deleting a silent check if no anchor exists
                probe = await safe_send(bot, chat_id, "🔍 Checking for unfinished tasks...")
                if not probe:
                    return 0
                anchor_id = probe.message_id
                await safe_delete(probe)

            update_chat_anchor(chat_id, anchor_id)

            # Look slightly above anchor_id too in case messages arrived right before restart
            top_id = anchor_id + 15
            bottom_id = max(1, top_id - HISTORY_SCAN_DEPTH)
            id_list = list(range(bottom_id, top_id + 1))

            raw_msgs = await telethon_client.get_messages(chat_id, ids=id_list)
            valid_msgs = [m for m in raw_msgs if m is not None and getattr(m, "text", None)]
            valid_msgs.sort(key=lambda m: m.id)

            if not valid_msgs:
                return 0

            # Find the latest final summary message ("processed all links given by user" or multi-line final summary)
            # Only recover items that occurred AFTER the last completed batch summary!
            last_summary_idx = -1
            for i, m in enumerate(valid_msgs):
                txt = m.text or ""
                if m.sender_id == bot_user_id and "processed all links given by user" in txt.lower():
                    last_summary_idx = i

            recent_slice = valid_msgs[last_summary_idx + 1 :]
            if not recent_slice:
                return 0

            dangling_status_msgs = []
            done_msg_ids = []
            completed_url_map = {}   # norm_url -> (raw_url, filename)
            user_batch_urls = []     # Ordered URLs from user's message(s) after last summary
            dangling_urls = []       # URLs from dangling Downloading/Uploading messages

            for m in recent_slice:
                txt = m.text or ""
                is_bot = (m.sender_id == bot_user_id)

                if is_bot:
                    if "𝗗𝗼𝗪𝗡𝗟𝗢𝗔𝗗𝗶𝗡𝗚" in txt or "𝗨𝗣𝗟𝗢𝗔𝗗𝗶𝗡𝗚" in txt or "downloading " in txt.lower() or "uploading " in txt.lower():
                        dangling_status_msgs.append(m)
                        found = extract_urls(txt)
                        for u in found:
                            dangling_urls.append(u)

                    elif "𝗗𝗼𝗡𝗘 𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚" in txt or "done processing" in txt.lower():
                        done_msg_ids.append(m.id)
                        # Extract "url | filename" from the done message
                        for line in txt.splitlines():
                            if "|" in line and "http" in line:
                                parts = line.strip("` ").split("|", 1)
                                u_raw = normalize_url(parts[0])
                                fname = parts[1].strip("` ")
                                if u_raw.startswith("http"):
                                    completed_url_map[u_raw] = (u_raw, fname)
                else:
                    # User message containing links
                    found = extract_urls(txt)
                    if found:
                        for u in found:
                            if normalize_url(u) not in [normalize_url(x) for x in user_batch_urls]:
                                user_batch_urls.append(u)

            # Delete any dangling "Downloading..." or "Uploading..." messages left by crash
            for dm in dangling_status_msgs:
                logger.info(f"[Recovery] Deleting dangling status message ID {dm.id}")
                await safe_delete_by_id(bot, chat_id, dm.id)

            # Build ordered list of remaining URLs to process:
            # 1) Dangling interrupted URL(s) first (if not already marked Done)
            # 2) Remaining uncompleted URLs from the user's batch message(s) in exact order
            remaining_urls = []
            seen_norm = set(completed_url_map.keys())

            for u in dangling_urls + user_batch_urls:
                nu = normalize_url(u)
                if nu not in seen_norm:
                    seen_norm.add(nu)
                    remaining_urls.append(u)

            if not remaining_urls:
                # If all URLs were actually done before crash, just clean up old done messages & send final summary
                if done_msg_ids and completed_url_map:
                    for mid in done_msg_ids:
                        await safe_delete_by_id(bot, chat_id, mid)
                    formatted_list = "\n".join(
                        f"`{link} | {fname}`" for link, fname in completed_url_map.values()
                    )
                    await safe_send(
                        bot,
                        chat_id,
                        f"processed all links given by user\n\n{formatted_list}",
                        parse_mode="Markdown",
                    )
                return 0

            # Avoid re-queuing URLs already sitting inside BATCH_QUEUE
            already_queued_norms = set()
            if BATCH_QUEUE is not None:
                for q_item in list(BATCH_QUEUE._queue):
                    for qu in q_item[1]:
                        already_queued_norms.add(normalize_url(qu))

            final_to_recover = [
                u for u in remaining_urls if normalize_url(u) not in already_queued_norms
            ]
            if not final_to_recover:
                return 0

            existing_completed_pairs = list(completed_url_map.values())
            push_web_log(
                f"[AUTO-RECOVERY] Found {len(final_to_recover)} unfinished links in chat history (already done: {len(existing_completed_pairs)})."
            )
            await safe_send(
                bot,
                chat_id,
                f"🔄 **Recovered {len(final_to_recover)} unfinished links** from previous interrupted run (resuming with retry)...",
                parse_mode="Markdown",
            )
            await BATCH_QUEUE.put((chat_id, final_to_recover, done_msg_ids, existing_completed_pairs))
            return len(final_to_recover)

        except Exception as rec_err:
            logger.error(f"[Auto-Recovery Error] {rec_err}")
            return 0
# ================================================================


# ================= YT-DLP DOWNLOADER WITH RETRY =================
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


def _download_single_url_sync(url: str, item_dir: str, label: str):
    os.makedirs(item_dir, exist_ok=True)
    last_log_time = 0.0

    def dl_progress_hook(d: dict):
        nonlocal last_log_time
        status = d.get("status")
        if status == "downloading":
            downloaded = d.get("downloaded_bytes") or 0
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            speed = d.get("speed") or 0.0
            eta = d.get("eta") or 0.0

            if total > 0:
                pct = min(100.0, (downloaded / total) * 100.0)
            else:
                frag_idx = d.get("fragment_index") or 0
                frag_cnt = d.get("fragment_count") or 0
                pct = min(100.0, (frag_idx / frag_cnt) * 100.0) if frag_cnt > 0 else 0.0

            speed_mbps = speed / (1024 * 1024) if speed else 0.0
            STATUS_STATE["download_percent"] = pct
            STATUS_STATE["download_speed"] = f"{speed_mbps:.2f} MB/s"
            STATUS_STATE["download_eta"] = f"{eta:.1f}s"

            now = time.time()
            if now - last_log_time >= 5.0:
                last_log_time = now
                cur_mb = downloaded / (1024 * 1024)
                tot_mb = total / (1024 * 1024) if total > 0 else 0.0
                line = (
                    f"[DOWNLOADING 12x] {label} | {pct:.1f}% "
                    f"({cur_mb:.1f}/{tot_mb:.1f} MB) | Speed: {speed_mbps:.2f} MB/s | ETA: {eta:.1f}s"
                )
                logger.info(line)
                push_web_log(line)

        elif status == "finished":
            STATUS_STATE["download_percent"] = 100.0
            STATUS_STATE["download_eta"] = "Merging..."
            push_web_log(f"[DOWNLOAD MERGING] {label}")

    ydl_opts = {
        "format": "bestvideo[height<=1080]+bestaudio/best[height<=1080]/best[height<=720]/best",
        "merge_output_format": "mp4",
        "outtmpl": os.path.join(item_dir, "%(title).120s.%(ext)s"),
        "windowsfilenames": True,
        "impersonate": ImpersonateTarget("chrome"),
        "concurrent_fragment_downloads": 12,
        "buffersize": 1024 * 128,
        "continuedl": True,
        "nooverwrites": False,
        "retries": 15,
        "fragment_retries": 15,
        "socket_timeout": 20,
        "ignoreerrors": False,
        "progress_hooks": [dl_progress_hook],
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


async def download_with_retries(url: str, item_dir: str, label: str, max_attempts: int = 3):
    """Retries full yt-dlp download up to max_attempts times before giving up on a link."""
    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            if attempt > 1:
                push_web_log(f"[DOWNLOAD RETRY {attempt}/{max_attempts}] {label}")
                shutil.rmtree(item_dir, ignore_errors=True)
            return await asyncio.to_thread(_download_single_url_sync, url, item_dir, label)
        except Exception as err:
            last_err = err
            logger.warning(f"[Download attempt {attempt}/{max_attempts} failed] {url}: {err}")
            if attempt < max_attempts:
                await asyncio.sleep(3 * attempt)
    raise last_err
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
    if uploaded_msg is None or uploaded_msg.media is None:
        return

    for channel in FORWARD_CHANNELS:
        target = forward_entities.get(channel)
        if target is None:
            try:
                target = await telethon_client.get_entity(channel)
                forward_entities[channel] = target
            except Exception as e:
                logger.error(f"Forward failed to {channel}: {e}")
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
                msg = f"Copied without forward tag -> {channel}"
                logger.info(msg)
                push_web_log(msg)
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
            if cap.isOpened():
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
    name = os.path.basename(file_path)
    ext = os.path.splitext(file_path)[1].lower()
    file_size = os.path.getsize(file_path)

    for attempt in range(3):
        start_time = time.time()
        last_log_time = 0.0

        def log_upload_progress(current: int, total: int):
            nonlocal last_log_time
            now = time.time()
            elapsed = max(0.001, now - start_time)
            speed_mbps = (current / elapsed) / (1024 * 1024)
            pct = (current / total * 100.0) if total > 0 else 0.0
            eta = ((total - current) / (current / elapsed)) if current > 0 else 0.0

            STATUS_STATE["upload_percent"] = pct
            STATUS_STATE["upload_speed"] = f"{speed_mbps:.2f} MB/s"
            STATUS_STATE["upload_eta"] = f"{eta:.1f}s"

            if now - last_log_time < 5.0 and current < total:
                return
            last_log_time = now
            cur_mb = current / (1024 * 1024)
            tot_mb = total / (1024 * 1024)
            line = (
                f"[UPLOADING {PARALLEL_WORKERS}x] {name} | {pct:.1f}% "
                f"({cur_mb:.1f}/{tot_mb:.1f} MB) | Speed: {speed_mbps:.2f} MB/s | ETA: {eta:.1f}s"
            )
            logger.info(line)
            push_web_log(line)

        try:
            start_msg = f"[UPLOAD START] {name} ({file_size / (1024 * 1024):.2f} MB)"
            logger.info(start_msg)
            push_web_log(start_msg)

            if ext in IMAGE_EXTS:
                if HAS_PIL:
                    async with cpu_semaphore:
                        jpeg_buf = await asyncio.wait_for(
                            asyncio.to_thread(sanitize_image_to_jpeg_bytes, file_path),
                            timeout=15.0,
                        )
                    uploaded_file = await asyncio.wait_for(
                        telethon_client.upload_file(
                            jpeg_buf,
                            part_size_kb=CHUNK_SIZE_KB,
                            progress_callback=log_upload_progress,
                        ),
                        timeout=120.0,
                    )
                else:
                    uploaded_file = await asyncio.wait_for(
                        telethon_client.upload_file(
                            file_path,
                            part_size_kb=CHUNK_SIZE_KB,
                            progress_callback=log_upload_progress,
                        ),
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
                            telethon_client,
                            file_path,
                            progress_callback=log_upload_progress,
                            workers=PARALLEL_WORKERS,
                        ),
                        telethon_client.upload_file(thumb_buf),
                    ),
                    timeout=UPLOAD_TIMEOUT,
                )
            else:
                uploaded_file = await asyncio.wait_for(
                    parallel_upload_file(
                        telethon_client,
                        file_path,
                        progress_callback=log_upload_progress,
                        workers=PARALLEL_WORKERS,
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
            done_msg = f"[UPLOAD COMPLETE] {name} ({width}x{height}, {duration}s)"
            logger.info(done_msg)
            push_web_log(done_msg)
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
            await asyncio.sleep(2)
        except Exception as err:
            logger.error(f"[Upload error] {name}: {err}")
            return None
    return None
# ================================================================


# ================= STRICT 1-BY-1 SEQUENTIAL BATCH PROCESSOR =================
async def process_single_batch(
    bot,
    chat_id: int,
    urls: list[str],
    existing_done_msg_ids: list[int] = None,
    existing_completed_pairs: list[tuple] = None,
):
    """Processes every link in a batch strictly one-by-one: Download -> Upload -> Copy -> Delete -> Next."""
    await resolve_channels()

    total = len(urls)
    STATUS_STATE["status"] = "Running (Sequential 1-by-1)"
    STATUS_STATE["total"] = total
    STATUS_STATE["completed"] = 0
    push_web_log(f"Started sequential batch of {total} links (cryptg={HAS_CRYPTG}, workers={PARALLEL_WORKERS})")

    if not existing_completed_pairs:
        await safe_send(bot, chat_id, f"{total} links found")

    done_msg_ids = list(existing_done_msg_ids or [])
    completed_items = list(existing_completed_pairs or [])

    for idx, url in enumerate(urls, start=1):
        item_dir = os.path.join(DOWNLOAD_DIR, f"item_{int(time.time())}_{idx}")
        probed_name = await asyncio.to_thread(_probe_filename_sync, url)

        # ---- STEP 1: DOWNLOAD CURRENT LINK (WITH RETRIES) ----
        STATUS_STATE["downloading"] = f"[{idx}/{total}] {probed_name}"
        STATUS_STATE["download_percent"] = 0.0
        STATUS_STATE["download_speed"] = "0.00 MB/s"
        STATUS_STATE["download_eta"] = "Starting..."
        STATUS_STATE["uploading"] = "Waiting for download..."
        STATUS_STATE["upload_percent"] = 0.0
        STATUS_STATE["upload_speed"] = "0.00 MB/s"
        STATUS_STATE["upload_eta"] = "Waiting..."

        push_web_log(f"[DOWNLOADING {idx}/{total}] {url} | {probed_name}")

        dl_msg = await safe_send(
            bot, chat_id, f"⬇️ 𝗗𝗼𝗪𝗡𝗟𝗢𝗔𝗗𝗶𝗡𝗚 :\n\n`{url} | {probed_name}`"
        )

        try:
            file_path, filename = await download_with_retries(
                url, item_dir, probed_name, max_attempts=3
            )
            STATUS_STATE["download_percent"] = 100.0
            STATUS_STATE["download_speed"] = "0.00 MB/s"
            STATUS_STATE["download_eta"] = "Done"
            push_web_log(f"[DOWNLOAD DONE {idx}/{total}] {filename}")
            await safe_delete(dl_msg)

        except Exception as dl_err:
            logger.error(f"Download failed for {url}: {dl_err}")
            push_web_log(f"[DOWNLOAD FAILED] {url}: {dl_err}")
            await safe_delete(dl_msg)
            shutil.rmtree(item_dir, ignore_errors=True)
            fail_msg = await safe_send(
                bot, chat_id, f"✅ 𝗗𝗼𝗡𝗘 𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚 :\n\n`{url} | FAILED ({dl_err})`"
            )
            if fail_msg:
                done_msg_ids.append(fail_msg.message_id)
            continue

        # ---- STEP 2: UPLOAD & COPY CURRENT LINK ----
        STATUS_STATE["downloading"] = "Idle (Uploading current file)"
        STATUS_STATE["uploading"] = f"[{idx}/{total}] {filename}"
        STATUS_STATE["upload_percent"] = 0.0
        STATUS_STATE["upload_speed"] = "0.00 MB/s"
        STATUS_STATE["upload_eta"] = "Starting..."

        ul_msg = await safe_send(
            bot, chat_id, f"⬆️ 𝗨𝗣𝗟𝗢𝗔𝗗𝗶𝗡𝗚 :\n\n`{url} | {filename}`"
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
                        STATUS_STATE["completed"] += 1
                        break
                    except FloodWaitError as fw:
                        await asyncio.sleep(fw.seconds + 5)
                    except (asyncio.TimeoutError, TimeoutError):
                        if attempt == 2:
                            raise
                        await asyncio.sleep(3)

            # Delete local file & folder immediately after uploading + copying
            if os.path.exists(file_path):
                os.remove(file_path)
            shutil.rmtree(item_dir, ignore_errors=True)

            await safe_delete(ul_msg)
            done_msg = await safe_send(
                bot, chat_id, f"✅ 𝗗𝗼𝗡𝗘 𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚 :\n\n`{url} | {filename}`"
            )
            if done_msg:
                done_msg_ids.append(done_msg.message_id)

            if idx < total:
                await asyncio.sleep(SINGLE_FILE_DELAY)

        except Exception as ul_err:
            logger.error(f"Upload failed for {filename}: {ul_err}")
            push_web_log(f"[UPLOAD FAILED] {filename}: {ul_err}")
            if os.path.exists(file_path):
                os.remove(file_path)
            shutil.rmtree(item_dir, ignore_errors=True)
            await safe_delete(ul_msg)
            done_msg = await safe_send(
                bot, chat_id, f"✅ 𝗗𝗼𝗡𝗘 𝗣𝗥𝗼𝗖𝗘𝗦𝗦𝗶𝗡𝗚 :\n\n`{url} | FAILED`"
            )
            if done_msg:
                done_msg_ids.append(done_msg.message_id)

    # Delete all "done processing" messages in current batch run (including pre-restart ones)
    for mid in done_msg_ids:
        await safe_delete_by_id(bot, chat_id, mid)

    # Final summary message for this batch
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

    push_web_log(f"Finished batch ({len(completed_items)}/{total} succeeded).")


async def queue_consumer_loop(bot):
    """
    Background loop that pulls stacked user messages one by one in strict FIFO order.
    Before entering hold/idle state when queue empties, re-checks chat history for any
    unprocessed/interrupted messages so nothing is ever left behind.
    """
    global is_worker_busy
    while True:
        chat_id, urls, existing_done_ids, existing_completed = await BATCH_QUEUE.get()
        is_worker_busy = True
        try:
            await process_single_batch(
                bot,
                chat_id,
                urls,
                existing_done_msg_ids=existing_done_ids,
                existing_completed_pairs=existing_completed,
            )
        except Exception as fatal_err:
            logger.error(f"Batch fatal error: {fatal_err}")
            push_web_log(f"Batch error: {fatal_err}")
            await safe_send(bot, chat_id, f"❌ Error: {fatal_err}")
        finally:
            is_worker_busy = False
            BATCH_QUEUE.task_done()

            # Before going to hold/idle state, check if any unfinished message exists in chat
            if BATCH_QUEUE.empty():
                recovered = await recover_unfinished_from_chat(bot, chat_id)
                if recovered == 0 and BATCH_QUEUE.empty():
                    STATUS_STATE["status"] = "Idle (Hold) — Ready for links"
                    STATUS_STATE["downloading"] = "None"
                    STATUS_STATE["uploading"] = "None"
                    STATUS_STATE["upload_percent"] = 100.0
                    STATUS_STATE["upload_speed"] = "0.00 MB/s"
                    STATUS_STATE["upload_eta"] = "Done"
# ================================================================


# ================= BOT HANDLERS =================
def extract_urls(text: str) -> list[str]:
    if not text:
        return []
    urls = [u.rstrip(".,);]`") for u in URL_REGEX.findall(text)]
    return list(dict.fromkeys(urls))


async def enqueue_urls_from_user(update: Update, context: ContextTypes.DEFAULT_TYPE, urls: list[str]):
    chat_id = update.effective_chat.id
    if update.message:
        update_chat_anchor(chat_id, update.message.message_id)

    waiting_ahead = BATCH_QUEUE.qsize() + (1 if is_worker_busy else 0)
    await BATCH_QUEUE.put((chat_id, urls, [], []))
    push_web_log(f"Queued new message with {len(urls)} links (batches ahead: {waiting_ahead})")

    if waiting_ahead > 0:
        await safe_send(
            context.bot,
            chat_id,
            f"📥 Added {len(urls)} links to stack (Batch #{waiting_ahead + 1} in queue — will start automatically after current batch finishes).",
            parse_mode="Markdown",
        )


async def handle_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await update.message.reply_text(
            f"Unauthorized user.\nYour Telegram ID is: `{user_id}`",
            parse_mode="Markdown",
        )
        return

    chat_id = update.effective_chat.id
    update_chat_anchor(chat_id, update.message.message_id)

    await update.message.reply_text(
        "Paste your links directly here (one per line or space-separated), or send a `list.txt` file.\n\n"
        "• Downloads & uploads strictly 1 link at a time for maximum speed.\n"
        "• Auto-recovers interrupted downloads on Render restart or `/recover`.",
        parse_mode="Markdown",
        reply_markup=MAIN_KEYBOARD,
    )
    if not is_worker_busy and BATCH_QUEUE.empty():
        asyncio.create_task(recover_unfinished_from_chat(context.bot, chat_id, update.message.message_id))


async def handle_recover_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        return

    chat_id = update.effective_chat.id
    update_chat_anchor(chat_id, update.message.message_id)
    count = await recover_unfinished_from_chat(context.bot, chat_id, update.message.message_id)
    if count == 0:
        await safe_send(context.bot, chat_id, "✅ No unfinished downloads found in recent chat history.")


async def handle_text_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await update.message.reply_text(
            f"Unauthorized user.\nYour Telegram ID is: `{user_id}`",
            parse_mode="Markdown",
        )
        return

    chat_id = update.effective_chat.id
    update_chat_anchor(chat_id, update.message.message_id)

    text = update.message.text or ""
    if text.strip() == HELP_BTN_TEXT:
        await handle_start(update, context)
        return
    if text.strip() == RECOVER_BTN_TEXT:
        await handle_recover_command(update, context)
        return

    urls = extract_urls(text)
    if not urls:
        await update.message.reply_text("No valid links found. Paste one or more URLs.")
        return

    await enqueue_urls_from_user(update, context, urls)


async def handle_document_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        return

    chat_id = update.effective_chat.id
    update_chat_anchor(chat_id, update.message.message_id)

    doc = update.message.document
    if not doc or not (doc.file_name or "").lower().endswith(".txt"):
        await update.message.reply_text("Please send a `.txt` file containing links or paste them directly.")
        return

    tg_file = await doc.get_file()
    data = await tg_file.download_as_bytearray()
    urls = extract_urls(data.decode("utf-8", errors="ignore"))
    if not urls:
        await update.message.reply_text("No valid links found inside the `.txt` file.")
        return

    await enqueue_urls_from_user(update, context, urls)


async def post_init(application):
    global BATCH_QUEUE, worker_task
    BATCH_QUEUE = asyncio.Queue()
    await resolve_channels()
    await upload_pool.ensure_ready()
    worker_task = asyncio.create_task(queue_consumer_loop(application.bot))

    msg = (
        f"Connected to Telegram ({MAIN_CHANNEL} + {len(forward_entities)} channels) | "
        f"Sequential Queue + Auto-Recovery Ready | Workers: {PARALLEL_WORKERS}x | cryptg: {HAS_CRYPTG}"
    )
    logger.info(msg)
    push_web_log(msg)

    # Immediately scan allowed user chats on startup for any interrupted downloads before entering idle/hold
    for uid in ALLOWED_USER_IDS:
        asyncio.create_task(recover_unfinished_from_chat(application.bot, uid))


async def post_shutdown(application):
    if worker_task:
        worker_task.cancel()
    await upload_pool.reset()
    if telethon_client.is_connected():
        await telethon_client.disconnect()


def main():
    threading.Thread(target=start_web_server, daemon=True).start()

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
    app.add_handler(CommandHandler("recover", handle_recover_command))
    app.add_handler(MessageHandler(filters.Document.ALL, handle_document_message))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_message))
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
