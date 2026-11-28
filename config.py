import os
import sys
from dotenv import load_dotenv

if sys.platform == "win32":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

baseDir = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(baseDir, ".env"))


def readInt(name, default, minimum=1):
    rawValue = os.getenv(name)
    if rawValue is None or not rawValue.strip():
        return default
    try:
        value = int(rawValue.strip())
    except ValueError:
        sys.exit(f"Invalid value for {name}: {rawValue!r} (expected an integer)")
    if value < minimum:
        sys.exit(f"Invalid value for {name}: {value} (minimum {minimum})")
    return value


def readChoice(name, default, allowed):
    value = (os.getenv(name) or "").strip().lower() or default
    if value not in allowed:
        sys.exit(f"Invalid value for {name}: {value!r} (expected one of {', '.join(allowed)})")
    return value


def resolvePath(rawValue, defaultName):
    value = (rawValue or "").strip() or defaultName
    if not os.path.isabs(value):
        value = os.path.join(baseDir, value)
    return value


botToken = os.getenv("BOT_TOKEN")
if not botToken or botToken.strip() == "YOUR_DISCORD_BOT_TOKEN":
    sys.exit("BOT_TOKEN missing in .env (copy .env.example to .env and fill it in)")

targetGuildId = readInt("TARGET_GUILD_ID", 0)
if not targetGuildId:
    sys.exit("TARGET_GUILD_ID missing in .env (copy .env.example to .env and fill it in)")
logChannelId = readInt("LOG_CHANNEL_ID", 0)
if not logChannelId:
    sys.exit("LOG_CHANNEL_ID missing in .env (copy .env.example to .env and fill it in)")

dbPath = resolvePath(os.getenv("DB_PATH"), "chatlog.db")
cacheDir = resolvePath(os.getenv("CACHE_DIR"), "mediacache")
os.makedirs(cacheDir, exist_ok=True)
dbDir = os.path.dirname(dbPath)
if dbDir:
    os.makedirs(dbDir, exist_ok=True)

botLang = readChoice("BOT_LANG", "vi", ("vi", "en"))
reportTaskSched = readChoice("REPORT_TASK_SCHED", "hourly", ("hourly", "daily"))
alsoSendToLogChannel = (os.getenv("ALSO_SEND_TO_LOG_CHANNEL") or "True").strip().lower() in ("true", "1", "yes")

maxDbQueueSize = readInt("MAX_DB_QUEUE_SIZE", 10000)
maxLogQueueSize = readInt("MAX_LOG_QUEUE_SIZE", 5000)
logConsumerWorkersCount = readInt("LOG_CONSUMER_WORKERS_COUNT", 3)
maxParallelDownloads = readInt("MAX_PARALLEL_DOWNLOADS", 16)
maxParallelScans = readInt("MAX_PARALLEL_SCANS", 40)
maxPayloadBytesLimit = readInt("MAX_PAYLOAD_BYTES_LIMIT", 7800000)
scanChunkSize = readInt("SCAN_CHUNK_SIZE", 1000)
maxMessagesPerChannelScan = readInt("MAX_MESSAGES_PER_CHANNEL_SCAN", 20000)
archivedThreadScanDays = readInt("ARCHIVED_THREAD_SCAN_DAYS", 30)
