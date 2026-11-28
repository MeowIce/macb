import os
import sys
import tempfile

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

TEST_DIR = tempfile.mkdtemp(prefix="macb-tests-")
os.environ.setdefault("BOT_TOKEN", "test-token")
os.environ.setdefault("TARGET_GUILD_ID", "1")
os.environ.setdefault("LOG_CHANNEL_ID", "2")
os.environ.setdefault("DB_PATH", os.path.join(TEST_DIR, "chatlog.db"))
os.environ.setdefault("BOT_LANG", "en")
os.environ.setdefault("REPORT_TASK_SCHED", "hourly")

import config  # noqa: E402


class FakeQueue:
    def __init__(self):
        self.items = []

    def qsize(self):
        return len(self.items)


class FakeWatchdog:
    def __init__(self):
        self.lastHeartbeats = {}

    def feedHeartbeat(self, name):
        self.lastHeartbeats[name] = 0.0


class FakeDatabaseManager:
    def __init__(self):
        self.enqueued = []
        self.deleted = []
        self.saved = []
        self.stamp = 0.0
        self.dbQueue = FakeQueue()
        self.retryQueue = FakeQueue()

    def nextStamp(self):
        self.stamp += 0.001
        return self.stamp

    async def enqueueAction(self, actionType, actionData):
        self.enqueued.append((actionType, actionData))
        if actionType == "bulkDelete":
            self.deleted.extend(actionData)
        if actionType in ("bulkSave", "save"):
            self.saved.append(actionData)
        return True

    def getMessagesBulk(self, ids):
        return {}

    def getMessage(self, messageId):
        return None

    def getChannelRowsAfter(self, channelId, afterId, limit=500):
        return []

    def getStartupMetadata(self):
        return None, {}

    def getOldestMessageDate(self):
        return None

    def getTotalMessageCount(self):
        return 0


class FakeLogDispatcher:
    def __init__(self):
        self.payloads = []
        self.logQueue = FakeQueue()

    async def enqueueLogAction(self, payload):
        self.payloads.append(payload)
        return True


class FakeBot:
    def __init__(self):
        self.databaseManager = FakeDatabaseManager()
        self.logDispatcher = FakeLogDispatcher()
        self.watchdog = FakeWatchdog()
        self.totalCachedMessages = 0
        self.globalOldestDate = None
        self.currentBootScanned = 0
        self.totalNewMessages = 0
        self.totalEditedMessages = 0
        self.totalDeletedMessages = 0
        self.hourlyNewMessages = 0
        self.hourlyEditedMessages = 0
        self.hourlyDeletedMessages = 0
        self.scanComplete = False
        self.isScanning = True
        self.totalScanTimeStr = ""
        self.lastReportedPresenceText = None
        self.bootTime = None
        self.metricsTask = None
        self.periodicTask = None
        self.presenceTask = None
        self.initRetryTask = None
        self.presences = []

    async def updateBotPresence(self, count=None, isSyncing=False):
        self.presences.append((count, isSyncing))


@pytest.fixture()
def fakeBot():
    return FakeBot()


@pytest.fixture()
def tempDb(monkeypatch, tmp_path):
    dbFile = tmp_path / "chatlog.db"
    monkeypatch.setattr(config, "dbPath", str(dbFile))
    yield str(dbFile)
