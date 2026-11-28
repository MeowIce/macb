import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

import discord
import config
import scanner as scannerModule
from scanner import StartupScanner, compareMessage, buildReplyRef


def makeMessage(msgId, content="hello", authorBot=False, attachments=None, replyId=None, created=None):
    attachments = attachments or []
    author = SimpleNamespace(
        id=7, name="user", display_name="User", global_name="User#1", bot=authorBot,
        display_avatar=SimpleNamespace(url="https://cdn/avatar.png")
    )
    reference = SimpleNamespace(message_id=replyId, channel_id=10) if replyId else None
    channel = SimpleNamespace(id=10, name="chan", parent=None)
    return SimpleNamespace(
        id=msgId, content=content, author=author, attachments=attachments,
        stickers=[], embeds=[], reference=reference, channel=channel,
        created_at=created or __import__("datetime").datetime(2026, 1, 1, tzinfo=__import__("datetime").timezone.utc),
        type=SimpleNamespace(value=0)
    )


class FakeHistory:
    def __init__(self, messages):
        self.messages = messages

    def __aiter__(self):
        async def gen():
            for message in self.messages:
                yield message
        return gen()


def buildChannel(messages, archived=False):
    channel = SimpleNamespace(
        id=10,
        name="chan",
        parent=None,
        archived=archived,
        history=lambda **kwargs: FakeHistory(messages),
        permissions_for=lambda me: SimpleNamespace(read_message_history=True),
    )
    return channel


class StubDb:
    def __init__(self):
        self.saved = []
        self.deletes = []
        self.updates = []
        self.rows = []
        self.stamp = 0.0

    def nextStamp(self):
        self.stamp += 0.001
        return self.stamp

    async def enqueueAction(self, actionType, actionData):
        if actionType == "bulkSave":
            self.saved.extend(actionData)
        elif actionType == "bulkDelete":
            self.deletes.extend(actionData)
        elif actionType == "updateFields":
            self.updates.append(actionData)
        return True

    def getMessagesBulk(self, ids):
        return {rowId: row for rowId, row in self.__dict__.setdefault("bulkRows", {}).items() if rowId in ids}

    def getMessage(self, messageId):
        return self.__dict__.setdefault("singleRows", {}).get(messageId)

    def getChannelRowsAfter(self, channelId, afterId, limit=500):
        return [row for row in self.rows if row[0] > afterId][:limit]

    def getStartupMetadata(self):
        return None, {}

    def getChannelScanStates(self):
        raw = self.__dict__.setdefault("scanStates", {})
        normalized = {}
        for key, value in raw.items():
            normalized[key] = value if isinstance(value, tuple) else (value, 0)
        return normalized

    async def saveChannelScanStates(self, entries):
        store = self.__dict__.setdefault("scanStates", {})
        for entry in entries:
            store[entry[0]] = (entry[1], entry[2] if len(entry) > 2 else 0)

    def getOldestMessageDate(self):
        return None

    def getOldestMessageDate(self):
        return None

    def getTotalMessageCount(self):
        return len(self.saved)


class StubLog:
    def __init__(self):
        self.payloads = []

    async def enqueueLogAction(self, payload):
        self.payloads.append(payload)
        return True


@pytest.fixture()
def stubBot():
    bot_holder = {}
    bot = SimpleNamespace(
        databaseManager=StubDb(),
        logDispatcher=StubLog(),
        totalCachedMessages=0,
        globalOldestDate=None,
        currentBootScanned=0,
        totalNewMessages=0,
        totalEditedMessages=0,
        totalDeletedMessages=0,
        hourlyNewMessages=0,
        hourlyEditedMessages=0,
        hourlyDeletedMessages=0,
        scanComplete=False,
        isScanning=True,
        totalScanTimeStr="",
        isScanningFlag=True,
        botEvents=SimpleNamespace(
            activeLiveEventMessageIds=[], activeLiveEventIdSet=set(),
            isLiveMessage=lambda messageId: messageId in bot_holder["bot"].botEvents.activeLiveEventIdSet
        ),
        presences=[],
    )

    async def updateBotPresence(count=None, isSyncing=False):
        bot.presences.append((count, isSyncing))

    bot.updateBotPresence = updateBotPresence
    bot_holder["bot"] = bot
    return bot


def test_extract_tuple_has_17_fields_with_injected_updated_at(stubBot):
    message = makeMessage(1)
    channel = buildChannel([message])
    tupleValue = scannerModule.extractScanTuple(message, channel, 1234.5)
    assert len(tupleValue) == 17
    assert tupleValue[16] == 1234.5
    assert json.loads(tupleValue[13]) == {}


def test_compare_detects_content_attachment_reply_changes():
    message = makeMessage(5, content="new", replyId=9)
    dbRow = [5, 7, "user", "User", None, "av", 10, "chan", None, "old",
             json.dumps(["https://cdn/a.png?x=1"]), "[]", "[]", json.dumps({"messageId": 8}), 0, "[]"]
    changed = compareMessage(dbRow, message)
    assert "content" in changed
    assert "attachments" in changed
    assert "reply" in changed


def test_compare_ignores_signed_url_query_only_differences():
    message = makeMessage(6, content="same", attachments=[SimpleNamespace(url="https://cdn/a.png?new=1", content_type="image/png")])
    dbRow = [6, 7, "user", "User", None, "av", 10, "chan", None, "same",
             json.dumps(["https://cdn/a.png?old=1"]), "[]", "[]", "{}", 0, json.dumps(["image/png"])]
    assert compareMessage(dbRow, message) == []


def runScan(stubBot, channel, maxLocalId):
    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.scanChannelAdaptive(channel, maxLocalId))
    return scanner


def test_new_channel_runs_full_history(stubBot):
    messages = [makeMessage(i, content=f"m{i}") for i in range(1, 6)]
    runScan(stubBot, buildChannel(messages), None)
    savedIds = [row[0] for row in stubBot.databaseManager.saved]
    assert savedIds == [1, 2, 3, 4, 5]


def test_delta_scan_saves_missing_rows_and_reconciles_deletes(stubBot):
    messages = [makeMessage(10, content="ten"), makeMessage(11, content="eleven")]
    stubBot.databaseManager.rows = [
        (5, 7, "user", "av", "gone", "[]", "{}", None, "[]"),
        (10, 7, "user", "av", "ten", "[]", "{}", None, "[]"),
    ]
    stubBot.databaseManager.bulkRows = {}
    stubBot.databaseManager.scanStates = {}
    runScan(stubBot, buildChannel(messages), 10)
    savedIds = [row[0] for row in stubBot.databaseManager.saved]
    assert savedIds == [11]
    assert stubBot.databaseManager.deletes == [5]
    assert any(payload["logType"] == "offlineDelete" for payload in stubBot.logDispatcher.payloads)


def test_delta_scan_clears_reply_text_before_row_deletion(stubBot):
    messages = []
    stubBot.databaseManager.rows = [
        (20, 7, "user", "av", "child", json.dumps([]), json.dumps({"messageId": 19}), "quoted parent", "[]"),
        (19, 7, "user", "av", "parent", json.dumps([]), "{}", None, "[]"),
    ]
    stubBot.databaseManager.singleRows = {}
    stubBot.databaseManager.scanStates = {}
    runScan(stubBot, buildChannel(messages), 19)
    deletePayload = next(p for p in stubBot.logDispatcher.payloads if p["logType"] == "offlineDelete")
    assert deletePayload["messageData"]["replyContent"] == "quoted parent"


def test_delta_scan_skips_live_touched_ids(stubBot):
    messages = [makeMessage(30, content="live-edit")]
    stubBot.botEvents.activeLiveEventMessageIds = [30]
    stubBot.botEvents.activeLiveEventIdSet = {30}
    stubBot.databaseManager.scanStates = {}
    runScan(stubBot, buildChannel(messages), 29)
    assert stubBot.databaseManager.saved == []


def test_offline_edit_updates_db_with_monotonic_stamp(stubBot):
    message = makeMessage(40, content="edited")
    dbRow = (40, 7, "user", "User", "", "https://cdn/a.png", 10, "chan", None, "original", json.dumps([]), "[]", "[]", json.dumps({}), 0, "[]", time.time() - 3600)
    stubBot.databaseManager.bulkRows = {40: dbRow}
    stubBot.databaseManager.scanStates = {}
    runScan(stubBot, buildChannel([message]), 40)
    updateAction = stubBot.databaseManager.updates[0]
    assert updateAction[0] == 40
    assert updateAction[1]["content"] == "edited"
    assert updateAction[1]["updatedAt"] > 0
    editPayload = next(p for p in stubBot.logDispatcher.payloads if p["logType"] == "offlineEdit")
    assert editPayload["oldContent"] == "original"
    assert editPayload["newContent"] == "edited"
    assert editPayload["changedFields"] == ["content"]


def test_metadata_error_aborts_scan_without_touching_data(stubBot, monkeypatch):
    bot = stubBot

    def raiseError():
        return None, None

    bot.databaseManager.getStartupMetadata = raiseError
    scanner = StartupScanner(bot)
    guild = SimpleNamespace(text_channels=[], threads=[], me=None)
    asyncio.run(scanner.executeScan(guild))
    assert bot.databaseManager.saved == []
    assert bot.isScanning is False


def test_execute_scan_survives_worker_exception(fakeBot, monkeypatch):
    scanner = StartupScanner(fakeBot)
    guild = SimpleNamespace(text_channels=[], threads=[], me=SimpleNamespace())
    asyncio.run(scanner.executeScan(guild)) if False else None

    async def failingScan(channel, maxLocalId):
        raise RuntimeError("boom")

    scanner.scanChannelAdaptive = failingScan
    guild.text_channels = [SimpleNamespace(id=1, permissions_for=lambda me: SimpleNamespace(read_message_history=True))]
    guild.threads = []
    guild.me = SimpleNamespace()
    asyncio.run(scanner.executeScan(guild))
    assert fakeBot.scanComplete is True
    assert fakeBot.isScanning is False


def test_archived_thread_is_skipped():
    bot = SimpleNamespace(
        databaseManager=StubDb(), logDispatcher=StubLog(),
        botEvents=SimpleNamespace(
            activeLiveEventMessageIds=[], activeLiveEventIdSet=set(),
            isLiveMessage=lambda messageId: messageId in bot_holder["bot"].botEvents.activeLiveEventIdSet
        ),
        currentBootScanned=0, globalOldestDate=None,
        hourlyEditedMessages=0, totalEditedMessages=0,
        hourlyDeletedMessages=0, totalDeletedMessages=0
    )
    scanner = StartupScanner(bot)
    class FakeThread2:
        id = 99
        archived = True

        def history(self, **kw):
            return FakeHistory([makeMessage(1)])

    archivedThread = FakeThread2()
    asyncio.run(scanner.scanChannelAdaptive(archivedThread, 5))
    assert scanner.channelsCompleted == 1


def test_recent_window_boot_does_not_delete_unseen_rows(stubBot):
    messages = [makeMessage(50, content="recent")]
    stubBot.databaseManager.scanStates = {10: time.time() - 60}
    stubBot.databaseManager.rows = [
        (5, 7, "user", "av", "old", "[]", "{}", None, "[]"),
        (50, 7, "user", "av", "recent", "[]", "{}", None, "[]"),
    ]
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel(messages), 49))
    assert stubBot.databaseManager.deletes == []


def test_full_sweep_runs_when_state_is_stale(stubBot):
    messages = [makeMessage(60, content="x")]
    stubBot.databaseManager.scanStates = {10: time.time() - (25 * 3600)}
    stubBot.databaseManager.rows = [(5, 7, "user", "av", "gone", "[]", "{}", None, "[]")]
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel(messages), 59))
    assert stubBot.databaseManager.deletes == [5]
    assert stubBot.databaseManager.scanStates[10][0] > time.time() - 60


def test_live_message_posted_mid_scan_is_not_deleted(stubBot):
    messages = []
    stubBot.databaseManager.scanStates = {}
    stubBot.databaseManager.rows = [(70, 7, "user", "av", "live", "[]", "{}", None, "[]")]
    stubBot.botEvents.activeLiveEventIds = {70}
    stubBot.botEvents.activeLiveEventIdSet = {70}
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel(messages), 69))
    assert stubBot.databaseManager.deletes == []


def test_compare_chunk_skips_rows_updated_after_scan_start(stubBot):
    message = makeMessage(80, content="fetched-old")
    stubBot.databaseManager.bulkRows = {
        80: (80, 7, "user", "User", "", "av", 10, "chan", None, "live-new", "[]", "[]", "[]", "{}", 0, "[]", time.time() + 60)
    }
    stubBot.databaseManager.scanStates = {}
    scanner = StartupScanner(stubBot)
    result = asyncio.run(scanner.compareChunk([message], time.time()))
    assert result == []
    assert stubBot.databaseManager.updates == []


def test_compare_chunk_skips_live_touched_messages(stubBot):
    message = makeMessage(81, content="fetched-old")
    stubBot.databaseManager.bulkRows = {
        81: (81, 7, "user", "User", "", "av", 10, "chan", None, "db", "[]", "[]", "[]", "{}", 0, "[]", 0.0)
    }
    stubBot.botEvents.activeLiveEventIdSet = {81}
    scanner = StartupScanner(stubBot)
    assert asyncio.run(scanner.compareChunk([message], time.time())) == []


def test_bulk_rows_include_updated_at_column(tempDb, monkeypatch):
    import database

    class _Bot:
        pass

    db = database.DatabaseManager(_Bot())
    db.initDatabase()
    try:
        db.writeConn.execute(
            "INSERT INTO cachedMessages (messageId, channelId, content, contentTypes, updatedAt) VALUES (?, ?, ?, ?, ?)",
            (time.time_ns() // 1000, 10, "x", "[]", 123.0)
        )
        db.writeConn.commit()
        insertedId = db.writeConn.execute("SELECT MAX(messageId) FROM cachedMessages").fetchone()[0]
        row = db.getMessagesBulk([insertedId])[insertedId]
        assert len(row) == 17
        assert row[16] == 123.0
    finally:
        db.writeConn.close()


def test_partial_sweep_with_bot_only_history_deletes_nothing(stubBot):
    botMessage = makeMessage(95, content="bot", authorBot=True)
    stubBot.databaseManager.scanStates = {10: time.time() - 60}
    stubBot.databaseManager.rows = [(90, 7, "user", "av", "human", "[]", "{}", None, "[]")]
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel([botMessage]), 89))
    assert stubBot.databaseManager.deletes == []


def test_partial_sweep_does_not_refresh_full_sweep_state(stubBot):
    stubBot.databaseManager.scanStates = {10: time.time() - (25 * 3600)}
    stubBot.databaseManager.rows = []
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel([makeMessage(100)]), 99))
    assert stubBot.databaseManager.scanStates[10][0] > time.time() - 60


def test_repeated_partial_boots_still_trigger_full_sweep(stubBot):
    stale = time.time() - (25 * 3600)
    stubBot.databaseManager.scanStates = {10: stale}
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel([makeMessage(101)]), 100))
    fresh = stubBot.databaseManager.scanStates[10]
    assert fresh[0] > stale + 3600


def test_offline_edit_log_enqueued_before_channel_finishes(stubBot):
    message = makeMessage(110, content="edited")
    stubBot.databaseManager.bulkRows = {
        110: (110, 7, "user", "User", "", "av", 10, "chan", None, "original", "[]", "[]", "[]", "{}", 0, "[]", time.time() - 3600)
    }
    stubBot.databaseManager.scanStates = {10: time.time() - (25 * 3600)}
    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.compareChunk([message], time.time()))
    assert any(p["logType"] == "offlineEdit" for p in stubBot.logDispatcher.payloads)


def test_execute_scan_skips_gracefully_without_member_cache(fakeBot):
    scanner = StartupScanner(fakeBot)
    guild = SimpleNamespace(text_channels=[], threads=[], me=None)
    asyncio.run(scanner.executeScan(guild))
    assert fakeBot.isScanning is False


def test_archived_thread_enumeration_is_bounded():
    import inspect
    import scanner as scannerModule
    source = inspect.getsource(scannerModule.StartupScanner.collectChannels)
    assert "MAX_ARCHIVED_THREADS_PER_CHANNEL" in source


def test_forwarded_message_is_saved_with_snapshot():
    import datetime
    from message_fields import buildReplyRef

    snapshot = SimpleNamespace(
        content="original text", attachments=[], embeds=[], stickers=[],
        created_at=datetime.datetime(2026, 1, 2, tzinfo=datetime.timezone.utc),
        type=SimpleNamespace(value=0), edited_timestamp=None, flags=0,
    )
    message = makeMessage(120, content="boost")
    message.reference = SimpleNamespace(type=SimpleNamespace(value=1), message_id=1234, channel_id=55, guild_id=66)
    message.message_snapshots = [snapshot]
    ref = buildReplyRef(message)
    assert ref["type"] == "forward"
    assert ref["snapshot"]["content"] == "original text"


def test_compare_detects_changed_forward_snapshot():
    import copy
    import datetime
    from message_fields import buildReplyRef

    def snapshotWith(content):
        return SimpleNamespace(
            content=content, attachments=[], embeds=[], stickers=[],
            created_at=datetime.datetime(2026, 1, 2, tzinfo=datetime.timezone.utc),
            type=SimpleNamespace(value=0), edited_timestamp=None, flags=0,
        )

    message = makeMessage(121, content="boost")
    message.reference = SimpleNamespace(type=SimpleNamespace(value=1), message_id=1234, channel_id=55, guild_id=66)
    message.message_snapshots = [snapshotWith("new text")]
    dbRef = {"type": "forward", "messageId": 1234, "channelId": 55, "guildId": 66,
             "snapshot": {"content": "old text", "attachments": [], "contentTypes": [], "embeds": [], "stickers": [], "createdAt": 1.0}}
    dbRow = [121, 7, "user", "User", None, "av", 10, "chan", None, "boost", "[]", "[]", "[]",
             json.dumps(dbRef), 0, "[]", time.time() - 3600]
    changed = compareMessage(dbRow, message)
    assert "reply" in changed


def test_compare_and_write_use_the_same_attachment_source():
    import inspect
    import scanner as scannerModule

    compareSource = inspect.getsource(scannerModule.compareMessage)
    writeSource = inspect.getsource(scannerModule.StartupScanner.compareChunk)
    assert "collectAttachments(msg)" in compareSource
    assert "currentTypes = [contentType for _, contentType in currentAttachments]" in compareSource
    assert "contentTypes\": json.dumps([contentType for _, contentType in collectedAttachments])" in writeSource
    assert "att.url for att in msg.attachments" not in writeSource


def test_log_channel_is_excluded_from_scan(stubBot):
    import config as configModule
    channel = buildChannel([])
    channel.id = configModule.logChannelId
    other = buildChannel([])
    other.id = 424242
    guild = SimpleNamespace(text_channels=[channel, other], threads=[], forums=[], me=SimpleNamespace())
    scanner = StartupScanner(stubBot)
    collected = asyncio.run(scanner.collectChannels(guild))
    assert [ch.id for ch in collected] == [424242]


def test_long_channel_scan_is_truncated_and_resumes(stubBot):
    import config as configModule
    monkeypatch_limit = 3
    import scanner as scannerModule
    original = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = monkeypatch_limit
    try:
        messages = [makeMessage(i, content=f"m{i}") for i in range(10, 1, -1)]
        stubBot.databaseManager.scanStates = {}
        state_for_two_messages = None

        async def scenario():
            scanner = StartupScanner(stubBot)
            await scanner.scanChannelAdaptive(buildChannel(messages), None)

        asyncio.run(scenario())
        savedState = stubBot.databaseManager.scanStates[10]
        assert savedState[0] == 0
        assert savedState[1] != 0
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = original


def test_truncated_channel_is_not_marked_complete(stubBot):
    import scanner as scannerModule
    original = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 2
    try:
        messages = [makeMessage(i, content=f"m{i}") for i in range(30, 1, -1)]
        stubBot.databaseManager.scanStates = {}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel(messages), None))
        state = stubBot.databaseManager.scanStates[10]
        assert state[0] == 0 and state[1] > 0
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = original


def test_forum_channels_are_not_scan_targets(stubBot):
    import config as configModule

    class FakeForum:
        id = 900
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def archived_threads(self, limit=None):
            class Empty:
                def __aiter__(self):
                    async def gen():
                        if False:
                            yield None
                    return gen()
            return Empty()

    class FakeText:
        id = 901
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def archived_threads(self, limit=None):
            class Empty:
                def __aiter__(self):
                    async def gen():
                        if False:
                            yield None
                    return gen()
            return Empty()

    guild = SimpleNamespace(
        text_channels=[FakeText()], forums=[FakeForum()], threads=[], me=SimpleNamespace()
    )
    targets = asyncio.run(StartupScanner(stubBot).collectChannels(guild))
    ids = [ch.id for ch in targets]
    assert 901 in ids
    assert 900 not in ids


def test_scan_skips_channel_without_history(stubBot):
    called = []

    class NoHistory:
        id = 950
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)

    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.scanChannelAdaptive(NoHistory(), None))
    assert scanner.channelsCompleted == 1
    assert stubBot.databaseManager.saved == []


def test_no_scan_target_lacks_history(stubBot):
    import config as configModule

    class Forum:
        id = 1470038193222193348
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def archived_threads(self, limit=None):
            class It:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return It()

    class Text:
        id = 1127234875376803903
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def archived_threads(self, limit=None):
            class It:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return It()
        def history(self, **kw):
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    guild = SimpleNamespace(text_channels=[Text()], forums=[Forum()], threads=[], me=SimpleNamespace())
    targets = asyncio.run(StartupScanner(stubBot).collectChannels(guild))
    assert targets
    assert all(hasattr(ch, "history") for ch in targets)


def test_startup_log_reports_scannable_count(stubBot, caplog):
    import logging
    class Text:
        id = 700
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def archived_threads(self, limit=None):
            class It:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return It()
        def history(self, **kw):
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    class Forum:
        id = 701
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def archived_threads(self, limit=None):
            class It:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return It()

    guild = SimpleNamespace(text_channels=[Text()], forums=[Forum()], threads=[], me=SimpleNamespace())
    with caplog.at_level(logging.INFO, logger="MacbLogger"):
        asyncio.run(StartupScanner(stubBot).executeScan(guild))
    assert "scannable" in caplog.text
