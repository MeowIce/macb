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
            if isinstance(value, tuple):
                padded = tuple(value) + (0,) * (4 - len(value))
                normalized[key] = padded[:4]
            else:
                normalized[key] = (value, 0, 0, 0.0)
        return normalized

    async def saveChannelScanStates(self, entries):
        store = self.__dict__.setdefault("scanStates", {})
        for entry in entries:
            padded = tuple(entry) + (0,) * (5 - len(entry))
            store[entry[0]] = padded[1:5]

    def getOldestMessageDate(self):
        return None

    def getOldestMessageDate(self):
        return None

    def getTotalMessageCount(self):
        return len(self.saved)


class StubLog:
    def __init__(self):
        self.payloads = []

    async def enqueueLogAction(self, payload, waitSeconds=2.0):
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


def test_archived_thread_listing_is_never_called(stubBot):
    class ArchivedFetcher:
        def __aiter__(self):
            raise AssertionError("archived_threads must not be called")

    class Parent:
        id = 812
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def archived_threads(self, limit=None):
            return ArchivedFetcher()
        def history(self, **kw):
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    class OpenThread:
        id = 813
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)

    guild = SimpleNamespace(
        text_channels=[Parent()], forums=[], threads=[OpenThread()], me=SimpleNamespace()
    )
    targets = asyncio.run(StartupScanner(stubBot).collectChannels(guild))
    assert [t.id for t in targets] == [812, 813]


def test_forum_parents_are_not_scan_targets(stubBot):
    class FakeForum:
        id = 900
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)

    class FakeText:
        id = 901
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)

    guild = SimpleNamespace(text_channels=[FakeText()], threads=[], me=SimpleNamespace())
    ids = [ch.id for ch in asyncio.run(StartupScanner(stubBot).collectChannels(guild))]
    assert ids == [901]


def test_open_forum_threads_are_scan_targets(stubBot):
    class OpenForumThread:
        id = 902
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)

    guild = SimpleNamespace(text_channels=[], threads=[OpenForumThread()], me=SimpleNamespace())
    ids = [ch.id for ch in asyncio.run(StartupScanner(stubBot).collectChannels(guild))]
    assert ids == [902]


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


def test_unchanged_channel_skips_all_history_requests(stubBot):
    requests = []

    class Chan:
        id = 800
        last_message_id = 5555
        archived = False
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            requests.append(kw)
            raise AssertionError("history must not be called for an unchanged channel")

    stubBot.databaseManager.scanStates = {800: (time.time() - 60, 0, 5555, time.time() - 60)}
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(Chan(), 5555))
    assert requests == []


def test_changed_channel_scans_normally(stubBot):
    requests = []

    class Chan:
        id = 801
        last_message_id = 9999
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            requests.append(kw)
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    stubBot.databaseManager.scanStates = {801: (time.time() - 60, 0, 5555, time.time() - 60)}
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(Chan(), 5555))
    assert requests, "history must be requested when last_message_id moved"


def test_skip_window_expires_after_reconcile_interval(stubBot):
    requests = []

    class Chan:
        id = 802
        last_message_id = 5555
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            requests.append(kw)
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    import scanner as scannerModule
    stubBot.databaseManager.scanStates = {
        802: (time.time() - 60, 0, 5555, time.time() - scannerModule.DELTA_RECONCILE_INTERVAL_SECONDS - 1)
    }
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(Chan(), 5555))
    assert requests, "a due reconciliation must read history even when last_message_id is unchanged"


def test_skip_does_not_double_count_completed_channels(stubBot):
    class Chan:
        id = 803
        last_message_id = 5555
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            raise AssertionError("must skip")

    stubBot.databaseManager.scanStates = {803: (time.time() - 60, 0, 5555, time.time() - 60)}
    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.scanChannelAdaptive(Chan(), 5555))
    assert scanner.channelsCompleted == 1


def test_partial_scan_refreshes_last_check(stubBot):
    class Chan:
        id = 804
        last_message_id = 6000
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    staleCheck = time.time() - 7 * 3600
    stubBot.databaseManager.scanStates = {804: (time.time() - 60, 0, 5555, staleCheck)}
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(Chan(), 5555))
    stored = stubBot.databaseManager.scanStates[804]
    assert stored[3] > staleCheck + 60


def test_second_boot_after_partial_scan_skips_requests(stubBot):
    calls = []

    class Chan:
        id = 805
        last_message_id = 6000
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            calls.append(kw)
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    stubBot.databaseManager.scanStates = {805: (time.time() - 60, 0, 5555, time.time() - 60)}
    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.scanChannelAdaptive(Chan(), 5555))
    assert calls, "first boot scans the delta"
    calls.clear()
    asyncio.run(scanner.scanChannelAdaptive(Chan(), 5555))
    assert calls == [], "second boot skips because last_message_id and lastCheckAt are current"


def test_bot_authored_last_message_still_skips(stubBot):
    class Chan:
        id = 806
        last_message_id = 7777
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            raise AssertionError("must skip: last_message_id unchanged and reconcile not due")

    stubBot.databaseManager.scanStates = {806: (time.time() - 60, 0, 7777, time.time() - 60)}
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(Chan(), 7000))
    assert True


def test_failed_delete_reconcile_keeps_watermark_stale(stubBot):
    class Chan:
        id = 807
        last_message_id = 6000
        def permissions_for(self, me):
            return SimpleNamespace(read_message_history=True)
        def history(self, **kw):
            class H:
                def __aiter__(self):
                    async def g():
                        for _ in []:
                            yield _
                    return g()
            return H()

    staleCheck = time.time() - 3600
    stubBot.databaseManager.scanStates = {807: (time.time() - 60, 0, 5555, staleCheck)}

    def failingRows(*args, **kwargs):
        return None

    stubBot.databaseManager.getChannelRowsAfter = failingRows
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(Chan(), 5555))
    stored = stubBot.databaseManager.scanStates[807]
    assert stored[2] == 5555, "watermark must not advance when reconciliation failed"
    assert stored[3] == staleCheck, "check time must not advance when reconciliation failed"


def test_many_offline_deletes_become_one_bulk_card(stubBot):
    stubBot.databaseManager.scanStates = {}
    stubBot.databaseManager.rows = [
        (i, 7, "user", "av", f"c{i}", "[]", "{}", None, "[]") for i in range(1, 51)
    ]
    channel = buildChannel([])
    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.scanChannelAdaptive(channel, 99))
    kinds = [p["logType"] for p in stubBot.logDispatcher.payloads]
    assert kinds.count("bulkDeleteEvent") == 1
    assert kinds.count("offlineDelete") == 0
    assert stubBot.databaseManager.deletes


def test_few_offline_deletes_still_get_individual_cards(stubBot):
    stubBot.databaseManager.scanStates = {}
    stubBot.databaseManager.rows = [
        (i, 7, "user", "av", f"c{i}", "[]", "{}", None, "[]") for i in range(1, 5)
    ]
    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.scanChannelAdaptive(buildChannel([]), 99))
    kinds = [p["logType"] for p in stubBot.logDispatcher.payloads]
    assert kinds.count("offlineDelete") == 4
    assert kinds.count("bulkDeleteEvent") == 0


def test_500_offline_deletes_flush_at_the_configured_threshold(stubBot):
    stubBot.databaseManager.scanStates = {}
    stubBot.databaseManager.rows = [
        (i, 7, "user", "av", f"c{i}", "[]", "{}", None, "[]") for i in range(1, 501)
    ]
    scanner = StartupScanner(stubBot)
    asyncio.run(scanner.scanChannelAdaptive(buildChannel([]), 999))
    kinds = [p["logType"] for p in stubBot.logDispatcher.payloads]
    bulk = [p for p in stubBot.logDispatcher.payloads if p["logType"] == "bulkDeleteEvent"]
    assert kinds.count("offlineDelete") == 0
    assert bulk, "500 deletes must produce a bulk card, not 500 single cards"
    assert sum(len(b["messagesList"]) for b in bulk) == 500


def test_mass_delete_with_media_keeps_capped_individual_cards(stubBot):
    stubBot.databaseManager.scanStates = {}
    rows = []
    for i in range(1, 301):
        attachments = json.dumps(["https://cdn/x.png"]) if i <= 100 else "[]"
        rows.append((i, 7, "user", "av", f"c{i}", attachments, "{}", None, "[]"))
    stubBot.databaseManager.rows = rows
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel([]), 999))
    kinds = [p["logType"] for p in stubBot.logDispatcher.payloads]
    kept = kinds.count("offlineDelete")
    assert 0 < kept <= 20, f"media cards must be capped, got {kept}"
    assert kinds.count("bulkDeleteEvent") == 1


def test_mass_delete_order_persists_db_delete_first(stubBot):
    calls = []
    originalEnqueue = stubBot.databaseManager.enqueueAction

    async def tracked(kind, data):
        calls.append(kind)
        return await originalEnqueue(kind, data)

    stubBot.databaseManager.enqueueAction = tracked
    stubBot.databaseManager.scanStates = {}
    stubBot.databaseManager.rows = [
        (i, 7, "user", "av", f"c{i}", "[]", "{}", None, "[]") for i in range(1, 51)
    ]
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel([]), 999))
    kinds = [p["logType"] for p in stubBot.logDispatcher.payloads]
    assert kinds.count("bulkDeleteEvent") == 1
    assert "bulkDelete" in calls


def test_log_channel_is_excluded_from_scan(stubBot):
    import config as configModule
    channel = buildChannel([])
    channel.id = configModule.logChannelId
    other = buildChannel([])
    other.id = 424242
    guild = SimpleNamespace(text_channels=[channel, other], threads=[], me=SimpleNamespace())
    collected = asyncio.run(StartupScanner(stubBot).collectChannels(guild))
    assert [ch.id for ch in collected] == [424242]


def test_long_channel_scan_is_truncated_and_resumes(stubBot):
    import scanner as scannerModule
    original = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 3
    try:
        messages = [makeMessage(i, content=f"m{i}") for i in range(10, 1, -1)]
        stubBot.databaseManager.scanStates = {}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel(messages), None))
        savedState = stubBot.databaseManager.scanStates[10]
        assert savedState[0] == 0, "a truncated sweep must not be marked complete"
        assert savedState[1] != 0, "a truncated sweep must record a resume cursor"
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


def test_compare_detects_changed_forward_snapshot():
    import datetime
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
    assert "reply" in compareMessage(dbRow, message)


def test_cap_counts_bot_messages_so_bot_flood_channels_are_bounded(stubBot):
    import scanner as scannerModule
    original = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 50
    try:
        messages = [makeMessage(i, content="noise", authorBot=True) for i in range(100, 300)]
        messages += [makeMessage(5, content="human")]
        stubBot.databaseManager.scanStates = {}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel(messages), None))
        assert stubBot.databaseManager.scanStates[10][1] != 0, "must record a resume cursor"
        assert stubBot.databaseManager.scanStates[10][0] == 0, "must not mark the sweep complete"
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = original


def test_in_boot_paging_completes_the_channel(stubBot):
    import scanner as scannerModule
    originalCap = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    originalPages = scannerModule.SCAN_PAGES_PER_BOOT
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 3
    scannerModule.SCAN_PAGES_PER_BOOT = 10
    try:
        messages = [makeMessage(i, content=f"m{i}") for i in range(20, 0, -1)]

        class CursorHistory:
            def __init__(self, items, before):
                self.items = items
                self.before = before

            def __aiter__(self):
                async def gen():
                    for item in self.items:
                        if self.before is not None and item.id >= self.before:
                            continue
                        yield item
                return gen()

        class CursorChannel:
            id = 10
            name = "chan"
            parent = None
            archived = False

            def permissions_for(self, me):
                return SimpleNamespace(read_message_history=True)

            def history(self, **kwargs):
                return CursorHistory(messages, getattr(kwargs.get("before"), "id", None))

        stubBot.databaseManager.scanStates = {}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(CursorChannel(), None))
        savedIds = sorted(row[0] for row in stubBot.databaseManager.saved)
        assert savedIds == list(range(1, 21)), f"expected all 20 across pages, got {savedIds}"
        assert stubBot.databaseManager.scanStates[10][1] == 0, "completed sweep clears the resume cursor"
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = originalCap
        scannerModule.SCAN_PAGES_PER_BOOT = originalPages


def test_bot_only_channel_respects_the_cap_and_resumes_in_boot(stubBot):
    import scanner as scannerModule
    originalCap = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 10
    try:
        messages = [makeMessage(i, content="feed", authorBot=True) for i in range(200, 0, -1)]
        stubBot.databaseManager.scanStates = {}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(buildChannel(messages), None))
        assert stubBot.databaseManager.saved == [], "bot messages are never stored"
        state = stubBot.databaseManager.scanStates[10]
        assert state[1] != 0, "a bot-flood channel must stop at the cap and keep a cursor"
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = originalCap


def test_status_lines_show_one_row_per_slot(stubBot, monkeypatch):
    import scanner as scannerModule
    monkeypatch.setattr(scannerModule.shutil, "get_terminal_size", lambda *a, **k: SimpleNamespace(columns=200))
    scan = StartupScanner(stubBot)
    scan.slotCount = 3
    scan.slots = {
        0: {"id": 10, "name": "media", "count": 3773, "done": False, "seconds": 0.0},
        1: {"id": 11, "name": "bot", "count": 1439, "done": False, "seconds": 0.0},
        2: {"id": 12, "name": "trade", "count": 3228, "done": True, "seconds": 3.21},
    }
    lines = scannerModule.statusLines(scan, 50, 64, 8440, 120.5)
    assert len(lines) == 4, "one row per slot plus the totals row"
    assert lines[0] == "#0: Đang quét kênh media (10), đã quét được 3773 tin nhắn."
    assert lines[2] == "#2: Đã quét xong kênh trade (12) với 3228 tin nhắn trong 3.21 giây."
    assert lines[3].startswith("Tổng: Kênh 50/64")
    scan.slots = {}
    idle = scannerModule.statusLines(scan, 50, 64, 8440, 120.5)
    assert idle[0] == "#0: Đang chờ kênh..."


def test_status_lines_fit_the_terminal_width(stubBot, monkeypatch):
    import scanner as scannerModule
    monkeypatch.setattr(scannerModule.shutil, "get_terminal_size", lambda *a, **k: SimpleNamespace(columns=80))
    scan = StartupScanner(stubBot)
    scan.slotCount = 4
    scan.slots = {slot: {"id": slot, "name": "🎬・kênh-rất-dài-tên-nhé", "count": slot * 1000, "done": False, "seconds": 0.0} for slot in range(4)}
    lines = scannerModule.statusLines(scan, 3, 64, 99999, 12.5)
    for line in lines:
        assert scannerModule.displayWidth(line) <= 79, f"overflow: {scannerModule.displayWidth(line)}"


def test_unchanged_channel_logs_no_scan_lines(stubBot, caplog):
    import logging
    messages = [makeMessage(i, content=f"m{i}") for i in range(4, 0, -1)]
    channel = buildChannel(messages)
    channel.last_message_id = 4
    stubBot.databaseManager.scanStates = {}
    asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(channel, None))
    stubBot.databaseManager.saved.clear()
    with caplog.at_level(logging.INFO, logger="MacbLogger"):
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(channel, 4))
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "Đang quét kênh" not in text, "a skipped channel must not announce a scan"
    assert "Đã quét xong" not in text


def test_bot_heavy_channel_does_not_burn_one_page_per_message(stubBot):
    import scanner as scannerModule
    originalCap = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 5
    try:
        messages = [makeMessage(i, content="feed", authorBot=True) for i in range(500, 0, -1)]
        requested = []

        class CountingHistory:
            def __init__(self, items, before):
                self.items = items
                self.before = before

            def __aiter__(self):
                async def gen():
                    for item in self.items:
                        if self.before is not None and item.id >= self.before:
                            continue
                        yield item
                return gen()

        class CursorChannel:
            id = 10
            name = "chan"
            parent = None

            def permissions_for(self, me):
                return SimpleNamespace(read_message_history=True)

            def history(self, **kwargs):
                before = getattr(kwargs.get("before"), "id", None)
                requested.append(before)
                return CountingHistory(messages, before)

        stubBot.databaseManager.scanStates = {}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(CursorChannel(), None))
        assert len(requested) <= 11, f"a page per message means a 500-message channel did {len(requested)} requests"
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = originalCap


def test_truncated_channel_reports_no_offline_deletes(stubBot):
    import scanner as scannerModule
    originalCap = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    originalPages = scannerModule.SCAN_PAGES_PER_BOOT
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 5
    scannerModule.SCAN_PAGES_PER_BOOT = 1
    try:
        messages = [makeMessage(i, content=f"m{i}") for i in range(2000, 0, -1)]

        class CursorHistory:
            def __init__(self, items, before, after, newestFirst):
                self.items = items
                self.before = before
                self.after = after
                self.newestFirst = newestFirst

            def __aiter__(self):
                async def gen():
                    ordered = sorted(self.items, key=lambda item: item.id, reverse=self.newestFirst)
                    for item in ordered:
                        if self.after is not None and item.id <= self.after:
                            continue
                        if self.before is not None and item.id >= self.before:
                            continue
                        yield item
                return gen()

        class CursorChannel:
            id = 10
            name = "chan"
            parent = None

            def permissions_for(self, me):
                return SimpleNamespace(read_message_history=True)

            def history(self, limit=None, before=None, after=None, oldest_first=False):
                return CursorHistory(messages, getattr(before, "id", None), getattr(after, "id", None), not oldest_first)

        stubBot.databaseManager.scanStates = {}
        stubBot.databaseManager.rows = [
            (messageId, 7, "u", "", "old content", "[]", "{}", None, "text")
            for messageId in range(1, 501)
        ]
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(CursorChannel(), 500))
        queued = stubBot.databaseManager.deletes
        assert queued == [], (
            f"rows 1-500 sit below the fetch window and were never asked for this boot, so they must not "
            f"be reported deleted: {len(queued)} false offline deletes were queued"
        )
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = originalCap
        scannerModule.SCAN_PAGES_PER_BOOT = originalPages


def test_completed_resume_chain_does_not_report_rows_fetched_by_earlier_boots(stubBot):
    import scanner as scannerModule
    originalCap = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    originalPages = scannerModule.SCAN_PAGES_PER_BOOT
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 5000
    scannerModule.SCAN_PAGES_PER_BOOT = 10
    try:
        messages = [makeMessage(i, content=f"m{i}") for i in range(1, 2001)]

        class CursorHistory:
            def __init__(self, items, before, after, newestFirst):
                self.items = items
                self.before = before
                self.after = after
                self.newestFirst = newestFirst

            def __aiter__(self):
                async def gen():
                    ordered = sorted(self.items, key=lambda item: item.id, reverse=self.newestFirst)
                    for item in ordered:
                        if self.after is not None and item.id <= self.after:
                            continue
                        if self.before is not None and item.id >= self.before:
                            continue
                        yield item
                return gen()

        class CursorChannel:
            id = 10
            name = "chan"
            parent = None

            def permissions_for(self, me):
                return SimpleNamespace(read_message_history=True)

            def history(self, limit=None, before=None, after=None, oldest_first=False):
                return CursorHistory(messages, getattr(before, "id", None), getattr(after, "id", None), not oldest_first)

        stubBot.databaseManager.rows = [
            (messageId, 7, "u", "", "old content", "[]", "{}", None, "text")
            for messageId in range(1, 20001)
        ]
        stubBot.databaseManager.scanStates = {10: (0.0, 2001, 20000, 0.0)}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(CursorChannel(), 20000))
        assert stubBot.databaseManager.deletes == [], (
            "the final boot of a resume chain fetched only rows 1..2000; rows 2001..20000 were fetched "
            f"by earlier boots, so their absence proves nothing: {len(stubBot.databaseManager.deletes)} "
            "false offline deletes were queued"
        )
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = originalCap
        scannerModule.SCAN_PAGES_PER_BOOT = originalPages


def test_genuine_delete_inside_the_covered_window_is_still_reported(stubBot):
    import scanner as scannerModule
    originalCap = scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN
    originalPages = scannerModule.SCAN_PAGES_PER_BOOT
    scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = 5000
    scannerModule.SCAN_PAGES_PER_BOOT = 10
    try:
        messages = [makeMessage(i, content=f"m{i}") for i in range(1, 2001) if i != 1500]

        class CursorHistory:
            def __init__(self, items, before, after, newestFirst):
                self.items = items
                self.before = before
                self.after = after
                self.newestFirst = newestFirst

            def __aiter__(self):
                async def gen():
                    ordered = sorted(self.items, key=lambda item: item.id, reverse=self.newestFirst)
                    for item in ordered:
                        if self.after is not None and item.id <= self.after:
                            continue
                        if self.before is not None and item.id >= self.before:
                            continue
                        yield item
                return gen()

        class CursorChannel:
            id = 10
            name = "chan"
            parent = None

            def permissions_for(self, me):
                return SimpleNamespace(read_message_history=True)

            def history(self, limit=None, before=None, after=None, oldest_first=False):
                return CursorHistory(messages, getattr(before, "id", None), getattr(after, "id", None), not oldest_first)

        stubBot.databaseManager.rows = [
            (messageId, 7, "u", "", "old content", "[]", "{}", None, "text")
            for messageId in range(1, 2001)
        ]
        stubBot.databaseManager.scanStates = {10: (0.0, 2001, 20000, 0.0)}
        asyncio.run(StartupScanner(stubBot).scanChannelAdaptive(CursorChannel(), 20000))
        assert stubBot.databaseManager.deletes == [1500], (
            f"a message missing from the window the boot scanned must still be reported: "
            f"{stubBot.databaseManager.deletes}"
        )
    finally:
        scannerModule.MAX_MESSAGES_PER_CHANNEL_SCAN = originalCap
        scannerModule.SCAN_PAGES_PER_BOOT = originalPages


def test_finished_slots_sink_below_running_ones(stubBot, monkeypatch):
    import scanner as scannerModule
    monkeypatch.setattr(scannerModule.shutil, "get_terminal_size", lambda *a, **k: SimpleNamespace(columns=200))
    scan = StartupScanner(stubBot)
    scan.slotCount = 5
    scan.slots = {
        0: {"id": 10, "name": "finished", "count": 900, "done": True, "seconds": 8.4},
        1: {"id": 11, "name": "running", "count": 120, "done": False, "seconds": 0.0},
        2: {"id": 12, "name": "also-finished", "count": 500, "done": True, "seconds": 3.2},
        3: None,
        4: {"id": 13, "name": "second-running", "count": 44, "done": False, "seconds": 0.0},
    }
    lines = scannerModule.slotLines(scan)
    assert [line.split(":")[0] for line in lines] == ["#1", "#4", "#0", "#2", "#3"], lines
    assert "running" in lines[0] and "second-running" in lines[1]


def test_every_slot_gets_a_row_without_a_hidden_summary(stubBot, monkeypatch):
    import scanner as scannerModule
    monkeypatch.setattr(scannerModule.shutil, "get_terminal_size", lambda *a, **k: SimpleNamespace(columns=200))
    scan = StartupScanner(stubBot)
    scan.slotCount = 40
    scan.slots = {
        slot: {"id": slot, "name": f"chan{slot}", "count": slot * 10, "done": slot % 4 == 0, "seconds": 1.0}
        for slot in range(40)
    }
    lines = scannerModule.slotLines(scan)
    assert len(lines) == 40, f"expected one row per slot, got {len(lines)}"
    assert not any("khác" in line for line in lines), "no slot may be folded into a summary row"
    assert all(line.startswith("#") for line in lines)


def test_status_block_redraws_in_place_when_it_fits(monkeypatch, capsys):
    import scanner as scannerModule
    monkeypatch.setattr(scannerModule.shutil, "get_terminal_size", lambda *a, **k: SimpleNamespace(columns=100, lines=50))
    monkeypatch.setattr(scannerModule.sys.stdout, "isatty", lambda: True, raising=False)
    block = scannerModule.StatusBlock()
    block.draw(["a", "b"])
    block.draw(["c", "d"])
    out = capsys.readouterr().out
    assert "\x1b[2A" in out, "a block that fits must be rewound, not reprinted"


def test_status_block_does_not_rewind_a_block_taller_than_the_window(monkeypatch, capsys):
    import scanner as scannerModule
    monkeypatch.setattr(scannerModule.shutil, "get_terminal_size", lambda *a, **k: SimpleNamespace(columns=100, lines=10))
    monkeypatch.setattr(scannerModule.sys.stdout, "isatty", lambda: True, raising=False)
    block = scannerModule.StatusBlock()
    lines = [f"row{i}" for i in range(40)]
    block.draw(lines)
    print("MARKER")
    block.draw(["x"])
    out = capsys.readouterr().out
    assert "\x1b[" not in out, f"an oversized block must not rewind the screen: {out!r}"
    assert "MARKER" in out
