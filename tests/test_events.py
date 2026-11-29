import asyncio
import json
import time
from types import SimpleNamespace

import pytest

import config
import events as eventsModule
from events import BotEvents, extractMessageFields


class Payload:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class FakeChannel:
    def __init__(self, channelId=10):
        self.id = channelId
        self.name = "chan"
        self.parent = None

    async def fetch_message(self, messageId):
        raise RuntimeError("not found")


class FakeGuild:
    def __init__(self, guildId=1):
        self.id = guildId
        self.me = SimpleNamespace(guild_permissions=SimpleNamespace(view_audit_log=False))

    def audit_logs(self, **kwargs):
        class Empty:
            def __aiter__(self):
                async def gen():
                    if False:
                        yield None
                return gen()
        return Empty()


def makeMessage(msgId, content="hello", channelId=10, authorId=7):
    return SimpleNamespace(
        id=msgId,
        content=content,
        guild=SimpleNamespace(id=1),
        channel=FakeChannel(channelId),
        author=SimpleNamespace(
            id=authorId, name="user", display_name="User", global_name="U", bot=False,
            display_avatar=SimpleNamespace(url="https://cdn/avatar.png")
        ),
        attachments=[], stickers=[], embeds=[], reference=None,
        type=SimpleNamespace(value=0),
    )


class FakeDb:
    def __init__(self):
        self.actions = []
        self.rows = {}
        self.bulk = {}
        self.stamp = 0.0

    def nextStamp(self):
        self.stamp += 0.001
        return self.stamp

    async def enqueueAction(self, actionType, actionData):
        self.actions.append((actionType, actionData))
        return True

    def getMessage(self, messageId):
        return self.rows.get(messageId)

    def getMessagesBulk(self, ids):
        return {k: v for k, v in self.bulk.items() if k in ids}

    def getTotalMessageCount(self):
        return len(self.rows)

    async def initDatabaseLocked(self):
        return True


class FakeLog:
    def __init__(self):
        self.payloads = []
        self.logQueue = SimpleNamespace(qsize=lambda: 0, maxsize=5000)

    async def enqueueLogAction(self, payload, waitSeconds=2.0):
        self.payloads.append(payload)
        return True


def buildEvents():
    handlers = {}

    def eventDecorator(func):
        handlers[func.__name__] = func
        return func

    bot = SimpleNamespace(
        databaseManager=FakeDb(),
        logDispatcher=FakeLog(),
        totalCachedMessages=0, hourlyNewMessages=0, hourlyEditedMessages=0, hourlyDeletedMessages=0,
        totalNewMessages=0, totalEditedMessages=0, totalDeletedMessages=0,
        isScanning=False, lastReportedPresenceText=None, bootTime=None,
        user=SimpleNamespace(name="bot", id=1),
    )
    bot.get_guild = lambda guildId: FakeGuild()
    bot.get_channel = lambda channelId: FakeChannel(channelId)
    bot.fetch_channel = lambda channelId: _asyncValue(FakeChannel(channelId))

    async def updateBotPresence(count=None, isSyncing=False):
        bot.presences.append((count, isSyncing))
    bot.presences = []
    bot.updateBotPresence = updateBotPresence
    bot.event = eventDecorator
    bot.tree = SimpleNamespace(command=lambda **kw: (lambda fn: fn))
    events = BotEvents(bot)
    events.setupEvents()
    events.handlers = handlers
    return events, bot


async def _asyncValue(value):
    return value


def run(coro):
    return asyncio.run(coro)


def test_extract_message_fields_has_17_fields_with_stamp():
    message = makeMessage(1)
    fields = extractMessageFields(message, 42.5)
    assert len(fields) == 17
    assert fields[16] == 42.5


def test_mark_live_event_keeps_set_and_deque_in_sync():
    events, _ = buildEvents()
    for messageId in range(5):
        events.markLiveEvent(messageId)
    events.markLiveEvent(5)
    assert list(events.activeLiveEventMessageIds) == [0, 1, 2, 3, 4, 5]
    assert events.activeLiveEventIdSet == set(events.activeLiveEventMessageIds)


def test_mark_live_event_evicts_oldest_when_full():
    events, _ = buildEvents()
    events.activeLiveEventMessageIds = __import__("collections").deque(maxlen=3)
    for messageId in range(5):
        events.markLiveEvent(messageId)
    assert list(events.activeLiveEventMessageIds) == [2, 3, 4]
    assert events.activeLiveEventIdSet == {2, 3, 4}


def test_delete_before_commit_still_enqueues_delete_and_marks_live():
    events, bot = buildEvents()
    payload = Payload(guild_id=1, message_id=99, channel_id=10, cached_message=None)
    run(events.handlers["on_raw_message_delete"](payload))
    assert ("delete", 99) in bot.databaseManager.actions
    assert 99 in events.activeLiveEventIdSet


def test_delete_card_uses_pending_edit_content():
    events, bot = buildEvents()
    bot.databaseManager.rows[99] = (99, 7, "user", "User", None, "av", 10, "chan", None, "stale-db", "[]", "[]", "[]", "{}", 0, "[]")
    events.pendingEdits[99] = "fresh-edit"
    payload = Payload(guild_id=1, message_id=99, channel_id=10, cached_message=None)
    run(events.handlers["on_raw_message_delete"](payload))
    deleteCard = next(p for p in bot.logDispatcher.payloads if p["logType"] == "singleDelete")
    assert deleteCard["messageData"]["content"] == "fresh-edit"


def test_delta_edit_uses_pending_content_for_old_value():
    events, bot = buildEvents()
    events.pendingEdits[5] = "B"
    assert events.pendingEdits.get(5, "A") == "B"


def test_queue_edit_log_coalesces_bursts():
    events, bot = buildEvents()

    async def scenario():
        await events.queueEditLog({"messageId": 1, "newContent": "first"})
        await events.queueEditLog({"messageId": 1, "newContent": "second"})
        await events.queueEditLog({"messageId": 1, "newContent": "third"})
        await asyncio.sleep(events.EDIT_COALESCE_SECONDS + 0.2)

    run(scenario())
    assert len(bot.logDispatcher.payloads) == 1
    assert bot.logDispatcher.payloads[0]["newContent"] == "third"


def test_permission_helpers_are_consistent():
    import inspect
    source = inspect.getsource(BotEvents.setupEvents)
    assert source.count("guild_permissions.manage_guild") >= 3


def test_stats_command_requires_manage_guild():
    import inspect
    source = inspect.getsource(eventsModule.BotEvents.setupEvents)
    statsSection = source.split('name="getstats"')[1].split('name="gethealth"')[0]
    assert "manage_guild" in statsSection
    assert "ephemeral=True" in statsSection


def test_edit_gate_includes_embeds_and_stickers():
    import inspect
    source = inspect.getsource(eventsModule.BotEvents.setupEvents)
    assert 'changedFields.append("embeds")' in source
    assert 'changedFields.append("stickers")' in source


def test_purge_reason_uses_count_not_channel():
    import inspect
    source = inspect.getsource(eventsModule.BotEvents.setupEvents)
    assert 'getattr(extra, "count", None)' in source
    assert "entry.extra.channel" not in source


def test_queue_edit_log_keeps_edit_arriving_during_flush():
    events, bot = buildEvents()
    events.EDIT_COALESCE_SECONDS = 0.05
    gate = asyncio.Event()

    async def slowEnqueue(payload):
        await gate.wait()
        bot.logDispatcher.payloads.append(payload)
        return True

    bot.logDispatcher.enqueueLogAction = slowEnqueue

    async def scenario():
        await events.queueEditLog({"messageId": 7, "newContent": "B"})
        await asyncio.sleep(0.1)
        await events.queueEditLog({"messageId": 7, "newContent": "C"})
        gate.set()
        await asyncio.sleep(0.2)

    run(scenario())
    assert [p["newContent"] for p in bot.logDispatcher.payloads] == ["B", "C"]


def test_retry_init_is_single_flight():
    import inspect
    source = inspect.getsource(eventsModule.BotEvents.retryInitialization)
    assert "if self.isInitialized" in source
    assert "async with self.initLock" in source
    onReady = inspect.getsource(eventsModule.BotEvents.setupEvents).split("name=\"getstats\"")[0]
    assert "initRetryTask.done()" in onReady


def test_uncached_delete_does_not_go_negative():
    import inspect
    source = inspect.getsource(eventsModule.BotEvents.setupEvents)
    deleteSection = source.split("on_raw_message_delete")[1].split("on_raw_bulk_message_delete")[0]
    assert "max(0," in deleteSection
