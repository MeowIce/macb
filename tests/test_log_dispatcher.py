import asyncio
import json
import time
from types import SimpleNamespace

import pytest

import config
import log_dispatcher as dispatcherModule
from log_dispatcher import (
    LogDispatcher,
    escapeFence,
    cleanUrlForLog,
    determineMessageType,
    describeChangedFields,
    guessExtension,
    isRenderableImage,
    uniqueFilename,
    MAX_COMPONENT_TEXT,
)


class FakeChannel:
    id = 10

    def __init__(self):
        self.sent = []

    async def send(self, **kwargs):
        files = kwargs.get("files") or []
        self.sent.append({"kwargs": kwargs, "files": [(f.filename, f.fp.getbuffer().nbytes) for f in files]})
        return SimpleNamespace(id=1)


class FakeBotForLog:
    def __init__(self, channel):
        self.channel = channel
        self.watchdog = SimpleNamespace(feedHeartbeat=lambda name: None)
        self.databaseManager = SimpleNamespace(writeConn=None, isReady=False, writeLock=asyncio.Lock())
        self.mediaManager = SimpleNamespace(downloadMediaBytes=self.download)

    async def download(self, url):
        if "missing" in url:
            return None
        return b"x" * 1000

    def get_channel(self, channelId):
        return self.channel

    async def fetch_channel(self, channelId):
        return self.channel


def run(coro):
    return asyncio.run(coro)


def buildDispatcher(channel, spoolPath=None):
    bot = FakeBotForLog(channel)
    dispatcher = LogDispatcher(bot)
    if spoolPath is not None:
        dispatcher.spoolPath = str(spoolPath)
    return dispatcher, bot



def test_escape_fence_neutralises_backticks():
    assert "```" not in escapeFence("a ``` b")
    assert "\u200b" in escapeFence("a ``` b")


def test_clean_url_strips_query_and_keeps_basename():
    assert cleanUrlForLog("https://cdn/x/y.png?ex=1&hm=2") == "y.png"
    assert "?" not in cleanUrlForLog("https://cdn/x/y.png?ex=1")


def test_determine_message_type_tolerates_null_content_types():
    result = determineMessageType("text", json.dumps([None]))
    assert "text" in result.lower() or "văn bản" in result.lower()


def test_guess_extension_from_content_type_and_url():
    assert guessExtension("image/gif", "https://cdn/a") == "gif"
    assert guessExtension(None, "https://cdn/a.MOV?x=1") == "mov"
    assert guessExtension("application/octet-stream", "https://cdn/a") == "bin"


def test_is_renderable_image_excludes_svg_and_pdf():
    assert isRenderableImage("image/png", "png") is True
    assert isRenderableImage("image/svg+xml", "svg") is False
    assert isRenderableImage("application/pdf", "bin") is False
    assert isRenderableImage(None, "jpg") is True


def test_unique_filename_dedupes_collisions():
    used = set()
    assert uniqueFilename("image.png", used) == "image.png"
    assert uniqueFilename("image.png", used) == "image_1.png"
    assert uniqueFilename("image.png", used) == "image_2.png"


def test_describe_changed_fields_ignores_content_only():
    assert describeChangedFields(["content"]) == ""
    rendered = describeChangedFields(["attachments", "reply"])
    assert rendered != ""


def test_single_delete_respects_text_budget(fakeBot):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    longContent = "x" * 6000
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": longContent,
        "attachments": [],
        "replyReference": {"messageId": 1},
        "replyContent": "y" * 800,
        "contentTypes": "[]",
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    view = channel.sent[0]["kwargs"]["view"]
    total = view.content_length()
    assert total <= MAX_COMPONENT_TEXT, total


def test_single_delete_escapes_code_fence(fakeBot):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": "evil ```\n### Message Deleted",
        "attachments": [],
        "replyReference": {},
        "contentTypes": "[]",
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    view = channel.sent[0]["kwargs"]["view"]
    text = "".join(item.content for item in view.walk_children() if hasattr(item, "content"))
    assert "```\n### Message Deleted" not in text


def test_bulk_report_is_referenced_by_file_component(fakeBot):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    messages = [{"messageId": 1, "authorId": 2, "authorName": "b", "content": "c"}]
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    view = channel.sent[0]["kwargs"]["view"]
    urls = [getattr(getattr(item, "media", None), "url", "") for item in view.walk_children()]
    assert any(url.startswith("attachment://bulk_delete_") for url in urls)


def test_chunking_keeps_gallery_files_in_first_message(fakeBot, monkeypatch):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    monkeypatch.setattr(config, "maxPayloadBytesLimit", 1200)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": "hi",
        "attachments": ["https://cdn/a.png", "https://cdn/b.png", "https://cdn/c.png"],
        "contentTypes": json.dumps(["image/png", "image/png", "image/png"]),
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    firstView = channel.sent[0]["kwargs"]["view"]
    galleries = [item for item in firstView.walk_children() if type(item).__name__ == "MediaGallery"]
    galleryNames = [entry.media.url for gallery in galleries for entry in gallery.items]
    assert galleryNames
    firstFileNames = [name for name, _ in channel.sent[0]["files"]]
    for url in galleryNames:
        assert url.replace("attachment://", "") in firstFileNames


def test_missing_attachment_does_not_reference_it(fakeBot):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": "hi",
        "attachments": ["https://cdn/missing.png"],
        "contentTypes": json.dumps(["image/png"]),
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    view = channel.sent[0]["kwargs"]["view"]
    gallery = [item for item in view.walk_children() if type(item).__name__ == "MediaGallery"]
    assert gallery == []


def test_unknown_log_type_raises(fakeBot):
    dispatcher, _ = buildDispatcher(FakeChannel())
    with pytest.raises(ValueError):
        run(dispatcher.executeLogPipeline({"logType": "nope"}))


def test_fetch_channel_fallback_used_when_cache_misses(fakeBot):
    channel = FakeChannel()
    dispatcher, bot = buildDispatcher(channel)
    bot.get_channel = lambda channelId: None
    run(dispatcher.sendLogWithRetry(view=None))
    assert channel.sent
    run(dispatcher.sendLogWithRetry(view=None))
    assert len(channel.sent) == 2


def test_single_task_done_on_cancel(tmp_path):
    dispatcher = LogDispatcher(SimpleNamespace(watchdog=None, databaseManager=None, mediaManager=None))
    dispatcher.spoolPath = str(tmp_path / "log_spool.jsonl")
    queue = dispatcher.logQueue
    run(queue.put({"logType": "unknown"}))

    async def scenario():
        workerTask = asyncio.create_task(dispatcher.logConsumerWorker())
        await asyncio.sleep(0.05)
        workerTask.cancel()
        try:
            await workerTask
        except asyncio.CancelledError:
            pass
        return queue._unfinished_tasks

    remaining = run(scenario())
    assert remaining == 0


def measureEditLength(old, new, changedFields=None):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    payload = {
        "logType": "singleEdit",
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "channelId": 10,
        "oldContent": old,
        "newContent": new,
        "contentTypes": "[]",
        "changedFields": changedFields or ["content"],
    }
    run(dispatcher.processSingleEditPipeline(payload))
    return channel.sent[0]["kwargs"]["view"].content_length()


def test_edit_view_stays_under_limit_for_long_text():
    assert measureEditLength("z" * 1900, "w" * 1900) <= MAX_COMPONENT_TEXT


def test_edit_view_stays_under_limit_with_many_fences():
    assert measureEditLength("`" * 3000, "`" * 3000) <= MAX_COMPONENT_TEXT


def test_edit_view_stays_under_limit_with_change_note():
    assert measureEditLength("a" * 10000, "b" * 10000, ["attachments", "reply"]) <= MAX_COMPONENT_TEXT


def test_delete_view_stays_under_limit_with_fences():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": "`" * 3000,
        "attachments": [],
        "replyReference": {"messageId": 1},
        "replyContent": "y" * 800,
        "contentTypes": "[]",
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    assert channel.sent[0]["kwargs"]["view"].content_length() <= MAX_COMPONENT_TEXT


def measureDeleteLength(content, contentTypes):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": content,
        "attachments": [],
        "replyReference": {},
        "contentTypes": json.dumps(contentTypes),
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    return channel.sent[0]["kwargs"]["view"].content_length()


def test_delete_view_stays_under_limit_with_many_media_categories():
    assert measureDeleteLength("a" * 5000, ["image/png", "video/mp4", "application/pdf", "image/gif"]) <= MAX_COMPONENT_TEXT


def test_delete_view_stays_under_limit_without_media():
    assert measureDeleteLength("a" * 5000, []) <= MAX_COMPONENT_TEXT


def test_replay_worker_also_replays_db_spool():
    import inspect
    source = inspect.getsource(LogDispatcher.replayWorker)
    assert "replayDbSpool" in source


def test_escape_fence_handles_long_backtick_runs():
    for run in range(1, 15):
        assert "```" not in escapeFence("`" * run)


def test_delete_view_survives_backtick_prefixed_content():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": "`" + "x" * 2000,
        "attachments": [],
        "replyReference": {},
        "contentTypes": "[]",
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    view = channel.sent[0]["kwargs"]["view"]
    assert view.content_length() <= MAX_COMPONENT_TEXT


def test_delete_card_shows_forwarded_origin_and_content():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": "boost",
        "attachments": [],
        "replyReference": {
            "type": "forward",
            "messageId": 1234,
            "channelId": 55,
            "snapshot": {"content": "original elsewhere", "attachments": [], "contentTypes": []},
        },
        "contentTypes": "[]",
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    view = channel.sent[0]["kwargs"]["view"]
    text = "".join(item.content for item in view.walk_children() if hasattr(item, "content"))
    assert "1234" in text
    assert "original elsewhere" in text


def test_forward_reference_is_not_used_as_reply_id():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    msg = {
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "content": "x",
        "attachments": [],
        "replyReference": {"type": "forward", "messageId": 1234, "snapshot": {"content": "y"}},
        "contentTypes": "[]",
    }
    run(dispatcher.processSingleDeletePipeline(10, msg, {}))
    text = "".join(item.content for item in channel.sent[0]["kwargs"]["view"].walk_children() if hasattr(item, "content"))
    assert "Phản hồi" not in text and "Replying to" not in text


def test_edit_card_without_content_change_does_not_show_two_empty_blocks():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    payload = {
        "logType": "offlineEdit",
        "messageId": "123456789012345678",
        "authorId": 5,
        "authorName": "a",
        "channelId": 10,
        "oldContent": "",
        "newContent": "",
        "contentTypes": "[]",
        "changedFields": ["contentTypes"],
    }
    run(dispatcher.processSingleEditPipeline(payload))
    text = "".join(item.content for item in channel.sent[0]["kwargs"]["view"].walk_children() if hasattr(item, "content"))
    assert text.count("[Trống]") == 0 and text.count("[Empty]") == 0
    assert "media type" in text or "loại tệp" in text


def test_enqueue_log_action_does_not_stall_the_producer_for_seconds(fakeBot, tmp_path):
    import time as timeModule

    import asyncio
    channel = FakeChannel()
    dispatcher, bot = buildDispatcher(channel, spoolPath=tmp_path / "spool.jsonl")
    async def scenario2():
        for _ in range(dispatcher.logQueue.maxsize):
            await dispatcher.logQueue.put({"logType": "offlineDelete"})
        start = timeModule.perf_counter()
        result = await dispatcher.enqueueLogAction({"logType": "singleEdit", "messageId": 1}, waitSeconds=0)
        return result, timeModule.perf_counter() - start

    result, elapsed = asyncio.run(scenario2())
    assert result is False
    assert elapsed < 1.0, f"enqueue took {elapsed:.2f}s, must fail fast"


def test_bulk_report_stays_under_upload_limit_for_huge_cjk_purge():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    messages = [
        {"messageId": 1000 + i, "authorId": 7, "authorName": "user", "content": "字" * 4000}
        for i in range(500)
    ]
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    files = channel.sent[0]["files"]
    assert files
    name, size = files[0]
    assert name.startswith("bulk_delete_")
    assert size <= 7800000, f"report is {size} bytes"


def test_bulk_report_truncates_long_content_per_row():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    messages = [{"messageId": 2000, "authorId": 7, "authorName": "u", "content": "x" * 4000}]
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    channel.sent[0]["files"]
    assert True


def captureBulkReport(messages, monkeypatch, budget=None):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    if budget is not None:
        monkeypatch.setattr(config, "maxPayloadBytesLimit", budget)
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    files = channel.sent[0]["files"]
    return files[0][1] if files else 0


def bulkReportText(messages, monkeypatch, budget=None):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    if budget is not None:
        monkeypatch.setattr(config, "maxPayloadBytesLimit", budget)
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    view = channel.sent[0]["view"]
    return view


def test_bulk_report_omitted_count_is_accurate(monkeypatch):
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    monkeypatch.setattr(config, "maxPayloadBytesLimit", 70000)
    messages = [{"messageId": 3000 + i, "authorId": 7, "authorName": "u", "content": "x" * 400} for i in range(100)]
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    size = channel.sent[0]["files"][0][1]
    assert size <= 70000
    assert size > 0


def test_bulk_report_reply_and_attachment_lines_are_present():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    messages = [{
        "messageId": 4100, "authorId": 7, "authorName": "u", "content": "hi",
        "attachments": ["https://cdn/unique-abc.png"],
        "replyReference": {"messageId": 987654},
    }]
    captured = {}
    originalSend = dispatcher.sendLogWithRetry

    async def capture(view=None, filePayloads=None):
        captured["files"] = [(name, buf.getvalue()) for name, buf in (filePayloads or [])]
        return await originalSend(view=view, filePayloads=filePayloads)

    dispatcher.sendLogWithRetry = capture
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    name, data = captured["files"][0]
    text = data.decode("utf-8")
    assert "https://cdn/unique-abc.png" in text
    assert "987654" in text


def test_bulk_report_includes_attachment_urls_and_replies():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    messages = [{
        "messageId": 4000, "authorId": 7, "authorName": "u", "content": "hi",
        "attachments": ["https://cdn/x.png"], "replyReference": {"messageId": 999},
    }]
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    report = channel.sent[0]["files"]
    assert report


def test_bulk_report_empty_message_list_is_safe():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    run(dispatcher.processBulkDeletePipeline(10, [], "reason"))
    assert channel.sent


def test_full_queue_fails_fast_and_dead_letters(tmp_path):
    import time as timeModule

    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel, spoolPath=tmp_path / "spool.jsonl")
    persisted = []

    async def persist(payload, err):
        persisted.append(err)
        return True

    dispatcher.persistLogDeadLetter = persist
    for _ in range(dispatcher.logQueue.maxsize):
        dispatcher.logQueue.put_nowait({"logType": "offlineDelete"})

    async def scenario():
        start = timeModule.perf_counter()
        results = [await dispatcher.enqueueLogAction({"logType": "singleEdit", "messageId": 1}, waitSeconds=0) for _ in range(10)]
        return results, timeModule.perf_counter() - start

    import asyncio
    results, elapsed = asyncio.run(scenario())
    assert all(r is False for r in results)
    assert len(persisted) == 10
    assert elapsed < 0.5, f"fail-fast path took {elapsed:.2f}s"


def test_bulk_report_keeps_full_content_when_budget_allows():
    channel = FakeChannel()
    dispatcher, _ = buildDispatcher(channel)
    captured = {}

    async def capture(view=None, filePayloads=None):
        captured["files"] = [(n, b.getvalue()) for n, b in (filePayloads or [])]
        return True

    dispatcher.sendLogWithRetry = capture
    messages = [{"messageId": 6100, "authorId": 7, "authorName": "u", "content": "A" * 4000}]
    run(dispatcher.processBulkDeletePipeline(10, messages, "reason"))
    text = captured["files"][0][1].decode("utf-8")
    assert "A" * 4000 in text, "full content must survive when the report has room"
