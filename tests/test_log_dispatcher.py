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


def buildDispatcher(channel):
    bot = FakeBotForLog(channel)
    dispatcher = LogDispatcher(bot)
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


def test_single_task_done_on_cancel():
    dispatcher = LogDispatcher(SimpleNamespace(watchdog=None, databaseManager=None, mediaManager=None))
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
