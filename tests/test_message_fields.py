import datetime
import json
from types import SimpleNamespace

import pytest

from message_fields import (
    buildReplyRef,
    collectAttachments,
    extractMessageTuple,
    isForwardedMessage,
)


def attachment(url, contentType="image/png"):
    return SimpleNamespace(url=url, content_type=contentType)


def embed(**kwargs):
    return SimpleNamespace(to_dict=lambda: {"type": "rich", **kwargs})


def makeMessage(content="", attachments=None, reference=None, snapshots=None, stickers=None, embeds=None):
    channel = SimpleNamespace(id=10, name="chan", parent=None)
    author = SimpleNamespace(
        id=7, name="user", display_name="User", global_name="U", bot=False,
        display_avatar=SimpleNamespace(url="https://cdn/avatar.png")
    )
    return SimpleNamespace(
        id=99, content=content, channel=channel, author=author,
        attachments=attachments or [], stickers=stickers or [], embeds=embeds or [],
        reference=reference, message_snapshots=snapshots or [],
        type=SimpleNamespace(value=0)
    )


def forwardReference(messageId=1234, channelId=55, guildId=66):
    return SimpleNamespace(
        type=SimpleNamespace(value=1), message_id=messageId, channel_id=channelId, guild_id=guildId
    )


def replyReference(messageId=777, channelId=10):
    return SimpleNamespace(type=SimpleNamespace(value=0), message_id=messageId, channel_id=channelId, guild_id=None)


def snapshot(content="original text", attachments=None):
    return SimpleNamespace(
        content=content,
        attachments=attachments or [],
        embeds=[embed()],
        stickers=[],
        created_at=datetime.datetime(2026, 1, 2, tzinfo=datetime.timezone.utc),
        type=SimpleNamespace(value=0),
        edited_timestamp=None,
        flags=0,
    )


def test_forwarded_message_detected_from_reference_type():
    message = makeMessage(reference=forwardReference(), snapshots=[snapshot()])
    assert isForwardedMessage(message) is True


def test_forwarded_message_detected_from_snapshot_without_reference():
    message = makeMessage(reference=None, snapshots=[snapshot()])
    assert isForwardedMessage(message) is True


def test_plain_reply_is_not_forwarded():
    assert isForwardedMessage(makeMessage(reference=replyReference())) is False


def test_plain_message_is_not_forwarded():
    assert isForwardedMessage(makeMessage()) is False


def test_build_reply_ref_keeps_reply_shape():
    ref = buildReplyRef(makeMessage(reference=replyReference()))
    assert ref == {"messageId": 777, "channelId": 10}


def test_build_reply_ref_stores_snapshot_for_forward():
    message = makeMessage(
        reference=forwardReference(),
        snapshots=[snapshot(content="hello from elsewhere", attachments=[attachment("https://cdn/orig.png")])]
    )
    ref = buildReplyRef(message)
    assert ref["type"] == "forward"
    assert ref["messageId"] == 1234
    assert ref["guildId"] == 66
    assert ref["snapshot"]["content"] == "hello from elsewhere"
    assert ref["snapshot"]["attachments"] == ["https://cdn/orig.png"]
    assert ref["snapshot"]["contentTypes"] == ["image/png"]
    assert ref["snapshot"]["createdAt"] == datetime.datetime(2026, 1, 2, tzinfo=datetime.timezone.utc).timestamp()


def test_build_reply_ref_without_snapshot_still_marks_forward():
    ref = buildReplyRef(makeMessage(reference=forwardReference()))
    assert ref["type"] == "forward"
    assert "snapshot" not in ref


def test_collect_attachments_includes_forwarded_media():
    message = makeMessage(
        attachments=[attachment("https://cdn/own.png")],
        reference=forwardReference(),
        snapshots=[snapshot(attachments=[attachment("https://cdn/orig.jpg", "image/jpeg")])]
    )
    urls = [url for url, _ in collectAttachments(message)]
    assert urls == ["https://cdn/own.png", "https://cdn/orig.jpg"]


def test_collect_attachments_ignores_forward_for_plain_message():
    message = makeMessage(attachments=[attachment("https://cdn/own.png")], reference=replyReference())
    assert [url for url, _ in collectAttachments(message)] == ["https://cdn/own.png"]


def test_extract_tuple_saves_forwarded_attachments_and_reference():
    message = makeMessage(
        content="look at this",
        reference=forwardReference(),
        snapshots=[snapshot(attachments=[attachment("https://cdn/orig.png")])]
    )
    row = extractMessageTuple(message, message.channel, 123.5)
    assert len(row) == 17
    attachments = json.loads(row[10])
    contentTypes = json.loads(row[15])
    reference = json.loads(row[13])
    assert "https://cdn/orig.png" in attachments
    assert contentTypes[attachments.index("https://cdn/orig.png")] == "image/png"
    assert reference["type"] == "forward"
    assert reference["snapshot"]["content"] == "original text"


def test_extract_tuple_for_plain_message_has_empty_reference():
    row = extractMessageTuple(makeMessage(content="hi"), makeMessage().channel, 1.0)
    assert json.loads(row[13]) == {}
