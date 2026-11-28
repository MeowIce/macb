import json

FORWARD_REF_TYPE = "forward"


def cleanAttachmentUrl(urlStr):
    if not urlStr:
        return ""
    return urlStr.split("?")[0]


def forwardSnapshot(message):
    snapshots = getattr(message, "message_snapshots", None) or []
    return snapshots[0] if snapshots else None


def isForwardedMessage(message):
    reference = getattr(message, "reference", None)
    referenceType = getattr(getattr(reference, "type", None), "value", None)
    if referenceType == 1:
        return True
    return forwardSnapshot(message) is not None


def buildReplyRef(message):
    reference = getattr(message, "reference", None)
    snapshot = forwardSnapshot(message)
    if isForwardedMessage(message):
        refEntry = {"type": FORWARD_REF_TYPE}
        if reference is not None:
            refEntry["messageId"] = reference.message_id
            refEntry["channelId"] = reference.channel_id
            refEntry["guildId"] = getattr(reference, "guild_id", None)
        if snapshot is not None:
            refEntry["snapshot"] = {
                "content": snapshot.content or "",
                "attachments": [att.url for att in snapshot.attachments],
                "contentTypes": [att.content_type for att in snapshot.attachments],
                "embeds": [emb.to_dict() for emb in snapshot.embeds],
                "stickers": [st.url for st in snapshot.stickers] if hasattr(snapshot, "stickers") else [],
                "createdAt": snapshot.created_at.timestamp() if snapshot.created_at else None
            }
        return refEntry
    if reference is not None and reference.message_id:
        return {"messageId": reference.message_id, "channelId": reference.channel_id}
    return {}


def collectAttachments(message):
    entries = [(att.url, att.content_type) for att in message.attachments]
    snapshot = forwardSnapshot(message)
    if snapshot is not None:
        entries.extend((att.url, att.content_type) for att in snapshot.attachments)
    return entries


def extractMessageTuple(message, channel, updatedAt):
    entries = collectAttachments(message)
    stickersList = [st.url for st in message.stickers] if hasattr(message, "stickers") else []
    embedsData = [emb.to_dict() for emb in message.embeds]
    avatarUrl = message.author.display_avatar.url if message.author.display_avatar else ""
    return (
        message.id,
        message.author.id,
        message.author.name,
        getattr(message.author, "display_name", ""),
        getattr(message.author, "global_name", ""),
        avatarUrl,
        channel.id,
        channel.name,
        getattr(getattr(channel, "parent", None), "name", ""),
        message.content,
        json.dumps([url for url, _ in entries]),
        json.dumps(stickersList),
        json.dumps(embedsData),
        json.dumps(buildReplyRef(message)),
        message.type.value if hasattr(message.type, "value") else 0,
        json.dumps([contentType for _, contentType in entries]),
        updatedAt
    )
