import discord
import asyncio
import io
import logging
import time
import json
import aiohttp
from datetime import datetime
import config
from localization import getLocaleString

logger = logging.getLogger("MacbLogger")

MAX_COMPONENT_TEXT = 4000
BULK_REPORT_CONTENT_LIMIT = 1000
MAX_FILES_PER_MESSAGE = 10
REPLAY_LEASE_SECONDS = 900.0
DEAD_LETTER_MAX_ATTEMPTS = 5
DLQ_RETENTION_SECONDS = 30 * 24 * 3600


def escapeFence(text):
    if not text:
        return ""
    return text.replace("`", "`​")


def cleanUrlForLog(urlStr):
    if not urlStr:
        return ""
    base = urlStr.split("?")[0]
    return base.rsplit("/", 1)[-1] or "attachment"


def determineMessageType(content, contentTypesRaw):
    hasText = bool(content and str(content).strip())
    if not contentTypesRaw:
        return getLocaleString("text")
    try:
        cTypes = json.loads(contentTypesRaw)
    except Exception:
        cTypes = []
    if not isinstance(cTypes, list) or not cTypes:
        return getLocaleString("text")
    mTypes = []
    for ct in cTypes:
        if not isinstance(ct, str) or not ct:
            mTypes.append(getLocaleString("attachment"))
        elif "image" in ct:
            mTypes.append(getLocaleString("gif") if "gif" in ct else getLocaleString("image"))
        elif "video" in ct:
            mTypes.append(getLocaleString("video"))
        else:
            mTypes.append(getLocaleString("attachment"))
    uniqueMTypes = []
    for m in mTypes:
        if m not in uniqueMTypes:
            uniqueMTypes.append(m)
    mediaStr = ", ".join(uniqueMTypes)
    return getLocaleString("textMedia", mediaStr=mediaStr) if hasText else getLocaleString("mediaOnly", mediaStr=mediaStr)


def describeChangedFields(changedFields):
    if not changedFields:
        return ""
    mapping = {
        "attachments": getLocaleString("editFieldAttachment"),
        "reply": getLocaleString("editFieldReply"),
        "embeds": getLocaleString("editFieldEmbeds"),
        "contentTypes": getLocaleString("editFieldContentType"),
        "stickers": getLocaleString("editFieldStickers")
    }
    labels = [mapping.get(field, field) for field in changedFields if field != "content"]
    if not labels:
        return ""
    return getLocaleString("editFieldsChanged", fields=", ".join(labels))


def buildFilePayload(filename, fileBytes):
    return (filename, io.BytesIO(fileBytes))


def guessExtension(contentType, url):
    if contentType:
        ct = contentType.lower()
        for key, ext in (("gif", "gif"), ("jpeg", "jpg"), ("jpg", "jpg"), ("webp", "webp"), ("png", "png"),
                         ("quicktime", "mov"), ("mp4", "mp4"), ("webm", "webm")):
            if key in ct:
                return ext
    urlPart = (url or "").lower().split("?")[0]
    for ext in (".gif", ".png", ".jpg", ".jpeg", ".webp", ".mp4", ".mov", ".webm", ".mkv"):
        if urlPart.endswith(ext):
            return ext.lstrip(".")
    return "bin"


def isRenderableImage(contentType, extension):
    if contentType and contentType.lower().startswith("image/"):
        return "svg" not in contentType.lower()
    return extension in ("gif", "png", "jpg", "jpeg", "webp")


def uniqueFilename(name, usedNames):
    candidate = name
    stem, dot, ext = name.rpartition(".")
    if not dot:
        stem, ext = name, ""
    index = 1
    while candidate in usedNames:
        candidate = f"{stem}_{index}.{ext}" if dot else f"{name}_{index}"
        index += 1
    usedNames.add(candidate)
    return candidate


class LogDispatcher:
    def __init__(self, bot, metricsTracker=None):
        self.bot = bot
        self.logQueue = asyncio.Queue(maxsize=max(1, config.maxLogQueueSize))
        self.downloadSemaphore = asyncio.Semaphore(config.maxParallelDownloads)
        self.metricsTracker = metricsTracker
        self.workerTasks = []
        self.replayTask = None
        self.logChannelId = None
        self.spoolPath = f"{config.baseDir}/log_dead_letters_spool.jsonl"

    def startLoops(self, loop):
        aliveWorkers = [task for task in self.workerTasks if not task.done()]
        if not aliveWorkers:
            self.workerTasks = [loop.create_task(self.logConsumerWorker()) for _ in range(config.logConsumerWorkersCount)]
            for task in self.workerTasks:
                task.add_done_callback(self._onWorkerDone)
        if self.replayTask is None or self.replayTask.done():
            self.replayTask = loop.create_task(self.replayWorker())

    def startWorkers(self, loop):
        self.startLoops(loop)

    def _onWorkerDone(self, task):
        if task.cancelled():
            return
        ex = task.exception()
        if ex:
            logger.error(f"Log consumer worker stopped with error: {str(ex)}", exc_info=ex)

    def _writeSpoolEntry(self, spoolEntry):
        with open(self.spoolPath, "a", encoding="utf-8") as spoolFile:
            spoolFile.write(json.dumps(spoolEntry, ensure_ascii=False) + "\n")

    async def persistLogDeadLetter(self, actionPayload, errorMsg):
        persisted = False
        try:
            dbMgr = getattr(self.bot, "databaseManager", None)
            if dbMgr and dbMgr.writeConn and dbMgr.isReady:
                async with dbMgr.writeLock:
                    cursor = dbMgr.writeConn.cursor()
                    logType = actionPayload.get("logType", "unknown")
                    cursor.execute(
                        "INSERT INTO logDeadLetters (logType, payload, attempts, lastError, createdAt) VALUES (?, ?, ?, ?, ?)",
                        (logType, json.dumps(actionPayload), actionPayload.get("attempts", 1), str(errorMsg), time.time())
                    )
                    dbMgr.writeConn.commit()
                    cursor.close()
                persisted = True
                if self.metricsTracker:
                    self.metricsTracker.incrementDeadLettered()
                logger.critical(f"Persisted dead-letter log payload to DB: {logType}")
        except Exception as ex:
            logger.critical(f"Failed to persist log dead-letter to DB: {str(ex)}")

        if not persisted:
            try:
                spoolEntry = {
                    "logType": actionPayload.get("logType", "unknown"),
                    "payload": actionPayload,
                    "attempts": actionPayload.get("attempts", 1),
                    "lastError": str(errorMsg),
                    "createdAt": time.time()
                }
                await asyncio.to_thread(self._writeSpoolEntry, spoolEntry)
                if self.metricsTracker:
                    self.metricsTracker.incrementDeadLettered()
                logger.critical(f"Spooled dead-letter log payload to disk: {actionPayload.get('logType', 'unknown')}")
            except Exception as spoolEx:
                if self.metricsTracker:
                    self.metricsTracker.incrementDeadLetterPersistFailed()
                logger.critical(f"Disk spool fallback failed for log dead letter: {str(spoolEx)}")

    async def replayDeadLetters(self, limit=20):
        dbMgr = getattr(self.bot, "databaseManager", None)
        if not dbMgr or not dbMgr.writeConn or not dbMgr.isReady:
            return 0
        nowTime = time.time()
        leaseExpiry = nowTime - REPLAY_LEASE_SECONDS
        try:
            async with dbMgr.writeLock:
                cursor = dbMgr.writeConn.cursor()
                cursor.execute(
                    "SELECT id, logType, payload, attempts FROM logDeadLetters WHERE claimedAt < ? AND attempts < ? ORDER BY id ASC LIMIT ?",
                    (leaseExpiry, DEAD_LETTER_MAX_ATTEMPTS, limit)
                )
                rows = cursor.fetchall()
                if rows:
                    claimedIds = [row[0] for row in rows]
                    placeholders = ", ".join(["?"] * len(claimedIds))
                    cursor.execute(f"UPDATE logDeadLetters SET claimedAt = ? WHERE id IN ({placeholders})", [nowTime] + claimedIds)
                    dbMgr.writeConn.commit()
                cursor.execute("DELETE FROM logDeadLetters WHERE createdAt < ?", (nowTime - DLQ_RETENTION_SECONDS,))
                dbMgr.writeConn.commit()
                cursor.close()
        except Exception as readEx:
            logger.error(f"Error reading log dead letters for replay: {str(readEx)}")
            return 0

        replayedCount = 0
        for rowId, logType, payloadStr, attempts in rows:
            try:
                await self.executeLogPipeline(json.loads(payloadStr))
            except asyncio.CancelledError:
                raise
            except Exception as replayErr:
                logger.warning(f"Replaying dead letter {rowId} failed: {str(replayErr)}")
                await self._updateDeadLetterAttempt(rowId, replayErr)
                await asyncio.sleep(2.0)
                continue
            await self._deleteDeadLetter(rowId)
            replayedCount += 1
            await asyncio.sleep(1.0)
        return replayedCount

    async def _deleteDeadLetter(self, rowId):
        dbMgr = self.bot.databaseManager
        async with dbMgr.writeLock:
            cursor = dbMgr.writeConn.cursor()
            cursor.execute("DELETE FROM logDeadLetters WHERE id = ?", (rowId,))
            dbMgr.writeConn.commit()
            cursor.close()

    async def _updateDeadLetterAttempt(self, rowId, error):
        dbMgr = self.bot.databaseManager
        try:
            async with dbMgr.writeLock:
                cursor = dbMgr.writeConn.cursor()
                cursor.execute("UPDATE logDeadLetters SET attempts = attempts + 1, lastError = ?, claimedAt = 0.0 WHERE id = ?", (str(error), rowId))
                dbMgr.writeConn.commit()
                cursor.close()
        except Exception as ex:
            logger.error(f"Failed to update dead letter {rowId}: {str(ex)}")

    async def replayWorker(self):
        while True:
            try:
                await asyncio.sleep(300)
                threshold = max(1, int(self.logQueue.maxsize * 0.20))
                if self.logQueue.qsize() < threshold:
                    await self.replayDeadLetters(limit=10)
                dbMgr = getattr(self.bot, "databaseManager", None)
                if dbMgr is not None and getattr(dbMgr, "isReady", False):
                    await dbMgr.replayDbSpool()
            except asyncio.CancelledError:
                break
            except Exception as workerEx:
                logger.error(f"Error in replayWorker loop: {str(workerEx)}")
                await asyncio.sleep(30)

    async def enqueueLogAction(self, actionPayload, waitSeconds=2.0):
        # shortcut: the scanner passes waitSeconds=0 so a saturated log channel cannot stall a scan;
        # realtime handlers keep a small budget so one 429 retry does not push live evidence to the DLQ
        try:
            if waitSeconds <= 0:
                self.logQueue.put_nowait(actionPayload)
            else:
                await asyncio.wait_for(self.logQueue.put(actionPayload), timeout=waitSeconds)
            if self.metricsTracker:
                self.metricsTracker.updateLogQueue(self.logQueue.qsize())
            return True
        except (asyncio.QueueFull, asyncio.TimeoutError):
            logger.warning("Log queue is full; persisting payload to dead letters")
            if self.metricsTracker:
                self.metricsTracker.incrementQueueDropped()
            await self._persistDeadLetterBounded(actionPayload, "log queue full")
            return False
        except Exception as ex:
            logger.error(f"Error enqueuing log action: {str(ex)}")
            await self._persistDeadLetterBounded(actionPayload, str(ex))
            return False

    async def _persistDeadLetterBounded(self, actionPayload, reason):
        # the DB writer may be busy; never let a dead-letter write stall the producer
        try:
            await asyncio.wait_for(self.persistLogDeadLetter(actionPayload, reason), timeout=0.5)
        except asyncio.TimeoutError:
            if self.metricsTracker:
                self.metricsTracker.incrementDeadLetterPersistFailed()
            logger.critical("Dead-letter write timed out; payload dropped for this event")

    async def logConsumerWorker(self):
        while True:
            actionPayload = None
            try:
                if getattr(self.bot, "watchdog", None):
                    self.bot.watchdog.feedHeartbeat("LogDispatcherWorker")
                try:
                    actionPayload = await asyncio.wait_for(self.logQueue.get(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                try:
                    await self.executeLogPipeline(actionPayload)
                    if self.metricsTracker:
                        self.metricsTracker.updateLogQueue(self.logQueue.qsize())
                except asyncio.CancelledError:
                    raise
                except Exception as pipelineError:
                    logger.error(f"Error in log pipeline: {str(pipelineError)}", exc_info=True)
                    await self.persistLogDeadLetter(actionPayload, pipelineError)
                finally:
                    self.logQueue.task_done()
            except asyncio.CancelledError:
                break
            except Exception as workerError:
                logger.error(f"Error in log consumer worker: {str(workerError)}", exc_info=True)
                await asyncio.sleep(1)

    async def executeLogPipeline(self, payload):
        logType = payload.get("logType")
        channelId = payload.get("channelId")
        if logType in ("singleDelete", "offlineDelete"):
            preloadedReplies = await self.preloadReplyCache([payload["messageData"]])
            await self.processSingleDeletePipeline(channelId, payload["messageData"], preloadedReplies)
        elif logType == "bulkDeleteEvent":
            await self.processBulkDeletePipeline(channelId, payload["messagesList"], payload["reason"])
        elif logType in ("singleEdit", "offlineEdit"):
            await self.processSingleEditPipeline(payload)
        else:
            raise ValueError(f"Unknown log type: {logType!r}")

    async def preloadReplyCache(self, messagesList):
        replyIds = []
        for m in messagesList:
            replyEntry = m.get("replyReference") or {}
            if replyEntry.get("messageId") and replyEntry.get("type") != "forward":
                replyIds.append(replyEntry["messageId"])
        for m in messagesList:
            replyEntry = m.get("replyReference") or {}
            if not m.get("replyContent") and replyEntry.get("messageId") and replyEntry.get("type") != "forward":
                replyIds.append(replyEntry["messageId"])
        if not replyIds:
            return {}
        return await asyncio.to_thread(self.bot.databaseManager.getMessagesBulk, list(set(replyIds)))

    async def downloadAttachmentSafe(self, url):
        async with self.downloadSemaphore:
            if getattr(self.bot, "watchdog", None):
                self.bot.watchdog.feedHeartbeat("LogDispatcherWorker")
            startTime = time.perf_counter()
            try:
                fileBytes = await self.bot.mediaManager.downloadMediaBytes(url)
                if self.metricsTracker:
                    self.metricsTracker.recordDownloadTime(time.perf_counter() - startTime)
                    self.metricsTracker.recordThroughput(1)
                return fileBytes
            except aiohttp.ClientResponseError as responseError:
                if responseError.status in (404, 410):
                    logger.info(f"Attachment expired or missing (HTTP {responseError.status}): {cleanUrlForLog(url)}")
                else:
                    logger.warning(f"HTTP error downloading attachment {cleanUrlForLog(url)}: {responseError.status}")
                return None
            except Exception as dlEx:
                logger.debug(f"Non-critical error downloading attachment {cleanUrlForLog(url)}: {str(dlEx)}")
                return None

    async def resolveLogChannel(self):
        if self.logChannelId:
            cached = self.bot.get_channel(self.logChannelId)
            if cached:
                return cached
            try:
                return await self.bot.fetch_channel(self.logChannelId)
            except Exception:
                self.logChannelId = None
        channel = self.bot.get_channel(config.logChannelId)
        if channel:
            self.logChannelId = channel.id
            return channel
        try:
            channel = await self.bot.fetch_channel(config.logChannelId)
            self.logChannelId = channel.id
            return channel
        except Exception as fetchError:
            logger.error(f"Cannot resolve log channel {config.logChannelId}: {str(fetchError)}")
            return None

    async def processSingleDeletePipeline(self, channelId, msg, replyCache):
        if not isinstance(msg, dict) or not msg.get("messageId"):
            raise ValueError(f"Invalid singleDelete payload: {msg!r}")
        msgId = int(msg["messageId"])
        createdUtc = discord.utils.snowflake_time(msgId)
        sentTimeStr = createdUtc.astimezone().strftime("%d/%m/%Y %H:%M:%S")
        detectTimeStr = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        replyEntry = msg.get("replyReference") or {}
        isForward = isinstance(replyEntry, dict) and replyEntry.get("type") == "forward"
        replyId = replyEntry.get("messageId") if isinstance(replyEntry, dict) and not isForward else None
        forwardBlock = ""
        if isForward:
            snapshot = replyEntry.get("snapshot") or {}
            originId = replyEntry.get("messageId") or getLocaleString("unknown")
            forwardBlock = f"\n\n**{getLocaleString('forwardedFrom')}:** `{originId}`"
            snapshotContent = (snapshot.get("content") or "").strip()
            if snapshotContent:
                forwardBlock += f"\n\n**{getLocaleString('forwardedContent')}:**\n```{escapeFence(snapshotContent[:1500])}```"
        replyContent = None
        if replyId:
            replyData = replyCache.get(replyId)
            replyContent = msg.get("replyContent") or (replyData[9] if replyData else None) or getLocaleString("noDbContent")
            replyContent = replyContent.strip() or getLocaleString("noTextContent")
            if len(replyContent) > 500:
                replyContent = replyContent[:500] + "..."
        isOffline = msg.get("isOffline", False)
        titleText = getLocaleString("msgDeletedOffline") if isOffline else getLocaleString("msgDeleted")
        colorValue = discord.Color.dark_red() if isOffline else discord.Color.red()

        authorIdStr = f"<@{msg['authorId']}> - `{msg['authorId']}`" if msg.get("authorId") else getLocaleString("unknown")
        headerText = (
            f"### {titleText}\n"
            f"**{getLocaleString('author')}:** {msg.get('authorName', '')} ({authorIdStr})\n"
            f"**{getLocaleString('channel')}:** <#{channelId}>\n"
            f"**{getLocaleString('sentTime')}:** {sentTimeStr}\n"
            f"**ID:** `{msgId}`"
        )
        if replyId and not replyContent:
            headerText += f"\n**{getLocaleString('replyTo')}:** `{replyId}`"
        headerText = escapeFence(headerText)

        layoutView = discord.ui.LayoutView(timeout=None)
        container = discord.ui.Container(accent_color=colorValue)
        if msg.get("authorAvatar"):
            container.add_item(discord.ui.Section(discord.ui.TextDisplay(headerText), accessory=discord.ui.Thumbnail(msg["authorAvatar"])))
        else:
            container.add_item(discord.ui.TextDisplay(headerText))

        replyBlock = ""
        if replyId and replyContent:
            replyBlock = f"\n\n**{getLocaleString('replyTo')}:** `{replyId}`\n```{escapeFence(replyContent)}```"
        content = msg.get("content", "") or ""
        footer = f"\n\n-# {getLocaleString('sentTime')}: {detectTimeStr}"
        msgTypeLabel = determineMessageType(content, msg.get("contentTypes"))

        def renderDeleteBody(displayValue):
            rendered = f"**{getLocaleString('msgType')}:** {msgTypeLabel}" + replyBlock + forwardBlock
            if content:
                rendered += f"\n\n**{getLocaleString('content')}:**\n```{displayValue}```"
            else:
                rendered += f"\n\n**{getLocaleString('content')}:** {getLocaleString('noText')}"
            return rendered + footer

        fixedLength = len(headerText) + len(renderDeleteBody(""))
        contentBudget = max(0, MAX_COMPONENT_TEXT - fixedLength - 8)
        escapedContent = escapeFence(content)
        displayContent = escapedContent if len(escapedContent) <= contentBudget else escapedContent[:contentBudget] + "..."
        bodyText = renderDeleteBody(displayContent)
        container.add_item(discord.ui.TextDisplay(bodyText))

        attachmentsList = msg.get("attachments") or []
        contentTypes = []
        if msg.get("contentTypes"):
            try:
                parsed = json.loads(msg["contentTypes"])
                contentTypes = parsed if isinstance(parsed, list) else []
            except Exception:
                contentTypes = []
        downloaded = await asyncio.gather(*[self.downloadAttachmentSafe(url) for url in attachmentsList]) if attachmentsList else []
        usedNames = set()
        validFiles = []
        galleryItems = []
        for index, fileBytes in enumerate(downloaded):
            if not fileBytes:
                continue
            url = attachmentsList[index]
            contentType = contentTypes[index] if index < len(contentTypes) else None
            extension = guessExtension(contentType, url)
            rawName = cleanUrlForLog(url) or f"file_{index}.{extension}"
            if "." not in rawName:
                rawName = f"{rawName}.{extension}"
            filename = uniqueFilename(rawName, usedNames)
            validFiles.append(buildFilePayload(filename, fileBytes))
            if isRenderableImage(contentType, extension) and len(galleryItems) < MAX_FILES_PER_MESSAGE:
                galleryItems.append(filename)
        chunks = self.splitFileChunks(validFiles)
        firstChunkNames = {name for name, _ in chunks[0]} if chunks else set()
        visibleGallery = [name for name in galleryItems if name in firstChunkNames]
        if visibleGallery:
            container.add_item(discord.ui.MediaGallery(*[discord.MediaGalleryItem(f"attachment://{name}") for name in visibleGallery]))
        for filename in firstChunkNames:
            if filename not in visibleGallery:
                container.add_item(discord.ui.File(f"attachment://{filename}"))
        layoutView.add_item(container)
        if not chunks:
            await self.sendChunk(layoutView, [])
        for index, chunk in enumerate(chunks):
            await self.sendChunk(layoutView if index == 0 else None, chunk)

    async def processBulkDeletePipeline(self, channelId, messagesList, reason):
        logReport = [
            getLocaleString("bulkReportHeader", channelId=channelId),
            getLocaleString("bulkReason", reason=reason),
            getLocaleString("bulkDetectTime", time=datetime.now().strftime('%d/%m/%Y %H:%M:%S')) + "\n"
        ]
        reportBudget = max(0, config.maxPayloadBytesLimit - 65536)
        reportSize = 0
        includedCount = 0
        truncatedCount = 0
        for msg in messagesList:
            try:
                msgId = int(msg.get("messageId") or 0)
            except (TypeError, ValueError):
                msgId = 0
            sentTimeStr = discord.utils.snowflake_time(msgId).astimezone().strftime("%d/%m/%Y %H:%M:%S") if msgId else getLocaleString("unknown")
            contentText = msg.get('content') or getLocaleString("empty")
            rowLimit = max(BULK_REPORT_CONTENT_LIMIT, reportBudget // max(1, len(messagesList)))
            if len(contentText) > rowLimit:
                contentText = contentText[:rowLimit] + "..."
            entryLines = [
                getLocaleString("bulkMsgAuthor", time=sentTimeStr, authorId=msg.get('authorId') or getLocaleString("unknown"), name=msg.get('authorName', '')),
                getLocaleString("bulkMsgId", id=msgId if msgId else getLocaleString("unknown")),
                getLocaleString("bulkMsgContent", content=contentText),
            ]
            # FIX 3: replies and attachments stay visible in the report even when the bulk path is used
            replyEntry = msg.get("replyReference") or {}
            if isinstance(replyEntry, dict) and replyEntry.get("messageId"):
                entryLines.append(getLocaleString("bulkMsgReply", id=replyEntry["messageId"]))
            attachmentUrls = [str(url) for url in (msg.get("attachments") or []) if url]
            if attachmentUrls:
                entryLines.append(getLocaleString("bulkMsgAttachments", urls=", ".join(attachmentUrls)))
            entryLines.append("-" * 40)
            entrySize = len("\n".join(entryLines).encode("utf-8")) + 1
            if reportSize + entrySize > reportBudget:
                truncatedCount = len(messagesList) - includedCount
                break
            logReport.extend(entryLines)
            reportSize += entrySize
            includedCount += 1
        if truncatedCount:
            logReport.append(f"... {truncatedCount} more messages omitted to stay within the upload limit")
        reportBytes = "\n".join(logReport).encode("utf-8")

        layoutView = discord.ui.LayoutView(timeout=None)
        container = discord.ui.Container(accent_color=discord.Color.dark_magenta())
        currentTimeStr = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        descText = getLocaleString("bulkDesc", count=len(messagesList), channelId=channelId, reason=reason)
        container.add_item(discord.ui.TextDisplay(f"### {getLocaleString('bulkTitle')}\n\n{descText}\n\n-# {getLocaleString('sentTime')}: {currentTimeStr}"))
        reportName = f"bulk_delete_{channelId}.txt"
        container.add_item(discord.ui.File(f"attachment://{reportName}"))
        layoutView.add_item(container)
        sent = await self.sendLogWithRetry(view=layoutView, filePayloads=[buildFilePayload(reportName, reportBytes)])
        if not sent:
            raise RuntimeError(f"Failed to deliver bulk delete log for channel {channelId}")

    async def processSingleEditPipeline(self, payload):
        if not isinstance(payload, dict) or not payload.get("messageId"):
            raise ValueError(f"Invalid edit payload: {payload!r}")
        msgId = int(payload["messageId"])
        sentTimeStr = discord.utils.snowflake_time(msgId).astimezone().strftime("%d/%m/%Y %H:%M:%S")
        currentTimeStr = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        isOffline = payload.get("logType") == "offlineEdit"
        titleText = getLocaleString("msgEdited")
        if isOffline:
            titleText = f"{titleText} (Offline)"
        colorValue = discord.Color.dark_orange() if isOffline else discord.Color.orange()

        authorIdStr = f"<@{payload['authorId']}> - `{payload['authorId']}`" if payload.get("authorId") else getLocaleString("unknown")
        headerText = (
            f"### {titleText}\n"
            f"**{getLocaleString('author')}:** {payload.get('authorName', '')} ({authorIdStr})\n"
            f"**{getLocaleString('channel')}:** <#{payload.get('channelId')}>\n"
            f"**{getLocaleString('sentTime')}:** {sentTimeStr}\n"
            f"**ID:** `{msgId}`"
        )
        layoutView = discord.ui.LayoutView(timeout=None)
        container = discord.ui.Container(accent_color=colorValue)
        if payload.get("authorAvatar"):
            container.add_item(discord.ui.Section(discord.ui.TextDisplay(escapeFence(headerText)), accessory=discord.ui.Thumbnail(payload["authorAvatar"])))
        else:
            container.add_item(discord.ui.TextDisplay(escapeFence(headerText)))

        oldText = escapeFence(payload.get("oldContent") or "")
        newText = escapeFence(payload.get("newContent") or "")
        changedNote = describeChangedFields(payload.get("changedFields"))
        footer = f"\n\n-# {getLocaleString('sentTime')}: {currentTimeStr}"

        contentUnchanged = oldText == newText

        def renderEditBody(oldValue, newValue):
            rendered = f"**{getLocaleString('msgType')}:** {determineMessageType(payload.get('newContent') or '', payload.get('contentTypes'))}"
            if contentUnchanged:
                rendered += f"\n\n**{getLocaleString('content')}:** {getLocaleString('contentUnchanged')}"
            else:
                rendered += f"\n\n**{getLocaleString('beforeEdit')}:**\n```{oldValue or getLocaleString('empty')}```"
                rendered += f"\n\n**{getLocaleString('afterEdit')}:**\n```{newValue or getLocaleString('empty')}```"
            if changedNote:
                rendered += f"\n\n{changedNote}"
            return rendered + footer

        fixedLength = len(renderEditBody("", "")) + len(headerText)
        perFieldBudget = max(0, (MAX_COMPONENT_TEXT - fixedLength - 8) // 2)
        displayOld = oldText if len(oldText) <= perFieldBudget else oldText[:perFieldBudget] + "..."
        displayNew = newText if len(newText) <= perFieldBudget else newText[:perFieldBudget] + "..."
        bodyText = renderEditBody(displayOld, displayNew)
        container.add_item(discord.ui.TextDisplay(bodyText))
        layoutView.add_item(container)
        sent = await self.sendLogWithRetry(view=layoutView)
        if not sent:
            raise RuntimeError(f"Failed to deliver edit log for message {msgId}")

    def splitFileChunks(self, validFiles):
        chunks = []
        currentChunk = []
        currentSize = 0
        for filename, buffer in validFiles:
            size = len(buffer.getbuffer())
            if currentChunk and (len(currentChunk) >= MAX_FILES_PER_MESSAGE or (currentSize + size) > config.maxPayloadBytesLimit):
                chunks.append(currentChunk)
                currentChunk = []
                currentSize = 0
            currentChunk.append((filename, buffer))
            currentSize += size
        if currentChunk:
            chunks.append(currentChunk)
        return chunks

    async def sendChunk(self, view, filePayloads):
        if not await self.sendLogWithRetry(view=view, filePayloads=filePayloads):
            raise RuntimeError("Failed to deliver log chunk")

    async def sendLogWithRetry(self, view=None, filePayloads=None):
        logChannel = await self.resolveLogChannel()
        if not logChannel:
            return False
        allowedMentions = discord.AllowedMentions.none()
        for attempt in range(3):
            if getattr(self.bot, "watchdog", None):
                self.bot.watchdog.feedHeartbeat("LogDispatcherWorker")
            try:
                files = [discord.File(io.BytesIO(payload.getvalue()), filename=name) for name, payload in filePayloads] if filePayloads else None
                sendKwargs = {"allowed_mentions": allowedMentions, "silent": True}
                if files:
                    sendKwargs["files"] = files
                if view:
                    sendKwargs["view"] = view
                sendStart = time.perf_counter()
                await asyncio.wait_for(logChannel.send(**sendKwargs), timeout=15)
                if self.metricsTracker:
                    self.metricsTracker.recordSendLatency(time.perf_counter() - sendStart)
                return True
            except discord.Forbidden:
                logger.error("Permanent error: missing permissions to send log messages")
                return False
            except discord.NotFound:
                logger.error("Permanent error: log channel not found")
                self.logChannelId = None
                return False
            except discord.HTTPException as httpEx:
                if httpEx.status in (400, 401, 403, 404):
                    logger.error(f"Permanent HTTP error {httpEx.status}; aborting retry loop")
                    return False
                if self.metricsTracker:
                    self.metricsTracker.incrementRetry()
                await asyncio.sleep(1.5 ** attempt)
            except (asyncio.TimeoutError, aiohttp.ClientError) as transientError:
                if self.metricsTracker:
                    self.metricsTracker.incrementRetry()
                logger.warning(f"Transient network exception ({str(transientError)}); retrying ({attempt + 1}/3)")
                await asyncio.sleep(1.5 ** attempt)
            except Exception as ex:
                if self.metricsTracker:
                    self.metricsTracker.incrementRetry()
                logger.warning(f"Unexpected transmission exception ({str(ex)}); retrying ({attempt + 1}/3)")
                await asyncio.sleep(1.5 ** attempt)
        return False

    async def flushAndClose(self):
        logger.info("Joining log queue")
        try:
            await asyncio.wait_for(self.logQueue.join(), timeout=30.0)
        except asyncio.TimeoutError:
            logger.warning(f"Log queue drain timed out; {self.logQueue.qsize()} items unprocessed")
        for task in self.workerTasks:
            if task.done():
                continue
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        if self.replayTask and not self.replayTask.done():
            self.replayTask.cancel()
            try:
                await self.replayTask
            except (asyncio.CancelledError, Exception):
                pass
        logger.info("Log dispatcher workers stopped cleanly")
