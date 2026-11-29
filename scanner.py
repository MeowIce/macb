import discord
import asyncio
import logging
import shutil
import sys
import time
import unicodedata
import json
from datetime import datetime, timezone
import config
from localization import getLocaleString
from build_info import describeBuild
from message_fields import (
    buildReplyRef,
    cleanAttachmentUrl,
    collectAttachments,
    extractMessageTuple,
)
import gc

logger = logging.getLogger("MacbLogger")

EDIT_COMPARE_CHUNK = 250
FULL_SWEEP_INTERVAL_SECONDS = 24 * 3600
RECENT_WINDOW_LIMIT = 100
HISTORY_PAGE_SIZE = 200
MAX_MESSAGES_PER_CHANNEL_SCAN = config.maxMessagesPerChannelScan
MAX_SCAN_WORKERS = 40
DELTA_RECONCILE_INTERVAL_SECONDS = 6 * 3600
OFFLINE_DELETE_CARD_THRESHOLD = 10
OFFLINE_DELETE_FLUSH_BATCH = 500
OFFLINE_DELETE_MEDIA_CARD_CAP = 20
SCAN_PAGES_PER_BOOT = config.scanPagesPerBoot
STATUS_LINE_WIDTH = 150
ACTIVE_STATUS_LIMIT = 3
DONE_LINE_LINGER_SECONDS = 5.0
PLAIN_STATUS_INTERVAL_SECONDS = 30.0


# shortcut: edit detection covers text, attachments, contentTypes and reply; stickers/embeds are refreshed by the upsert path when a message is re-saved
# shortcut: a partial sweep can only prove absence inside the fetched window; the 24h full sweep closes the gap


def extractScanTuple(msg, channel, updatedAt):
    return extractMessageTuple(msg, channel, updatedAt)

def compareMessage(dbRow, msg):
    dbContent, dbAttachmentsRaw, dbReplyRefRaw, dbContentTypesRaw = dbRow[9], dbRow[10], dbRow[13], dbRow[15]
    try:
        cleanDbAtts = [cleanAttachmentUrl(u) for u in (json.loads(dbAttachmentsRaw) if dbAttachmentsRaw else [])]
    except Exception:
        cleanDbAtts = []
    currentAttachments = collectAttachments(msg)
    cleanCurrentAtts = [cleanAttachmentUrl(url) for url, _ in currentAttachments]
    try:
        dbTypes = json.loads(dbContentTypesRaw) if dbContentTypesRaw else []
    except Exception:
        dbTypes = []
    currentTypes = [contentType for _, contentType in currentAttachments]
    try:
        dbReplyEntry = json.loads(dbReplyRefRaw) if dbReplyRefRaw else {}
    except Exception:
        dbReplyEntry = {}
    dbReplyId = dbReplyEntry.get("messageId") if isinstance(dbReplyEntry, dict) else None
    dbReplyType = dbReplyEntry.get("type") if isinstance(dbReplyEntry, dict) else None
    currentRef = buildReplyRef(msg)
    currentReplyId = currentRef.get("messageId")
    currentReplyType = currentRef.get("type")
    changed = []
    if (dbContent if dbContent is not None else "") != (msg.content if msg.content is not None else ""):
        changed.append("content")
    if cleanDbAtts != cleanCurrentAtts:
        changed.append("attachments")
    if dbTypes != currentTypes:
        changed.append("contentTypes")
    if (dbReplyId, dbReplyType) != (currentReplyId, currentReplyType):
        changed.append("reply")
    if dbReplyType == "forward" or currentReplyType == "forward":
        if (dbReplyEntry.get("snapshot") or {}) != (currentRef.get("snapshot") or {}):
            if "reply" not in changed:
                changed.append("reply")
    return changed


def displayWidth(text):
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in text)

def terminalWidth():
    try:
        return max(40, shutil.get_terminal_size().columns)
    except Exception:
        return STATUS_LINE_WIDTH

def statusParts(scanner):
    parts = []
    for channelId, (name, count) in list(scanner.activeChannels.items())[:ACTIVE_STATUS_LIMIT]:
        parts.append(getLocaleString("channelScanStartLog", name=name, id=channelId, count=count))
    hidden = len(scanner.activeChannels) - ACTIVE_STATUS_LIMIT
    if hidden > 0:
        parts.append(getLocaleString("scanStatusMoreChannels", count=hidden))
    if scanner.lastDone and time.perf_counter() - scanner.lastDoneAt <= DONE_LINE_LINGER_SECONDS:
        name, channelId, count, seconds = scanner.lastDone
        parts.append(getLocaleString("channelScanDoneLog", name=name, id=channelId, count=count, seconds=f"{seconds:.2f}"))
    return parts

def clipText(text, limit):
    if displayWidth(text) <= limit:
        return text
    out = ""
    for ch in str(text):
        if displayWidth(out + ch) > limit - 1:
            break
        out += ch
    return out + "\u2026"

def statusLine(scanner, completed, total, count, speed):
    totals = getLocaleString("scanTotals", completed=completed, total=total, count=count, speed=speed)
    if not sys.stdout.isatty():
        return getLocaleString("channelsProgressStr", completed=completed, total=total, count=count, speed=speed).lstrip("\r")
    budget = terminalWidth() - 1
    entries = list(scanner.activeChannels.items())
    doneText = ""
    if scanner.lastDone and time.perf_counter() - scanner.lastDoneAt <= DONE_LINE_LINGER_SECONDS:
        name, channelId, doneCount, seconds = scanner.lastDone
        doneText = getLocaleString("channelScanDoneLog", name=name, id=channelId, count=doneCount, seconds=f"{seconds:.2f}")
    def channelPart(channelId, name, channelCount):
        return getLocaleString("channelScanStartLog", name=name, id=channelId, count=channelCount)

    def build(done, shown, hidden, includeTotals=True):
        parts = ([done] if done else []) + shown
        if hidden > 0:
            parts = parts + [getLocaleString("scanStatusMoreChannels", count=hidden)]
        if includeTotals:
            parts.append(totals)
        return " | ".join(part for part in parts if part)

    limit = min(len(entries), ACTIVE_STATUS_LIMIT)
    for includeTotals in (True, False):
        for showDone in (True, False):
            for shown in range(limit, -1, -1):
                shownParts = [channelPart(channelId, name, channelCount) for channelId, (name, channelCount) in entries[:shown]]
                line = build(doneText if showDone else "", shownParts, len(entries) - shown, includeTotals)
                if displayWidth(line) <= budget:
                    return line
    return clipText(totals, budget)

class StartupScanner:
    def __init__(self, bot):
        self.bot = bot
        self.totalChannels = 0
        self.channelsCompleted = 0
        self.startTime = 0.0
        self.activeChannels = {}
        self.lastDone = None
        self.lastDoneAt = 0.0

    async def collectChannels(self, guild):
        skipIds = {config.logChannelId}
        textChannels = [
            ch for ch in guild.text_channels
            if ch.id not in skipIds and ch.permissions_for(guild.me).read_message_history
        ]
        # guild.threads only holds OPEN threads: discord removes a thread from the guild cache the
        # moment it is archived, so closed threads are never scanned and cost zero requests.
        scanTargets = list(textChannels)
        for thread in guild.threads:
            try:
                if thread.permissions_for(guild.me).read_message_history:
                    scanTargets.append(thread)
            except Exception:
                continue
        return scanTargets

    async def executeScan(self, guild):
        startTime = time.perf_counter()
        self.startTime = startTime
        self.bot.isScanning = True
        await self.bot.updateBotPresence(isSyncing=True)
        if guild.me is None:
            logger.warning("Guild member cache not ready; skipping startup scan this boot")
            self.bot.isScanning = False
            await self.bot.updateBotPresence(0)
            return

        oldestId, latestMessagesMap = await asyncio.to_thread(self.bot.databaseManager.getStartupMetadata)
        if latestMessagesMap is None:
            logger.critical("Could not read startup metadata; skipping scan instead of treating the database as empty")
            self.bot.isScanning = False
            return
        isFirstScan = not latestMessagesMap
        print(getLocaleString("loadingDbFirst") if isFirstScan else getLocaleString("loadingDbSync"))

        if oldestId:
            try:
                self.bot.globalOldestDate = datetime.fromtimestamp((int(oldestId) >> 22) / 1000 + 1420070400, tz=timezone.utc)
            except Exception:
                pass

        textChannels = await self.collectChannels(guild)
        self.bot.totalCachedMessages = 0
        self.bot.currentBootScanned = 0
        self.bot.skippedChannels = 0
        self.totalChannels = len(textChannels)
        threadCount = sum(1 for ch in textChannels if isinstance(ch, discord.Thread))
        scannable = sum(1 for ch in textChannels if hasattr(ch, "history"))
        logger.info(
            f"Startup scan build {describeBuild()} targets {self.totalChannels} units "
            f"({threadCount} threads, {self.totalChannels - threadCount} channels, {scannable} scannable)"
        )
        if scannable != self.totalChannels:
            logger.warning(
                f"{self.totalChannels - scannable} scan targets have no history() and will be skipped"
            )
        self.channelsCompleted = 0

        channelQueue = asyncio.Queue()
        for channel in textChannels:
            channelQueue.put_nowait(channel)

        scanSemaphore = asyncio.Semaphore(config.maxParallelScans)
        workerCount = max(1, min(config.maxParallelScans, MAX_SCAN_WORKERS))
        scanDoneEvent = asyncio.Event()

        lastPlainAt = 0.0

        async def progressTicker():
            while not scanDoneEvent.is_set():
                elapsed = max(time.perf_counter() - startTime, 0.001)
                speed = self.bot.currentBootScanned / elapsed
                line = statusLine(self, self.channelsCompleted, self.totalChannels, self.bot.currentBootScanned, speed)
                if sys.stdout.isatty():
                    padding = max(0, terminalWidth() - 1 - displayWidth(line))
                    print(f"\r{line}{' ' * padding}", end="", flush=True)
                elif time.perf_counter() - lastPlainAt >= PLAIN_STATUS_INTERVAL_SECONDS:
                    lastPlainAt = time.perf_counter()
                    print(line, flush=True)
                try:
                    await asyncio.wait_for(scanDoneEvent.wait(), timeout=0.25)
                except asyncio.TimeoutError:
                    pass

        tickerTask = asyncio.create_task(progressTicker())

        async def worker():
            while True:
                try:
                    channel = channelQueue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    async with scanSemaphore:
                        await self.scanChannelAdaptive(channel, latestMessagesMap.get(channel.id))
                finally:
                    channelQueue.task_done()

        workers = [asyncio.create_task(worker()) for _ in range(workerCount)]
        try:
            results = await asyncio.gather(*workers, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    logger.error(f"Scan worker failed: {str(result)}")
        finally:
            scanDoneEvent.set()
            try:
                await tickerTask
            except Exception:
                pass

        elapsed = max(time.perf_counter() - startTime, 0.001)
        speed = self.bot.currentBootScanned / elapsed
        finalLine = statusLine(self, self.channelsCompleted, self.totalChannels, self.bot.currentBootScanned, speed)
        if sys.stdout.isatty():
            padding = max(0, terminalWidth() - 1 - displayWidth(finalLine))
            print(f"\r{finalLine}{' ' * padding}")
        else:
            print(finalLine)
        self.bot.totalScanTimeStr = f"{time.perf_counter() - startTime:.2f}"
        self.bot.isScanning = False
        self.bot.scanComplete = True

        newOldestId = await asyncio.to_thread(self.bot.databaseManager.getOldestMessageDate)
        self.bot.globalOldestDate = (
            datetime.fromtimestamp((int(newOldestId) >> 22) / 1000 + 1420070400, tz=timezone.utc) if newOldestId else None
        )
        self.bot.totalCachedMessages = await asyncio.to_thread(self.bot.databaseManager.getTotalMessageCount)
        await self.bot.updateBotPresence(self.bot.totalCachedMessages)

        print(getLocaleString("scanCompleteFirstStr" if isFirstScan else "scanCompleteSyncStr", count=self.bot.currentBootScanned, time=self.bot.totalScanTimeStr))
        if getattr(self.bot, "skippedChannels", 0):
            print(f"Skipped {self.bot.skippedChannels} unchanged channels without any API request")
        oldestDateText = self.bot.globalOldestDate.astimezone().strftime("%d/%m/%Y %H:%M:%S") if self.bot.globalOldestDate else getLocaleString("empty")
        print(getLocaleString("oldestMsgStr", date=oldestDateText))
        print()
        gc.collect()


    async def flushBatch(self, channel, batch):
        if not batch:
            return
        saved = await self.bot.databaseManager.enqueueAction("bulkSave", list(batch))
        if not saved:
            logger.error(f"Scan save dropped for channel {channel.id} ({len(batch)} messages)")
        batch.clear()

    async def scanChannelAdaptive(self, channel, maxLocalId):
        channelStart = time.perf_counter()
        channelMessages = 0
        scanAnnounced = False
        channelName = ""
        try:
            if not hasattr(channel, "history"):
                logger.debug(f"Skipping non-scannable channel type {type(channel).__name__} ({channel.id})")
                return
            scanStates = await asyncio.to_thread(self.bot.databaseManager.getChannelScanStates)
            lastSweep, resumeBeforeId, lastSeenMessageId, lastCheckAt = scanStates.get(channel.id, (0.0, 0, 0, 0.0))
            # a channel with no cached row yet has never been scanned: read its full history once,
            # then only the delta. The 24h sweep is what re-checks old rows for edits/deletes.
            neverScanned = maxLocalId is None
            doFullSweep = neverScanned or (time.time() - lastSweep) >= FULL_SWEEP_INTERVAL_SECONDS
            scanStartedAt = time.time()
            currentLastMessageId = getattr(channel, "last_message_id", None) or 0
            # shortcut: an unchanged channel skips requests until its next reconciliation window, so a
            # deletion or edit that happened while offline is still found without reading the whole channel
            reconcileDue = (time.time() - lastCheckAt) >= DELTA_RECONCILE_INTERVAL_SECONDS
            if (
                not doFullSweep
                and not reconcileDue
                and lastSeenMessageId
                and currentLastMessageId
                and currentLastMessageId == lastSeenMessageId
            ):
                self.bot.skippedChannels = getattr(self.bot, "skippedChannels", 0) + 1
                return
            scanAnnounced = True
            channelName = getattr(channel, "name", "")
            self.activeChannels[channel.id] = (channelName, 0)
            truncated = False
            resumeCursor = resumeBeforeId if doFullSweep and resumeBeforeId else 0
            fetchedIds = set()
            saveBatch = []
            compareBatch = []
            offlineEdits = []

            fetchedThisBoot = 0
            pagesDone = 0
            # resume within the SAME boot: a capped channel continues from its cursor until the
            # per-channel budget is exhausted across pages, so a 20k channel finishes without restarts
            while True:
                if doFullSweep and resumeCursor:
                    historySource = channel.history(limit=None, oldest_first=False, before=discord.Object(id=resumeCursor))
                elif doFullSweep:
                    historySource = channel.history(limit=None, oldest_first=False)
                else:
                    historySource = channel.history(limit=RECENT_WINDOW_LIMIT, oldest_first=False)
                pageExhausted = True
                scannedThisPage = 0
                async for msg in historySource:
                    # the cap counts every fetched message, bot messages included: a feed or relay channel
                    # is otherwise unbounded because bot messages are skipped without counting
                    scannedThisPage += 1
                    fetchedThisBoot += 1
                    overCap = scannedThisPage > MAX_MESSAGES_PER_CHANNEL_SCAN
                    if overCap:
                        # the boundary message is saved before the cursor moves past it, otherwise the
                        # next page (before=msg.id) would skip it forever
                        truncated = True
                        resumeCursor = msg.id
                        pageExhausted = False
                        pagesDone += 1
                    if msg.author.bot:
                        continue
                    if self.bot.globalOldestDate is None or msg.created_at < self.bot.globalOldestDate:
                        self.bot.globalOldestDate = msg.created_at
                    fetchedIds.add(msg.id)
                    if self.bot.botEvents.isLiveMessage(msg.id):
                        continue
                    channelMessages += 1
                    self.activeChannels[channel.id] = (channelName, channelMessages)
                    self.bot.currentBootScanned += 1
                    if maxLocalId is not None and msg.id <= maxLocalId:
                        compareBatch.append(msg)
                        if len(compareBatch) >= EDIT_COMPARE_CHUNK:
                            offlineEdits.extend(await self.compareChunk(compareBatch, scanStartedAt))
                            compareBatch.clear()
                        continue
                    saveBatch.append(extractScanTuple(msg, channel, self.bot.databaseManager.nextStamp()))
                    if len(saveBatch) >= config.scanChunkSize:
                        await self.flushBatch(channel, saveBatch)
                    if overCap:
                        break
                if pageExhausted:
                    # the channel ran out of history this boot: the sweep is complete, clear the cursor
                    truncated = False
                    resumeCursor = 0
                    break
                if not doFullSweep:
                    break
                if fetchedThisBoot >= MAX_MESSAGES_PER_CHANNEL_SCAN * SCAN_PAGES_PER_BOOT:
                    break
            if truncated:
                logger.info(
                    f"Channel {channel.id}: stopped after {fetchedThisBoot} messages in {pagesDone + 1} pages "
                    f"(cap {MAX_MESSAGES_PER_CHANNEL_SCAN}/page, {SCAN_PAGES_PER_BOOT} pages per boot); "
                    "resuming from the cursor next boot"
                )

            if maxLocalId is not None:
                async for msg in channel.history(after=discord.Object(id=maxLocalId), limit=None, oldest_first=True):
                    if msg.author.bot or msg.id in fetchedIds:
                        continue
                    if self.bot.botEvents.isLiveMessage(msg.id):
                        continue
                    channelMessages += 1
                    self.activeChannels[channel.id] = (channelName, channelMessages)
                    fetchedIds.add(msg.id)
                    self.bot.currentBootScanned += 1
                    if self.bot.globalOldestDate is None or msg.created_at < self.bot.globalOldestDate:
                        self.bot.globalOldestDate = msg.created_at
                    saveBatch.append(extractScanTuple(msg, channel, self.bot.databaseManager.nextStamp()))
                    if len(saveBatch) >= config.scanChunkSize:
                        await self.flushBatch(channel, saveBatch)

            await self.flushBatch(channel, saveBatch)
            offlineEdits.extend(await self.compareChunk(compareBatch, scanStartedAt))
            compareBatch.clear()

            if offlineEdits:
                self.bot.hourlyEditedMessages += len(offlineEdits)
                self.bot.totalEditedMessages += len(offlineEdits)

            nextSweepAt = (time.time() if not truncated else lastSweep) if doFullSweep else lastSweep
            reconciled = True
            if maxLocalId is None:
                await self.bot.databaseManager.saveChannelScanStates(
                    [(channel.id, nextSweepAt, resumeCursor if truncated else 0,
                      currentLastMessageId or lastSeenMessageId, time.time())]
                )
                return

            pendingDeletes = []
            cursorId = 0
            while True:
                rows = await asyncio.to_thread(
                    self.bot.databaseManager.getChannelRowsAfter, channel.id, cursorId, 500
                )
                if rows is None:
                    logger.critical(f"Could not read cached rows for channel {channel.id}; skipping delete reconciliation")
                    reconciled = False
                    break
                if not rows:
                    break
                for row in rows:
                    rowId = row[0]
                    cursorId = max(cursorId, rowId)
                    if rowId in fetchedIds or self.bot.botEvents.isLiveMessage(rowId):
                        continue
                    # shortcut: after a partial (recent-window) sweep only ids inside the fetched range are provably absent; upgrade with a full sweep when delete coverage matters
                    if not doFullSweep and (not fetchedIds or rowId < min(fetchedIds)):
                        continue
                    pendingDeletes.append({
                        "messageId": rowId,
                        "authorId": row[1],
                        "authorName": row[2],
                        "authorAvatar": row[3],
                        "content": row[4],
                        "attachments": json.loads(row[5]) if row[5] else [],
                        "replyReference": json.loads(row[6]) if row[6] else {},
                        "replyContent": row[7],
                        "contentTypes": row[8],
                        "isOffline": True
                    })
                if len(pendingDeletes) >= OFFLINE_DELETE_FLUSH_BATCH:
                    await self.dispatchDeleteBatch(channel, pendingDeletes)
                    pendingDeletes = []
            await self.dispatchDeleteBatch(channel, pendingDeletes)
            await self.bot.databaseManager.saveChannelScanStates(
                [(channel.id, nextSweepAt, resumeCursor if truncated else 0,
                  (currentLastMessageId or lastSeenMessageId) if reconciled else lastSeenMessageId,
                  time.time() if reconciled else lastCheckAt)]
            )
        except discord.Forbidden:
            logger.warning(f"Forbidden to read history for channel {channel.id}; skipping scan")
        except Exception as scanEx:
            logger.error(f"Error scanning channel history for {channel.id}: {str(scanEx)}")
        finally:
            if scanAnnounced:
                self.activeChannels.pop(channel.id, None)
                self.lastDone = (channelName, channel.id, channelMessages, time.perf_counter() - channelStart)
                self.lastDoneAt = time.perf_counter()
            self.channelsCompleted += 1

    async def compareChunk(self, messages, scanStartedAt):
        if not messages:
            return []
        rows = await asyncio.to_thread(
            self.bot.databaseManager.getMessagesBulk, [msg.id for msg in messages]
        )
        edits = []
        for msg in messages:
            dbRow = rows.get(msg.id)
            if not dbRow:
                continue
            if self.bot.botEvents.isLiveMessage(msg.id):
                continue
            if dbRow[16] is not None and dbRow[16] > scanStartedAt:
                continue
            changed = compareMessage(dbRow, msg)
            if not changed:
                continue
            edits.append(msg.id)
            collectedAttachments = collectAttachments(msg)
            await self.bot.databaseManager.enqueueAction(
                "updateFields",
                (msg.id, {
                    "content": msg.content,
                    "attachments": json.dumps([url for url, _ in collectedAttachments]),
                    "contentTypes": json.dumps([contentType for _, contentType in collectedAttachments]),
                    "replyReference": json.dumps(buildReplyRef(msg)),
                    "updatedAt": self.bot.databaseManager.nextStamp()
                })
            )
            await self.bot.logDispatcher.enqueueLogAction({
                "logType": "offlineEdit",
                "channelId": msg.channel.id,
                "messageId": msg.id,
                "authorId": msg.author.id,
                "authorName": msg.author.name,
                "authorAvatar": msg.author.display_avatar.url if msg.author.display_avatar else "",
                "oldContent": dbRow[9] if dbRow[9] is not None else "",
                "newContent": msg.content if msg.content is not None else "",
                "contentTypes": json.dumps([att.content_type for att in msg.attachments]),
                "changedFields": changed
            }, waitSeconds=0)
        return edits

    async def dispatchDeleteBatch(self, channel, deletes):
        if not deletes:
            return
        # a small batch keeps full detail; a mass purge becomes one summary card plus a report file,
        # which is the only way to stay inside the log channel's 5-per-5s bucket. Messages that carry
        # media still get individual cards up to a cap, so attachment preservation survives the batching.
        saved = await self.bot.databaseManager.enqueueAction("bulkDelete", [d["messageId"] for d in deletes])
        if not saved:
            logger.error(f"Offline delete batch not persisted for channel {channel.id} ({len(deletes)} messages)")
        if len(deletes) >= OFFLINE_DELETE_CARD_THRESHOLD:
            mediaDeletes = [d for d in deletes if d.get("attachments")][:OFFLINE_DELETE_MEDIA_CARD_CAP]
            mediaIds = {d["messageId"] for d in mediaDeletes}
            remaining = [d for d in deletes if d["messageId"] not in mediaIds]
            if remaining:
                await self.bot.logDispatcher.enqueueLogAction({
                    "logType": "bulkDeleteEvent",
                    "channelId": channel.id,
                    "messagesList": remaining,
                    "reason": getLocaleString("bulkOfflineReason")
                }, waitSeconds=0)
            cards = mediaDeletes
        else:
            cards = deletes
        for item in cards:
            await self.bot.logDispatcher.enqueueLogAction({
                "logType": "offlineDelete",
                "channelId": channel.id,
                "messageData": item
            }, waitSeconds=0)
        if saved:
            self.bot.hourlyDeletedMessages += len(deletes)
            self.bot.totalDeletedMessages += len(deletes)
