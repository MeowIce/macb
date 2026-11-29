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
PLAIN_STATUS_INTERVAL_SECONDS = 30.0
SCROLL_FRAME_INTERVAL_SECONDS = 5.0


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

def terminalHeight():
    try:
        return max(5, shutil.get_terminal_size().lines)
    except Exception:
        return 25

def clipText(text, limit):
    if displayWidth(text) <= limit:
        return text
    out = ""
    for ch in str(text):
        if displayWidth(out + ch) > limit - 3:
            break
        out += ch
    return out + "\u2026"

def slotText(entry):
    if not entry:
        return getLocaleString("channelScanIdleLog")
    if entry["done"]:
        return getLocaleString(
            "channelScanDoneLog",
            name=entry["name"],
            id=entry["id"],
            count=entry["count"],
            seconds=f"{entry['seconds']:.2f}",
        )
    return getLocaleString(
        "channelScanStartLog",
        name=entry["name"],
        id=entry["id"],
        count=entry["count"],
    )

def slotRank(entry):
    if not entry:
        return 2
    return 1 if entry["done"] else 0

def slotLines(scanner):
    # finished slots sink below the running ones so the live rows stay on screen
    ordered = sorted(range(scanner.slotCount), key=lambda slot: (slotRank(scanner.slots.get(slot)), slot))
    return [
        getLocaleString("scanSlotLine", slot=slot, text=slotText(scanner.slots.get(slot)))
        for slot in ordered
    ]

def statusLines(scanner, completed, total, count, speed):
    width = terminalWidth() - 1
    lines = [clipText(line, width) for line in slotLines(scanner)]
    lines.append(clipText(getLocaleString("scanTotals", completed=completed, total=total, count=count, speed=speed), width))
    return lines

class StatusBlock:
    def __init__(self):
        self.drawn = 0
        self.lastScrollAt = 0.0

    def draw(self, lines, force=False):
        if not sys.stdout.isatty():
            return
        width = terminalWidth() - 1
        rows = terminalHeight()
        if max(len(lines), self.drawn) < rows:
            buffer = [f"\x1b[{self.drawn}A"] if self.drawn else []
            for line in lines:
                clipped = clipText(line, width)
                buffer.append(f"\r{clipped}{' ' * max(0, width - displayWidth(clipped))}\n")
            sys.stdout.write("".join(buffer))
            sys.stdout.flush()
            self.drawn = len(lines)
            return
        # a block taller than the window cannot be rewound without scrolling history away, so it is
        # printed as a fresh frame on a throttle instead of corrupting the redraw
        now = time.perf_counter()
        if not force and now - self.lastScrollAt < SCROLL_FRAME_INTERVAL_SECONDS:
            return
        self.lastScrollAt = now
        self.drawn = 0
        sys.stdout.write("".join(f"{clipText(line, width)}\n" for line in lines))
        sys.stdout.flush()

class StartupScanner:
    def __init__(self, bot):
        self.bot = bot
        self.totalChannels = 0
        self.channelsCompleted = 0
        self.startTime = 0.0
        self.slotCount = 0
        self.slots = {}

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
        self.slotCount = min(workerCount, self.totalChannels)
        self.slots = {}
        statusBlock = StatusBlock()

        lastPlainAt = 0.0

        async def progressTicker():
            nonlocal lastPlainAt
            while not scanDoneEvent.is_set():
                elapsed = max(time.perf_counter() - startTime, 0.001)
                speed = self.bot.currentBootScanned / elapsed
                lines = statusLines(self, self.channelsCompleted, self.totalChannels, self.bot.currentBootScanned, speed)
                statusBlock.draw(lines)
                if not sys.stdout.isatty() and time.perf_counter() - lastPlainAt >= PLAIN_STATUS_INTERVAL_SECONDS:
                    lastPlainAt = time.perf_counter()
                    print(lines[-1], flush=True)
                try:
                    await asyncio.wait_for(scanDoneEvent.wait(), timeout=0.25)
                except asyncio.TimeoutError:
                    pass

        tickerTask = asyncio.create_task(progressTicker())

        async def worker(slot):
            while True:
                try:
                    channel = channelQueue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    async with scanSemaphore:
                        await self.scanChannelAdaptive(channel, latestMessagesMap.get(channel.id), slot)
                finally:
                    channelQueue.task_done()

        workers = [asyncio.create_task(worker(slot)) for slot in range(workerCount)]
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
        finalLines = statusLines(self, self.channelsCompleted, self.totalChannels, self.bot.currentBootScanned, speed)
        if sys.stdout.isatty():
            statusBlock.draw(finalLines, force=True)
        else:
            print(finalLines[-1])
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

    async def scanChannelAdaptive(self, channel, maxLocalId, slot=0):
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
            self.slots[slot] = {"id": channel.id, "name": channelName, "count": 0, "done": False, "seconds": 0.0}
            truncated = False
            resumeCursor = resumeBeforeId if doFullSweep and resumeBeforeId else 0
            startCursor = resumeCursor
            fetchedIds = set()
            saveBatch = []
            compareBatch = []
            offlineEdits = []

            fetchedThisBoot = 0
            pagesScanned = 0
            # resume within the SAME boot: a capped channel continues from its cursor until the
            # per-channel budget is exhausted across pages, so a 20k channel finishes without restarts
            while True:
                if doFullSweep and resumeCursor:
                    historySource = channel.history(limit=None, oldest_first=False, before=discord.Object(id=resumeCursor))
                elif doFullSweep:
                    historySource = channel.history(limit=None, oldest_first=False)
                else:
                    historySource = channel.history(limit=RECENT_WINDOW_LIMIT, oldest_first=False)
                pagesScanned += 1
                pageExhausted = True
                scannedThisPage = 0
                overCap = False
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
                    if msg.author.bot:
                        # bot messages are never stored, so the cursor moves past them without a save;
                        # this break must come before the filter or a bot-heavy channel never ends a page
                        if overCap:
                            break
                        continue
                    if self.bot.globalOldestDate is None or msg.created_at < self.bot.globalOldestDate:
                        self.bot.globalOldestDate = msg.created_at
                    fetchedIds.add(msg.id)
                    if self.bot.botEvents.isLiveMessage(msg.id):
                        continue
                    channelMessages += 1
                    slotEntry = self.slots.get(slot)
                    if slotEntry is not None:
                        slotEntry["count"] = channelMessages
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
                    f"Channel {channel.id}: stopped after {fetchedThisBoot} messages in {pagesScanned} pages "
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
                    slotEntry = self.slots.get(slot)
                    if slotEntry is not None:
                        slotEntry["count"] = channelMessages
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

            # a row is only provably deleted inside the range this boot actually covered:
            #   drained full sweep -> paged past the oldest message, so everything is covered
            #   capped full sweep  -> only [min(fetchedIds), startCursor); older rows were never asked for
            #                         and rows at or above the start cursor were fetched by an earlier boot
            #                         of the same resume chain, so neither set proves a deletion
            #   delta sweep        -> only the newest window above min(fetchedIds)
            # dropping this bound made the final boot of a resume chain report every previously cached
            # row as a false offline delete, flooding the log channel with thousands of cards
            completedSweep = doFullSweep and not truncated
            coveredFrom = 0 if completedSweep else (min(fetchedIds) if fetchedIds else None)
            coveredTo = startCursor or float("inf")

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
                    if coveredFrom is None or rowId < coveredFrom or rowId >= coveredTo:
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
                self.slots[slot] = {
                    "id": channel.id,
                    "name": channelName,
                    "count": channelMessages,
                    "done": True,
                    "seconds": time.perf_counter() - channelStart,
                }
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
