import discord
from discord.ext import commands
import asyncio
import logging
import os
import signal
import sys
import time
import aiohttp
import hashlib
from datetime import datetime
import config
from database import DatabaseManager
from log_dispatcher import LogDispatcher
from events import BotEvents
from scanner import StartupScanner
from localization import getLocaleString

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("MacbLogger")


class MetricsTracker:
    def __init__(self):
        self.dbQueueLength = 0
        self.logQueueLength = 0
        self.dbLatencyEwma = 0.0
        self.sendLatencyEwma = 0.0
        self.downloadTimeEwma = 0.0
        self.queueDroppedCount = 0
        self.retryCount = 0
        self.retryEnqueuedCount = 0
        self.deadLetteredCount = 0
        self.deadLetterPersistFailedCount = 0
        self.throughputCount = 0
        self.alpha = 0.2
        self.lastThroughputCheck = time.perf_counter()
        self.currentThroughputRps = 0.0

    def _ewma(self, current, value):
        return value if current == 0.0 else (self.alpha * value) + ((1.0 - self.alpha) * current)

    def updateDbQueue(self, length):
        self.dbQueueLength = length

    def updateLogQueue(self, length):
        self.logQueueLength = length

    def recordDbLatency(self, val):
        self.dbLatencyEwma = self._ewma(self.dbLatencyEwma, val)

    def recordSendLatency(self, val):
        self.sendLatencyEwma = self._ewma(self.sendLatencyEwma, val)

    def recordDownloadTime(self, val):
        self.downloadTimeEwma = self._ewma(self.downloadTimeEwma, val)

    def incrementQueueDropped(self):
        self.queueDroppedCount += 1

    def incrementRetry(self):
        self.retryCount += 1

    def incrementRetryEnqueued(self):
        self.retryEnqueuedCount += 1

    def incrementDeadLettered(self):
        self.deadLetteredCount += 1

    def incrementDeadLetterPersistFailed(self):
        self.deadLetterPersistFailedCount += 1

    def recordThroughput(self, count):
        if count:
            self.throughputCount += count
        now = time.perf_counter()
        diff = now - self.lastThroughputCheck
        if diff >= 1.0:
            self.currentThroughputRps = self.throughputCount / diff
            self.throughputCount = 0
            self.lastThroughputCheck = now


class HealthWatchdog:
    def __init__(self, bot):
        self.bot = bot
        self.lastHeartbeats = {}
        self.watchdogTask = None

    def feedHeartbeat(self, taskName):
        self.lastHeartbeats[taskName] = time.perf_counter()

    async def startWatchdogLoop(self):
        await self.bot.wait_until_ready()
        while True:
            try:
                await asyncio.sleep(15)
                now = time.perf_counter()
                for taskName, lastTime in list(self.lastHeartbeats.items()):
                    if now - lastTime > 60:
                        logger.critical(f"Watchdog detected task stagnation or crash: {taskName}! Safe reconstruction in progress...")
                        await self.resurrectTask(taskName)
            except asyncio.CancelledError:
                break
            except Exception as watchdogEx:
                logger.error(f"Watchdog loop execution exception: {str(watchdogEx)}")

    async def _cancelTask(self, task):
        if not task or task.done():
            return
        task.cancel()
        await asyncio.wait([task])
        if not task.cancelled():
            error = task.exception()
            if error and not isinstance(error, asyncio.CancelledError):
                logger.debug(f"Task stopped with error during cancel: {str(error)}")

    async def resurrectTask(self, taskName):
        loop = asyncio.get_running_loop()
        if taskName == "DatabaseWorker":
            isBatchActive = getattr(self.bot.databaseManager, "isBatchActive", False)
            lastProgress = getattr(self.bot.databaseManager, "lastBatchProgressAt", 0.0)
            if isBatchActive and (time.perf_counter() - lastProgress) < 45:
                self.feedHeartbeat("DatabaseWorker")
                return
            await self._cancelTask(self.bot.databaseManager.workerTask)
            self.bot.databaseManager.isBatchActive = False
            self.bot.databaseManager.isReady = await self.bot.databaseManager.initDatabaseLocked()
            self.bot.databaseManager.startWorker(loop)
            if self.bot.databaseManager.isReady:
                self.feedHeartbeat("DatabaseWorker")
        elif taskName == "LogDispatcherWorker":
            for task in list(self.bot.logDispatcher.workerTasks):
                await self._cancelTask(task)
            self.bot.logDispatcher.startLoops(loop)
            self.feedHeartbeat("LogDispatcherWorker")
        elif taskName == "PeriodicReportTask":
            await self._cancelTask(self.bot.periodicTask)
            self.bot.periodicTask = loop.create_task(self.bot.periodicReportTask())
            self.feedHeartbeat("PeriodicReportTask")
        elif taskName == "MetricsTask":
            await self._cancelTask(self.bot.metricsTask)
            self.bot.metricsTask = loop.create_task(self.bot.metricsReportingTask())
            self.feedHeartbeat("MetricsTask")
        elif taskName == "MediaManager":
            await self._cancelTask(self.bot.mediaManager.cacheTask)
            self.bot.mediaManager.cacheTask = loop.create_task(self.bot.mediaManager.cleanCacheTask())
            self.feedHeartbeat("MediaManager")
        else:
            self.feedHeartbeat(taskName)


class MediaManager:
    CACHE_EVICT_SECONDS = 90 * 24 * 3600

    def __init__(self, bot):
        self.bot = bot
        self.session = None
        self.cacheTask = None
        self.cacheSemaphore = asyncio.Semaphore(config.maxParallelDownloads)
        self.pendingCacheTasks = set()

    def initialize(self):
        if self.session is None or self.session.closed:
            self.session = aiohttp.ClientSession()

    def cachePathFor(self, url):
        key = hashlib.sha256((url or "").split("?")[0].encode("utf-8")).hexdigest()
        return os.path.join(config.cacheDir, key + ".bin")

    def readCachedBytes(self, url):
        path = self.cachePathFor(url)
        try:
            with open(path, "rb") as cacheFile:
                return cacheFile.read()
        except Exception:
            return None

    def _writeCacheFile(self, path, data):
        tmpPath = path + ".tmp"
        with open(tmpPath, "wb") as cacheFile:
            cacheFile.write(data)
        os.replace(tmpPath, path)

    def scheduleCache(self, url):
        if not url:
            return
        task = asyncio.create_task(self.ensureCached(url))
        self.pendingCacheTasks.add(task)
        task.add_done_callback(self.pendingCacheTasks.discard)

    async def ensureCached(self, url):
        if await asyncio.to_thread(self.readCachedBytes, url) is not None:
            return True
        async with self.cacheSemaphore:
            try:
                data = await self.downloadMediaBytes(url)
                if data:
                    await asyncio.to_thread(self._writeCacheFile, self.cachePathFor(url), data)
                    return True
            except Exception as ex:
                logger.debug(f"Media cache miss for {url.split('?')[0]}: {str(ex)}")
        return False

    async def pruneCache(self):
        now = time.time()
        try:
            for name in await asyncio.to_thread(os.listdir, config.cacheDir):
                if not name.endswith(".bin"):
                    continue
                path = os.path.join(config.cacheDir, name)
                try:
                    if now - os.path.getmtime(path) > self.CACHE_EVICT_SECONDS:
                        os.remove(path)
                except OSError:
                    continue
        except Exception as ex:
            logger.debug(f"Cache prune skipped: {str(ex)}")

    async def cleanCacheTask(self):
        while True:
            try:
                if self.bot and hasattr(self.bot, "watchdog"):
                    self.bot.watchdog.feedHeartbeat("MediaManager")
                await self.pruneCache()
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                break

    async def downloadMediaBytes(self, url):
        cached = await asyncio.to_thread(self.readCachedBytes, url)
        if cached is not None:
            return cached
        if not self.session:
            return None
        maxBytes = config.maxPayloadBytesLimit
        async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as response:
            response.raise_for_status()
            contentLength = response.headers.get("Content-Length")
            if contentLength:
                try:
                    if int(contentLength) > maxBytes:
                        logger.warning(f"Skipping download; Content-Length {contentLength} exceeds limit")
                        return None
                except ValueError:
                    pass
            chunks = []
            bytesRead = 0
            async for chunk in response.content.iter_chunked(65536):
                bytesRead += len(chunk)
                if bytesRead > maxBytes:
                    logger.warning(f"Download aborted at byte limit {maxBytes}")
                    return None
                chunks.append(chunk)
            fileBytes = b"".join(chunks)
            try:
                await asyncio.to_thread(self._writeCacheFile, self.cachePathFor(url), fileBytes)
            except Exception as ex:
                logger.debug(f"Failed to persist media cache entry: {str(ex)}")
            return fileBytes

    async def close(self):
        if self.pendingCacheTasks:
            await asyncio.wait(list(self.pendingCacheTasks), timeout=10)
        if self.cacheTask and not self.cacheTask.done():
            self.cacheTask.cancel()
            try:
                await self.cacheTask
            except (asyncio.CancelledError, Exception):
                pass
        if self.session and not self.session.closed:
            await self.session.close()


metricsTracker = MetricsTracker()
intents = discord.Intents.default()
intents.message_content = True
intents.guilds = True
intents.messages = True
intents.members = True


class MACB(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix=commands.when_mentioned, intents=intents, chunk_guilds_at_startup=False)
        self.databaseManager = DatabaseManager(self, metricsTracker)
        self.logDispatcher = LogDispatcher(self, metricsTracker)
        self.startupScanner = StartupScanner(self)
        self.botEvents = BotEvents(self, metricsTracker)
        self.watchdog = HealthWatchdog(self)
        self.mediaManager = MediaManager(self)
        self.totalCachedMessages = 0
        self.globalOldestDate = None
        self.bootTime = None
        self.hourlyNewMessages = 0
        self.hourlyEditedMessages = 0
        self.hourlyDeletedMessages = 0
        self.currentBootScanned = 0
        self.totalNewMessages = 0
        self.totalEditedMessages = 0
        self.totalDeletedMessages = 0
        self.scanComplete = False
        self.isScanning = True
        self.totalScanTimeStr = ""
        self.metricsTask = None
        self.periodicTask = None
        self.presenceTask = None
        self.initRetryTask = None
        self.lastReportedPresenceText = None
        self.pendingReports = []

    async def setup_hook(self):
        self.botEvents.setupEvents()
        self.watchdog.watchdogTask = self.loop.create_task(self.watchdog.startWatchdogLoop())
        self.metricsTask = self.loop.create_task(self.metricsReportingTask())
        self.periodicTask = self.loop.create_task(self.periodicReportTask())
        self.presenceTask = self.loop.create_task(self.presenceUpdateTask())

    async def updateBotPresence(self, count=None, isSyncing=False):
        try:
            if isSyncing or getattr(self, "isScanning", False):
                statusText = getLocaleString("botStatusSyncing")
                if statusText == self.lastReportedPresenceText:
                    return
                await self.change_presence(activity=discord.Activity(type=discord.ActivityType.watching, name=statusText))
                self.lastReportedPresenceText = statusText
                return
            if count is None:
                count = self.totalCachedMessages
            statusText = getLocaleString("botStatus", count=count)
            if statusText == self.lastReportedPresenceText:
                return
            await self.change_presence(activity=discord.Activity(type=discord.ActivityType.watching, name=statusText))
            self.lastReportedPresenceText = statusText
        except Exception as ex:
            logger.warning(f"Failed to update bot presence: {str(ex)}")

    async def presenceUpdateTask(self):
        await self.wait_until_ready()
        while True:
            try:
                await asyncio.sleep(60)
                if not self.isScanning:
                    self.totalCachedMessages = await asyncio.to_thread(self.databaseManager.getTotalMessageCount)
                await self.updateBotPresence(self.totalCachedMessages)
            except asyncio.CancelledError:
                break
            except Exception as ex:
                logger.debug(f"Presence update task error: {str(ex)}")

    async def metricsReportingTask(self):
        while True:
            try:
                await asyncio.sleep(30)
                self.watchdog.feedHeartbeat("MetricsTask")
                logger.debug(
                    f"[METRICS-EWMA] DB Queue: {metricsTracker.dbQueueLength} | Log Queue: {metricsTracker.logQueueLength} | "
                    f"DB Latency: {metricsTracker.dbLatencyEwma * 1000:.2f}ms | Send Latency: {metricsTracker.sendLatencyEwma * 1000:.2f}ms | "
                    f"Download Time: {metricsTracker.downloadTimeEwma * 1000:.2f}ms | Throughput: {metricsTracker.currentThroughputRps:.2f} rps | "
                    f"Retries: {metricsTracker.retryCount} | Dropped: {metricsTracker.queueDroppedCount} | "
                    f"DeadLetters: {metricsTracker.deadLetteredCount}"
                )
            except asyncio.CancelledError:
                break
            except Exception as ex:
                logger.error(f"Metrics reporting task error: {str(ex)}")

    async def periodicReportTask(self):
        await self.wait_until_ready()
        sleepInterval = 3600 if config.reportTaskSched == "hourly" else 86400
        while True:
            try:
                remainingSleep = sleepInterval
                while remainingSleep > 0:
                    self.watchdog.feedHeartbeat("PeriodicReportTask")
                    sleepChunk = min(30, remainingSleep)
                    await asyncio.sleep(sleepChunk)
                    remainingSleep -= sleepChunk
                await self.generateAndSendReport(False)
                self.watchdog.feedHeartbeat("PeriodicReportTask")
            except asyncio.CancelledError:
                break
            except Exception as ex:
                logger.error(f"Periodic report task error: {str(ex)}", exc_info=True)
                self.watchdog.feedHeartbeat("PeriodicReportTask")

    def takeReportCounters(self):
        snapshot = (self.hourlyNewMessages, self.hourlyEditedMessages, self.hourlyDeletedMessages)
        self.hourlyNewMessages = 0
        self.hourlyEditedMessages = 0
        self.hourlyDeletedMessages = 0
        return snapshot

    def restoreReportCounters(self, snapshot):
        self.hourlyNewMessages += snapshot[0]
        self.hourlyEditedMessages += snapshot[1]
        self.hourlyDeletedMessages += snapshot[2]

    async def generateAndSendReport(self, isManual):
        logChannel = self.logDispatcher.logChannelId and self.get_channel(self.logDispatcher.logChannelId) or self.get_channel(config.logChannelId)
        if not logChannel:
            try:
                logChannel = await self.fetch_channel(config.logChannelId)
            except Exception as fetchError:
                logger.error(f"Failed to fetch log channel: {str(fetchError)}")
                return False
        counters = self.takeReportCounters() if not isManual else (self.hourlyNewMessages, self.hourlyEditedMessages, self.hourlyDeletedMessages)
        titleText = getLocaleString("periodicReportHourly" if config.reportTaskSched == "hourly" else "periodicReportDaily")
        currentTimeStr = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        totalMsgsCount = await asyncio.to_thread(self.databaseManager.getTotalMessageCount)
        descriptionContent = (
            f"**{getLocaleString('consoleReportHeader', type=titleText.upper())}**\n\n"
            f"**{getLocaleString('publishTime')}**\n{currentTimeStr}\n\n"
            f"**{getLocaleString('reportTypeField')}**\n{getLocaleString('reportTypeManual') if isManual else getLocaleString('reportTypeScheduled')}\n\n"
            f"**{getLocaleString('totalCurrentMessages')}**\n{getLocaleString('msgCountSuffix', count=totalMsgsCount)}\n\n"
            f"**{getLocaleString('newMessagesGenerated')}**\n{getLocaleString('msgCountSuffix', count=counters[0])}\n\n"
            f"**{getLocaleString('editedMessagesField')}**\n{getLocaleString('msgCountSuffix', count=counters[1])}\n\n"
            f"**{getLocaleString('deletedMessagesField')}**\n{getLocaleString('msgCountSuffix', count=counters[2])}"
        )
        if config.alsoSendToLogChannel or isManual:
            reportView = discord.ui.LayoutView(timeout=None)
            reportContainer = discord.ui.Container(accent_color=discord.Color.blue())
            reportContainer.add_item(discord.ui.TextDisplay(f"### {titleText}\n\n{descriptionContent}"))
            reportView.add_item(reportContainer)
            reportSent = False
            try:
                await logChannel.send(view=reportView, allowed_mentions=discord.AllowedMentions.none(), silent=True)
                reportSent = True
            except Exception as sendError:
                logger.error(f"Failed to send report: {str(sendError)}")
            finally:
                if not reportSent and not isManual:
                    self.restoreReportCounters(counters)
            if not reportSent:
                return False

        divider = "=" * 55
        logger.info(
            f"\n{divider}\n {getLocaleString('consoleReportHeader', type=titleText.upper())}\n {divider}\n"
            f" {getLocaleString('targetLogChannelIdField')}: {config.logChannelId}\n"
            f" {getLocaleString('publishTime')}: {currentTimeStr}\n"
            f" {getLocaleString('reportTypeField')}: {getLocaleString('reportTypeManual') if isManual else getLocaleString('reportTypeScheduled')}\n"
            f" -----------------------------------------------------\n"
            f" {getLocaleString('totalCurrentMessages')}: {getLocaleString('msgCountSuffix', count=totalMsgsCount)}\n"
            f" {getLocaleString('newMessagesGenerated')}: {getLocaleString('msgCountSuffix', count=counters[0])}\n"
            f" {getLocaleString('editedMessagesField')}: {getLocaleString('msgCountSuffix', count=counters[1])}\n"
            f" {getLocaleString('deletedMessagesField')}: {getLocaleString('msgCountSuffix', count=counters[2])}\n"
            f"{divider}"
        )
        return True


bot = MACB()


async def shutdownStep(name, coroutine):
    try:
        await asyncio.wait_for(coroutine, timeout=45)
    except asyncio.CancelledError:
        raise
    except Exception as stepError:
        logger.error(f"Shutdown step {name} failed: {str(stepError)}")


async def main():
    mainTask = asyncio.current_task()
    loop = asyncio.get_running_loop()

    def requestShutdown(*args):
        loop.call_soon_threadsafe(mainTask.cancel)

    for signalName in ("SIGTERM", "SIGBREAK"):
        signalValue = getattr(signal, signalName, None)
        if signalValue is None:
            continue
        try:
            loop.add_signal_handler(signalValue, requestShutdown)
        except (NotImplementedError, RuntimeError, ValueError):
            try:
                signal.signal(signalValue, requestShutdown)
            except (ValueError, OSError):
                pass
    try:
        await bot.start(config.botToken)
    except asyncio.CancelledError:
        pass
    finally:
        print(getLocaleString("shuttingDown"))
        scanTask = getattr(bot.botEvents, "startupScanTask", None)
        if scanTask and not scanTask.done():
            scanTask.cancel()
            try:
                await scanTask
            except (asyncio.CancelledError, Exception):
                pass
        for taskName, task in (("initRetryTask", bot.initRetryTask), ("metricsTask", bot.metricsTask),
                               ("watchdogTask", bot.watchdog.watchdogTask), ("periodicTask", bot.periodicTask),
                               ("presenceTask", bot.presenceTask)):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception) as cancelError:
                    logger.debug(f"{taskName} cancel raised: {str(cancelError)}")
        await shutdownStep("pendingEditLogs", bot.botEvents.flushPendingEdits(5.0))
        await shutdownStep("logDispatcher", bot.logDispatcher.flushAndClose())
        await shutdownStep("databaseManager", bot.databaseManager.flushAndClose())
        await shutdownStep("mediaManager", bot.mediaManager.close())
        await shutdownStep("bot.close", bot.close())
        print(getLocaleString("shutdownComplete"))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
