import discord
import json
import logging
import asyncio
import os
import psutil
import time
from datetime import datetime, timezone
import config
from localization import getLocaleString
import collections

logger = logging.getLogger("MacbLogger")


def cleanAttachmentUrl(urlStr):
    if not urlStr:
        return ""
    return urlStr.split("?")[0]


def buildReplyRef(message):
    if message.reference and message.reference.message_id:
        return {"messageId": message.reference.message_id, "channelId": message.reference.channel_id}
    return {}


def extractMessageFields(message, updatedAt):
    attachmentsList = [att.url for att in message.attachments]
    contentTypesList = [att.content_type for att in message.attachments]
    stickersList = [st.url for st in message.stickers] if hasattr(message, "stickers") else []
    embedsData = [emb.to_dict() for emb in message.embeds]
    avatarUrl = message.author.display_avatar.url if message.author.display_avatar else ""
    parentName = getattr(getattr(message.channel, "parent", None), "name", "")
    return (
        message.id,
        message.author.id,
        message.author.name,
        getattr(message.author, "display_name", ""),
        getattr(message.author, "global_name", ""),
        avatarUrl,
        message.channel.id,
        message.channel.name,
        parentName,
        message.content,
        json.dumps(attachmentsList),
        json.dumps(stickersList),
        json.dumps(embedsData),
        json.dumps(buildReplyRef(message)),
        message.type.value if hasattr(message.type, "value") else 0,
        json.dumps(contentTypesList),
        updatedAt
    )


class BotEvents:
    EDIT_COALESCE_SECONDS = 2.0

    def __init__(self, bot, metricsTracker=None):
        self.bot = bot
        self.metricsTracker = metricsTracker
        self.bulkDeletedIds = set()
        self.bulkDeletedQueue = collections.deque(maxlen=20000)
        self.bulkLock = asyncio.Lock()
        self.activeLiveEventMessageIds = collections.deque(maxlen=20000)
        self.activeLiveEventIdSet = set()
        self.isInitialized = False
        self.initLock = asyncio.Lock()
        self.startupScanTask = None
        self.pendingEdits = {}
        self.editFlushTasks = {}
        self.bulkCleanupTasks = set()

    def isLiveMessage(self, messageId):
        return messageId in self.activeLiveEventIdSet

    def markLiveEvent(self, messageId):
        if messageId in self.activeLiveEventIdSet:
            return
        if len(self.activeLiveEventMessageIds) >= self.activeLiveEventMessageIds.maxlen:
            evicted = self.activeLiveEventMessageIds.popleft()
            self.activeLiveEventIdSet.discard(evicted)
        self.activeLiveEventMessageIds.append(messageId)
        self.activeLiveEventIdSet.add(messageId)

    def setupEvents(self):
        @self.bot.event
        async def on_ready():
            if self.bot.bootTime is None:
                self.bot.bootTime = datetime.now()
            self.bot.lastReportedPresenceText = None

            targetGuild = self.bot.get_guild(config.targetGuildId)
            dbSuccess = await self.bot.databaseManager.initDatabaseLocked()

            dbSizeBytes = os.path.getsize(config.dbPath) if os.path.exists(config.dbPath) else 0
            dbSizeStr = f"{dbSizeBytes / (1024 * 1024):.2f} MB" if dbSizeBytes >= 1024 * 1024 else f"{dbSizeBytes / 1024:.2f} KB"

            monitoredChannels = 0
            totalMembers = 0
            if targetGuild and targetGuild.me:
                monitoredChannels = len([ch for ch in targetGuild.text_channels if ch.permissions_for(targetGuild.me).read_message_history])
                totalMembers = targetGuild.member_count

            print(getLocaleString("botUsername", name=self.bot.user.name))
            print(getLocaleString("botId", id=self.bot.user.id))
            print(getLocaleString("reportSched", sched=config.reportTaskSched))
            print(getLocaleString("sendReportLog", status=getLocaleString("yes" if config.alsoSendToLogChannel else "no")))
            print()
            print(getLocaleString("dbSuccess") if dbSuccess else getLocaleString("dbFail"))
            print(getLocaleString("dbSize", size=dbSizeStr))
            print()
            print(getLocaleString("monitoredChannels", count=monitoredChannels))
            print(getLocaleString("totalMembers", count=totalMembers))
            print()

            async with self.initLock:
                if self.isInitialized:
                    return
                if not dbSuccess or not targetGuild:
                    if self.bot.initRetryTask is None or self.bot.initRetryTask.done():
                        self.bot.initRetryTask = asyncio.create_task(self.retryInitialization())
                    return

                self.bot.databaseManager.startWorker(asyncio.get_running_loop())
                self.bot.mediaManager.initialize()
                self.bot.mediaManager.cacheTask = asyncio.get_running_loop().create_task(self.bot.mediaManager.cleanCacheTask())

                try:
                    await self.bot.tree.sync(guild=discord.Object(id=config.targetGuildId))
                    print(getLocaleString("syncSlash"))
                    print()
                    print()
                except Exception as syncError:
                    logger.error(f"Slash sync error: {str(syncError)}")

                self.bot.logDispatcher.startWorkers(asyncio.get_running_loop())
                self.startupScanTask = asyncio.create_task(self.bot.startupScanner.executeScan(targetGuild))
                self.isInitialized = True
                await self.bot.updateBotPresence(isSyncing=True)

        @self.bot.event
        async def on_message(message):
            if message.guild is None or message.guild.id != config.targetGuildId:
                return
            if message.author.bot:
                return
            messageData = extractMessageFields(message, self.bot.databaseManager.nextStamp())
            for attachment in message.attachments:
                self.bot.mediaManager.scheduleCache(attachment.url)
            enqueued = await self.bot.databaseManager.enqueueAction("save", messageData)
            if enqueued:
                self.markLiveEvent(message.id)
                self.bot.totalCachedMessages += 1
                self.bot.hourlyNewMessages += 1
                self.bot.totalNewMessages += 1

        @self.bot.event
        async def on_raw_message_delete(payload):
            if payload.guild_id != config.targetGuildId:
                return
            self.markLiveEvent(payload.message_id)
            await asyncio.sleep(0.3)
            async with self.bulkLock:
                if payload.message_id in self.bulkDeletedIds:
                    return
            dbData = await asyncio.to_thread(self.bot.databaseManager.getMessage, payload.message_id)
            enqueued = await self.bot.databaseManager.enqueueAction("delete", payload.message_id)
            if not enqueued:
                logger.warning(f"Database enqueue failed for delete {payload.message_id}; dropping log dispatch")
                self.activeLiveEventIdSet.discard(payload.message_id)
                return
            if not dbData:
                logger.warning(f"No cached row for deleted message {payload.message_id}; delete queued without a log card")
                return
            self.bot.totalCachedMessages = max(0, self.bot.totalCachedMessages - 1)
            self.bot.hourlyDeletedMessages += 1
            self.bot.totalDeletedMessages += 1
            attachmentsList = []
            try:
                attachmentsList = json.loads(dbData[10])
            except Exception:
                pass
            replyRef = {}
            try:
                replyRef = json.loads(dbData[13])
            except Exception:
                pass
            replyContent = None
            if isinstance(replyRef, dict) and replyRef.get("messageId"):
                replyRow = await asyncio.to_thread(self.bot.databaseManager.getMessage, replyRef["messageId"])
                replyContent = replyRow[9] if replyRow else None
            await self.bot.logDispatcher.enqueueLogAction({
                "logType": "singleDelete",
                "channelId": payload.channel_id,
                "messageData": {
                    "messageId": dbData[0],
                    "authorId": dbData[1],
                    "authorName": dbData[2],
                    "authorAvatar": dbData[5],
                    "content": self.pendingEdits.get(payload.message_id, dbData[9]),
                    "attachments": attachmentsList,
                    "replyReference": replyRef,
                    "replyContent": replyContent,
                    "isOffline": False,
                    "contentTypes": dbData[15]
                }
            })

        @self.bot.event
        async def on_raw_bulk_message_delete(payload):
            if payload.guild_id != config.targetGuildId:
                return
            messageIds = list(payload.message_ids)
            async with self.bulkLock:
                for mId in messageIds:
                    if len(self.bulkDeletedQueue) >= self.bulkDeletedQueue.maxlen:
                        oldest = self.bulkDeletedQueue.popleft()
                        self.bulkDeletedIds.discard(oldest)
                    self.bulkDeletedQueue.append(mId)
                    self.bulkDeletedIds.add(mId)
                    self.markLiveEvent(mId)
            cleanupTask = asyncio.get_running_loop().create_task(self.clearBulkCacheDelayed(messageIds))
            self.bulkCleanupTasks.add(cleanupTask)
            cleanupTask.add_done_callback(self.bulkCleanupTasks.discard)

            guild = self.bot.get_guild(payload.guild_id)
            reason = getLocaleString("bulkUnknown")
            if guild and guild.me and guild.me.guild_permissions.view_audit_log:
                try:
                    await asyncio.sleep(0.5)
                    async for entry in guild.audit_logs(action=discord.AuditLogAction.message_bulk_delete, limit=3):
                        extra = entry.extra
                        entryCount = getattr(extra, "count", None)
                        if entryCount in (None, len(messageIds)) and (datetime.now(timezone.utc) - entry.created_at).total_seconds() < 12:
                            reason = getLocaleString("purgeReason", name=entry.user.name, id=entry.user.id)
                            break
                except Exception as auditEx:
                    logger.error(f"Audit log fetch failed: {str(auditEx)}")
            dbRecords = await asyncio.to_thread(self.bot.databaseManager.getMessagesBulk, messageIds)
            enqueued = await self.bot.databaseManager.enqueueAction("bulkDelete", messageIds)
            if not enqueued:
                logger.warning(f"Database enqueue failed for bulk delete ({len(messageIds)} msgs); dropping log dispatch")
                return
            if dbRecords:
                self.bot.totalCachedMessages = max(0, self.bot.totalCachedMessages - len(dbRecords))
                self.bot.hourlyDeletedMessages += len(dbRecords)
                self.bot.totalDeletedMessages += len(dbRecords)
            validMessages = []
            for mId in messageIds:
                dbData = dbRecords.get(mId)
                if not dbData:
                    continue
                try:
                    attachmentsList = json.loads(dbData[10])
                except Exception:
                    attachmentsList = []
                try:
                    replyRef = json.loads(dbData[13])
                except Exception:
                    replyRef = {}
                validMessages.append({
                    "messageId": dbData[0],
                    "authorId": dbData[1],
                    "authorName": dbData[2],
                    "authorAvatar": dbData[5],
                    "content": dbData[9],
                    "attachments": attachmentsList,
                    "replyReference": replyRef,
                    "contentTypes": dbData[15]
                })
            if validMessages:
                await self.bot.logDispatcher.enqueueLogAction({
                    "logType": "bulkDeleteEvent",
                    "channelId": payload.channel_id,
                    "messagesList": validMessages,
                    "reason": reason
                })

        @self.bot.event
        async def on_raw_message_edit(payload):
            if payload.guild_id != config.targetGuildId:
                return
            dbData = await asyncio.to_thread(self.bot.databaseManager.getMessage, payload.message_id)
            if not dbData:
                return
            self.markLiveEvent(payload.message_id)

            message = None
            channel = self.bot.get_channel(payload.channel_id)
            if not channel:
                try:
                    channel = await self.bot.fetch_channel(payload.channel_id)
                except Exception:
                    channel = None
            if channel and hasattr(channel, "fetch_message"):
                try:
                    message = await channel.fetch_message(payload.message_id)
                except Exception:
                    message = None

            if message is not None:
                newFieldsTuple = extractMessageFields(message, self.bot.databaseManager.nextStamp())
                newContent = newFieldsTuple[9] or ""
                newAttJson = newFieldsTuple[10]
                newStickersJson = newFieldsTuple[11]
                newEmbedsJson = newFieldsTuple[12]
                newReplyJson = newFieldsTuple[13]
                newTypesJson = newFieldsTuple[15]
                oldAttJson = dbData[10] or "[]"
                oldTypesJson = dbData[15] or "[]"
                oldReplyJson = dbData[13] or "{}"
                oldStickersJson = dbData[11] or "[]"
                oldEmbedsJson = dbData[12] or "[]"
                oldContent = dbData[9] or ""
                try:
                    cleanOldAtts = [cleanAttachmentUrl(u) for u in json.loads(oldAttJson)]
                except Exception:
                    cleanOldAtts = []
                try:
                    cleanNewAtts = [cleanAttachmentUrl(u) for u in json.loads(newAttJson)]
                except Exception:
                    cleanNewAtts = []
                changedFields = []
                if oldContent != newContent:
                    changedFields.append("content")
                if cleanOldAtts != cleanNewAtts:
                    changedFields.append("attachments")
                if oldTypesJson != newTypesJson:
                    changedFields.append("contentTypes")
                if oldReplyJson != newReplyJson:
                    changedFields.append("reply")
                if oldStickersJson != newStickersJson:
                    changedFields.append("stickers")
                if oldEmbedsJson != newEmbedsJson:
                    changedFields.append("embeds")
                if not changedFields:
                    return
                updatePayload = {
                    "content": newContent,
                    "attachments": newAttJson,
                    "stickers": newStickersJson,
                    "embeds": newEmbedsJson,
                    "replyReference": newReplyJson,
                    "contentTypes": newTypesJson,
                    "updatedAt": newFieldsTuple[16]
                }
                enqueued = await self.bot.databaseManager.enqueueAction("updateFields", (payload.message_id, updatePayload))
                if not enqueued:
                    return
                self.bot.hourlyEditedMessages += 1
                self.bot.totalEditedMessages += 1
                await self.queueEditLog({
                    "logType": "singleEdit",
                    "messageId": payload.message_id,
                    "authorId": dbData[1],
                    "authorName": dbData[2],
                    "authorAvatar": dbData[5],
                    "channelId": dbData[6],
                    "oldContent": self.pendingEdits.get(payload.message_id, oldContent),
                    "newContent": newContent,
                    "contentTypes": newTypesJson,
                    "changedFields": changedFields
                })
            elif "content" in payload.data:
                newContent = payload.data["content"] or ""
                oldContent = self.pendingEdits.get(payload.message_id, dbData[9] or "")
                if oldContent == newContent:
                    return
                enqueued = await self.bot.databaseManager.enqueueAction(
                    "updateFields",
                    (payload.message_id, {"content": newContent, "updatedAt": self.bot.databaseManager.nextStamp()})
                )
                if not enqueued:
                    return
                self.bot.hourlyEditedMessages += 1
                self.bot.totalEditedMessages += 1
                await self.queueEditLog({
                    "logType": "singleEdit",
                    "messageId": payload.message_id,
                    "authorId": dbData[1],
                    "authorName": dbData[2],
                    "authorAvatar": dbData[5],
                    "channelId": dbData[6],
                    "oldContent": oldContent,
                    "newContent": newContent,
                    "contentTypes": dbData[15],
                    "changedFields": ["content"]
                })

        @self.bot.tree.command(name="getstats", description=getLocaleString("statsDescription"), guild=discord.Object(id=config.targetGuildId))
        async def getStatsCommand(interaction: discord.Interaction):
            if not interaction.user.guild_permissions.manage_guild:
                await interaction.response.send_message(getLocaleString("reportPermissionDenied"), ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            bootTime = self.bot.bootTime or datetime.now()
            uptimeDelta = datetime.now() - bootTime
            days = uptimeDelta.days
            hours, remainder = divmod(uptimeDelta.seconds, 3600)
            minutes, seconds = divmod(remainder, 60)
            uptimeText = getLocaleString("uptimeStr", d=days, h=hours, m=minutes, s=seconds)
            dbConnectedStatus = getLocaleString("dbSuccess") if self.bot.databaseManager.isReady else getLocaleString("dbFail")
            dbSizeBytes = os.path.getsize(config.dbPath) if os.path.exists(config.dbPath) else 0
            dbSizeText = f"{dbSizeBytes / (1024 * 1024):.2f} MB" if dbSizeBytes >= 1024 * 1024 else f"{dbSizeBytes / 1024:.2f} KB"
            loadedMessagesCount = await asyncio.to_thread(self.bot.databaseManager.getTotalMessageCount)
            totalScanTimeRaw = getattr(self.bot, "totalScanTimeStr", "")
            totalScanTimeStr = getLocaleString("secondsSuffix", value=totalScanTimeRaw) if totalScanTimeRaw else getLocaleString("empty")
            oldestDateStr = self.bot.globalOldestDate.astimezone().strftime("%d/%m/%Y %H:%M:%S") if self.bot.globalOldestDate else getLocaleString("empty")
            targetGuild = interaction.guild
            monitoredChannelsCount = 0
            totalMembersCount = 0
            if targetGuild and targetGuild.me:
                monitoredChannelsCount = len([ch for ch in targetGuild.text_channels if ch.permissions_for(targetGuild.me).read_message_history])
                totalMembersCount = targetGuild.member_count
            ramUsageMb = psutil.Process(os.getpid()).memory_info().rss / (1024 * 1024)
            scanCompleted = self.bot.startupScanner.channelsCompleted
            scanTotal = self.bot.startupScanner.totalChannels
            scanPercent = (scanCompleted / scanTotal * 100) if scanTotal else 100.0
            dbQueueSize = self.bot.databaseManager.dbQueue.qsize()
            logQueueSize = self.bot.logDispatcher.logQueue.qsize()
            nowPerf = time.perf_counter()
            heartbeatAges = [nowPerf - lastBeat for lastBeat in self.bot.watchdog.lastHeartbeats.values()]
            watchdogHealthy = all(age <= 60 for age in heartbeatAges) if heartbeatAges else True
            watchdogStatus = getLocaleString("healthyStatus") if watchdogHealthy else getLocaleString("warningStatus")
            scheduleText = getLocaleString("reportScheduleHourlyValue") if config.reportTaskSched == "hourly" else getLocaleString("reportScheduleDailyValue")
            statsView = discord.ui.LayoutView(timeout=None)
            statsContainer = discord.ui.Container()
            statsContent = (
                f"### {getLocaleString('statsTitle')}\n\n"
                f"**{getLocaleString('generalSection')}**\n"
                f"• **{getLocaleString('uptimeField')}:** {uptimeText}\n"
                f"• **{getLocaleString('botField')}:** {self.bot.user.name} (`{self.bot.user.id}`)\n"
                f"• **{getLocaleString('scheduleField')}:** {scheduleText}\n"
                f"• **{getLocaleString('watchdogField')}:** {watchdogStatus}\n\n"
                f"**{getLocaleString('dbSection')}**\n"
                f"• **{getLocaleString('dbStatus')}:** {dbConnectedStatus.split(':')[-1].strip() if ':' in dbConnectedStatus else dbConnectedStatus}\n"
                f"• **{getLocaleString('dbFileSize')}:** {dbSizeText}\n"
                f"• **{getLocaleString('loadedMsgs')}:** {loadedMessagesCount:,}\n"
                f"• **{getLocaleString('queueField')}:** {dbQueueSize}/{config.maxDbQueueSize}\n\n"
                f"**{getLocaleString('activitySection')}**\n"
                f"• **{getLocaleString('newField')}:** {self.bot.totalNewMessages:,}\n"
                f"• **{getLocaleString('editedField')}:** {self.bot.totalEditedMessages:,}\n"
                f"• **{getLocaleString('deletedField')}:** {self.bot.totalDeletedMessages:,}\n"
                f"• **{getLocaleString('logQueueField')}:** {logQueueSize}/{config.maxLogQueueSize}\n\n"
                f"**{getLocaleString('startupScanSection')}**\n"
                f"• **{getLocaleString('progressField')}:** {scanCompleted}/{scanTotal} ({scanPercent:.1f}%)\n"
                f"• **{getLocaleString('bootScannedField')}:** {self.bot.currentBootScanned:,}\n"
                f"• **{getLocaleString('scanTimeField')}:** {totalScanTimeStr}\n"
                f"• **{getLocaleString('oldestMsgField')}:** {oldestDateStr}\n\n"
                f"**{getLocaleString('serverStats')}**\n"
                f"• **{getLocaleString('monitoredChannelsField')}:** {monitoredChannelsCount}\n"
                f"• **{getLocaleString('totalMembersField')}:** {totalMembersCount}\n"
                f"• **{getLocaleString('ramUsageField')}:** {ramUsageMb:.2f} MB\n\n"
                f"**{getLocaleString('runtimeSection')}**\n"
                f"• **{getLocaleString('retriesField')}:** {self.metricsTracker.retryCount:,}\n"
                f"• **{getLocaleString('droppedField')}:** {self.metricsTracker.queueDroppedCount:,}\n"
                f"• **{getLocaleString('throughputField')}:** {self.metricsTracker.currentThroughputRps:.2f}/s\n\n"
                f"-# {getLocaleString('statsFooter')}"
            )
            statsContainer.add_item(discord.ui.TextDisplay(statsContent))
            statsView.add_item(statsContainer)
            await interaction.followup.send(view=statsView)

        @self.bot.tree.command(name="gethealth", description=getLocaleString("healthDescription"), guild=discord.Object(id=config.targetGuildId))
        async def getHealthCommand(interaction: discord.Interaction):
            if not interaction.user.guild_permissions.manage_guild:
                await interaction.response.send_message(getLocaleString("reportPermissionDenied"), ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            nowPerf = time.perf_counter()

            def taskState(task):
                if task is None:
                    return getLocaleString("taskMissing")
                if task.cancelled():
                    return getLocaleString("taskCancelled")
                if task.done():
                    return getLocaleString("taskStopped")
                return getLocaleString("taskRunning")

            heartbeatLines = []
            expectedTasks = ["DatabaseWorker", "LogDispatcherWorker", "MediaManager", "MetricsTask", "PeriodicReportTask"]
            for taskName in expectedTasks:
                lastBeat = self.bot.watchdog.lastHeartbeats.get(taskName)
                if lastBeat is None:
                    heartbeatLines.append(f"• **{taskName}:** {getLocaleString('noHeartbeatStatus')}")
                    continue
                age = nowPerf - lastBeat
                status = getLocaleString("okStatus") if age <= 60 else getLocaleString("staleStatus")
                heartbeatLines.append(f"• **{taskName}:** {status} ({getLocaleString('heartbeatAgeSuffix', value=age)})")

            logWorkerStates = [taskState(task) for task in self.bot.logDispatcher.workerTasks]
            scanState = getLocaleString("scanInProgressValue", completed=self.bot.startupScanner.channelsCompleted, total=self.bot.startupScanner.totalChannels) if self.bot.isScanning else getLocaleString("scanIdleValue")
            taskLines = [
                f"• **{getLocaleString('watchdogField')}:** {taskState(self.bot.watchdog.watchdogTask)}",
                f"• **{getLocaleString('metricsTaskField')}:** {taskState(self.bot.metricsTask)}",
                f"• **{getLocaleString('periodicReportTaskField')}:** {taskState(self.bot.periodicTask)}",
                f"• **{getLocaleString('databaseWorkerField')}:** {taskState(self.bot.databaseManager.workerTask)}",
                f"• **{getLocaleString('mediaCacheTaskField')}:** {taskState(self.bot.mediaManager.cacheTask)}",
                f"• **{getLocaleString('logWorkersField')}:** {', '.join(logWorkerStates) if logWorkerStates else getLocaleString('taskMissing')}",
                f"• **{getLocaleString('scanStateField')}:** {scanState}"
            ]

            healthView = discord.ui.LayoutView(timeout=None)
            healthContainer = discord.ui.Container()
            healthContent = (
                f"### {getLocaleString('healthTitle')}\n\n"
                f"**{getLocaleString('heartbeatsSection')}**\n" + "\n".join(heartbeatLines) + "\n\n"
                f"**{getLocaleString('tasksSection')}**\n" + "\n".join(taskLines) + "\n\n"
                f"**{getLocaleString('queuesSection')}**\n"
                f"• **{getLocaleString('databaseShortField')}:** {self.bot.databaseManager.dbQueue.qsize()}/{config.maxDbQueueSize}\n"
                f"• **{getLocaleString('logShortField')}:** {self.bot.logDispatcher.logQueue.qsize()}/{config.maxLogQueueSize}\n"
                f"• **{getLocaleString('retriesField')}:** {self.metricsTracker.retryCount:,}\n"
                f"• **{getLocaleString('droppedField')}:** {self.metricsTracker.queueDroppedCount:,}\n\n"
                f"**{getLocaleString('latencySection')}**\n"
                f"• **{getLocaleString('databaseShortField')}:** {self.metricsTracker.dbLatencyEwma * 1000:.2f} ms\n"
                f"• **{getLocaleString('sendLatencyField')}:** {self.metricsTracker.sendLatencyEwma * 1000:.2f} ms\n"
                f"• **{getLocaleString('downloadLatencyField')}:** {self.metricsTracker.downloadTimeEwma * 1000:.2f} ms\n"
                f"• **{getLocaleString('throughputField')}:** {self.metricsTracker.currentThroughputRps:.2f}/s\n\n"
                f"-# {getLocaleString('statsFooter')}"
            )
            healthContainer.add_item(discord.ui.TextDisplay(healthContent))
            healthView.add_item(healthContainer)
            await interaction.followup.send(view=healthView)

        @self.bot.tree.command(name="getreport", description=getLocaleString("reportDescription"), guild=discord.Object(id=config.targetGuildId))
        async def getReportCommand(interaction: discord.Interaction):
            if not interaction.user.guild_permissions.manage_guild:
                await interaction.response.send_message(getLocaleString("reportPermissionDenied"), ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            try:
                reportSent = await self.bot.generateAndSendReport(True)
            except Exception as reportError:
                logger.error(f"Manual report command failed: {str(reportError)}", exc_info=True)
                reportSent = False
            if reportSent:
                await interaction.followup.send(getLocaleString("reportSent", channelId=config.logChannelId), ephemeral=True)
            else:
                await interaction.followup.send(getLocaleString("reportFailed"), ephemeral=True)

        @self.bot.tree.command(name="replaydeadletters", description=getLocaleString("replayDescription"), guild=discord.Object(id=config.targetGuildId))
        async def replayDeadLettersCommand(interaction: discord.Interaction):
            if not interaction.user.guild_permissions.manage_guild:
                await interaction.response.send_message(getLocaleString("reportPermissionDenied"), ephemeral=True)
                return
            await interaction.response.defer(ephemeral=True)
            try:
                count = await self.bot.logDispatcher.replayDeadLetters(limit=25)
                message = getLocaleString("replaySuccess", count=count) if count > 0 else getLocaleString("replayEmpty")
                await interaction.followup.send(message, ephemeral=True)
            except Exception as replayError:
                logger.error(f"Replay command failed: {str(replayError)}", exc_info=True)
                await interaction.followup.send(getLocaleString("reportFailed"), ephemeral=True)

    async def queueEditLog(self, payload):
        messageId = payload["messageId"]
        self.pendingEdits[messageId] = payload["newContent"]
        pending = self.editFlushTasks.get(messageId)
        if pending:
            pending["payload"] = payload
            return
        holder = {"payload": payload}
        self.editFlushTasks[messageId] = holder

        async def flush():
            try:
                await asyncio.sleep(self.EDIT_COALESCE_SECONDS)
                while True:
                    current = holder["payload"]
                    holder["payload"] = None
                    if current is None:
                        break
                    await self.bot.logDispatcher.enqueueLogAction(current)
                    if holder["payload"] is None:
                        break
            finally:
                self.editFlushTasks.pop(messageId, None)
                await self.dropPendingEditWhenCommitted(messageId)

        holder["task"] = asyncio.create_task(flush())

    async def dropPendingEditWhenCommitted(self, messageId):
        pendingContent = self.pendingEdits.get(messageId)
        if pendingContent is None:
            return
        row = await asyncio.to_thread(self.bot.databaseManager.getMessage, messageId)
        if row is None or (row[9] if len(row) > 9 else None) == pendingContent:
            self.pendingEdits.pop(messageId, None)

    async def flushPendingEdits(self, timeout=5.0):
        tasks = [holder.get("task") for holder in self.editFlushTasks.values() if holder.get("task")]
        if not tasks:
            return
        await asyncio.wait(tasks, timeout=timeout)

    async def retryInitialization(self):
        while not self.isInitialized:
            await asyncio.sleep(60)
            if self.isInitialized:
                return
            targetGuild = self.bot.get_guild(config.targetGuildId)
            if not targetGuild:
                continue
            if await self.bot.databaseManager.initDatabaseLocked():
                async with self.initLock:
                    if self.isInitialized:
                        return
                    self.bot.databaseManager.startWorker(asyncio.get_running_loop())
                    self.bot.mediaManager.initialize()
                    if not self.bot.mediaManager.cacheTask:
                        self.bot.mediaManager.cacheTask = asyncio.get_running_loop().create_task(self.bot.mediaManager.cleanCacheTask())
                    try:
                        await self.bot.tree.sync(guild=discord.Object(id=config.targetGuildId))
                    except Exception as syncError:
                        logger.error(f"Slash sync error during retry init: {str(syncError)}")
                    self.bot.logDispatcher.startWorkers(asyncio.get_running_loop())
                    self.startupScanTask = asyncio.create_task(self.bot.startupScanner.executeScan(targetGuild))
                    self.isInitialized = True
                await self.bot.updateBotPresence(isSyncing=True)

    async def clearBulkCacheDelayed(self, messageIds):
        await asyncio.sleep(12)
        async with self.bulkLock:
            for mId in messageIds:
                self.bulkDeletedIds.discard(mId)
