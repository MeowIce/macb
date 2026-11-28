import sqlite3
import asyncio
import logging
import time
import os
import json
import config

logger = logging.getLogger("MacbLogger")

DEAD_LETTER_MAX_ATTEMPTS = 3
DB_SPOOL_PATH = os.path.join(config.baseDir, "db_dead_letters_spool.jsonl")
BATCH_SIZE = 100
BATCH_ROW_BUDGET = 2500
BATCH_PROGRESS_INTERVAL = 20


def actionRowCount(actionType, actionData):
    if actionType in ("bulkSave", "bulkUpdateOffline", "bulkDelete"):
        try:
            return len(actionData)
        except TypeError:
            return 1
    return 1
UPDATABLE_FIELDS = frozenset({
    "content", "attachments", "stickers", "embeds", "replyReference",
    "contentTypes", "authorName", "authorDisplayName", "authorGlobalName",
    "authorAvatar", "channelName", "parentChannelName", "updatedAt"
})


class DatabaseManager:
    def __init__(self, bot, metricsTracker=None):
        self.bot = bot
        self.metricsTracker = metricsTracker
        self.writeConn = None
        self.dbQueue = asyncio.Queue(maxsize=config.maxDbQueueSize)
        self.retryQueue = asyncio.Queue(maxsize=config.maxDbQueueSize)
        self.writeLock = asyncio.Lock()
        self.workerTask = None
        self.isReady = False
        self.isBatchActive = False
        self.lastBatchProgressAt = 0.0
        self.lastStamp = 0.0

    def nextStamp(self):
        self.lastStamp = max(time.time(), self.lastStamp + 0.000001)
        return self.lastStamp

    def getReadConnection(self):
        conn = sqlite3.connect(config.dbPath, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _isConnectionHealthy(self, conn):
        if not conn:
            return False
        try:
            row = conn.execute("PRAGMA quick_check(1)").fetchone()
            return bool(row) and row[0] == "ok"
        except Exception:
            return False

    def initDatabase(self):
        try:
            if not self._isConnectionHealthy(self.writeConn):
                if self.writeConn:
                    try:
                        self.writeConn.close()
                    except Exception:
                        pass
                self.writeConn = sqlite3.connect(config.dbPath, check_same_thread=False)
                self.writeConn.execute("PRAGMA journal_mode=WAL;")
                self.writeConn.execute("PRAGMA busy_timeout=5000;")
                self.writeConn.execute("PRAGMA synchronous=NORMAL;")
                self.writeConn.execute("PRAGMA mmap_size=268435456;")
                self.writeConn.execute("PRAGMA cache_size=-64000;")
                self.writeConn.execute("PRAGMA temp_store=MEMORY;")


            cursor = self.writeConn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS cachedMessages (
                    messageId INTEGER PRIMARY KEY,
                    authorId INTEGER,
                    authorName TEXT,
                    authorDisplayName TEXT,
                    authorGlobalName TEXT,
                    authorAvatar TEXT,
                    channelId INTEGER,
                    channelName TEXT,
                    parentChannelName TEXT,
                    content TEXT,
                    attachments TEXT,
                    stickers TEXT,
                    embeds TEXT,
                    replyReference TEXT,
                    messageType INTEGER,
                    contentTypes TEXT,
                    updatedAt REAL DEFAULT 0.0
                )
            """)
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_channel_msg ON cachedMessages(channelId, messageId DESC);")
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS dbDeadLetters (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    actionType TEXT,
                    actionData TEXT,
                    attempts INTEGER,
                    lastError TEXT,
                    createdAt REAL
                )
            """)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS logDeadLetters (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    logType TEXT,
                    payload TEXT,
                    attempts INTEGER,
                    lastError TEXT,
                    createdAt REAL,
                    claimedAt REAL DEFAULT 0.0
                )
            """)
            try:
                cursor.execute("ALTER TABLE cachedMessages ADD COLUMN updatedAt REAL DEFAULT 0.0")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE logDeadLetters ADD COLUMN claimedAt REAL DEFAULT 0.0")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE channelScanState ADD COLUMN resumeBeforeId INTEGER DEFAULT 0")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE channelScanState ADD COLUMN lastSeenMessageId INTEGER DEFAULT 0")
            except sqlite3.OperationalError:
                pass
            try:
                cursor.execute("ALTER TABLE channelScanState ADD COLUMN lastCheckAt REAL DEFAULT 0.0")
            except sqlite3.OperationalError:
                pass
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS channelScanState (
                    channelId INTEGER PRIMARY KEY,
                    lastFullSweepAt REAL DEFAULT 0.0,
                    resumeBeforeId INTEGER DEFAULT 0,
                    lastSeenMessageId INTEGER DEFAULT 0,
                    lastCheckAt REAL DEFAULT 0.0
                )
            """)
            self.writeConn.commit()
            row = cursor.execute("SELECT MAX(updatedAt) FROM cachedMessages").fetchone()
            if row and row[0] is not None:
                try:
                    self.lastStamp = max(self.lastStamp, float(row[0]))
                except (TypeError, ValueError):
                    logger.warning("Ignoring non-numeric updatedAt seed in cachedMessages")
            cursor.close()
            self.isReady = True
            return True
        except Exception as ex:
            logger.critical(f"Database initialization failed: {str(ex)}")
            self.isReady = False
            return False

    async def initDatabaseLocked(self):
        async with self.writeLock:
            return await asyncio.to_thread(self.initDatabase)

    def startWorker(self, loop):
        if self.isReady and (self.workerTask is None or self.workerTask.done()):
            self.workerTask = loop.create_task(self.dbWorker())
            self.workerTask.add_done_callback(self._onWorkerDone)
            loop.create_task(self.replayDbDeadLetters())
            loop.create_task(self.replayDbSpool())

    def _onWorkerDone(self, task):
        if task.cancelled():
            return
        ex = task.exception()
        if ex:
            logger.error(f"Database worker stopped with error: {str(ex)}", exc_info=ex)

    async def enqueueAction(self, actionType, actionData):
        if not self.isReady:
            logger.warning(f"DB not ready; dropping action {actionType}")
            return False
        try:
            await asyncio.wait_for(self.dbQueue.put((actionType, actionData)), timeout=5.0)
            if self.metricsTracker:
                self.metricsTracker.updateDbQueue(self.dbQueue.qsize())
            return True
        except asyncio.TimeoutError:
            logger.error(f"DB queue full; persisting action {actionType} to dead letter")
            if self.metricsTracker:
                self.metricsTracker.incrementQueueDropped()
            persisted = await self._persistDeadLetter(actionType, actionData, 0, "db queue full timeout")
            return bool(persisted)

        except Exception as ex:
            logger.error(f"Error enqueuing database action: {str(ex)}")
            return False

    def _writeSpoolEntry(self, spoolEntry):
        with open(DB_SPOOL_PATH, "a", encoding="utf-8") as spoolFile:
            spoolFile.write(json.dumps(spoolEntry, ensure_ascii=False) + "\n")

    async def _persistDeadLetter(self, actionType, actionData, attempts, errorMsg):
        persisted = False
        try:
            if self.writeConn and self.isReady:
                dataStr = json.dumps(actionData) if not isinstance(actionData, str) else actionData
                async with self.writeLock:
                    cursor = self.writeConn.cursor()
                    cursor.execute(
                        "INSERT INTO dbDeadLetters (actionType, actionData, attempts, lastError, createdAt) VALUES (?, ?, ?, ?, ?)",
                        (actionType, dataStr, attempts, str(errorMsg), time.time())
                    )
                    self.writeConn.commit()
                    cursor.close()
                persisted = True
                if self.metricsTracker:
                    self.metricsTracker.incrementDeadLettered()
                logger.critical(f"Persisted dead-letter DB action: {actionType} (attempts: {attempts})")
        except Exception as ex:
            logger.critical(f"Failed to persist dead-letter action to SQLite: {str(ex)}")

        if not persisted:
            try:
                spoolEntry = {
                    "actionType": actionType,
                    "actionData": actionData,
                    "attempts": attempts,
                    "lastError": str(errorMsg),
                    "createdAt": time.time()
                }
                await asyncio.to_thread(self._writeSpoolEntry, spoolEntry)
                if self.metricsTracker:
                    self.metricsTracker.incrementDeadLettered()
                logger.critical(f"Spooled dead-letter DB action to disk: {actionType}")
                persisted = True
            except Exception as spoolEx:
                if self.metricsTracker:
                    self.metricsTracker.incrementDeadLetterPersistFailed()
                logger.critical(f"Disk spool fallback failed: {str(spoolEx)}")
        return persisted

    def _readDbSpool(self):
        if not os.path.exists(DB_SPOOL_PATH):
            return []
        entries = []
        with open(DB_SPOOL_PATH, "r", encoding="utf-8") as spoolFile:
            for line in spoolFile:
                line = line.strip()
                if not line:
                    continue
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        return entries

    def _archiveDbSpool(self):
        if os.path.exists(DB_SPOOL_PATH):
            os.replace(DB_SPOOL_PATH, DB_SPOOL_PATH + ".replayed")

    async def replayDbSpool(self):
        if not self.isReady:
            return 0
        try:
            entries = await asyncio.to_thread(self._readDbSpool)
        except Exception as ex:
            logger.error(f"Failed to read DB dead-letter spool: {str(ex)}")
            return 0
        replayed = 0
        pending = []
        for entry in entries:
            actionType = entry.get("actionType")
            actionData = entry.get("actionData")
            if not actionType:
                continue
            try:
                self.dbQueue.put_nowait((actionType, actionData))
            except asyncio.QueueFull:
                pending.append(entry)
                continue
            replayed += 1
        if pending:
            logger.warning(f"DB queue full; {len(pending)} spooled actions stay in the spool for the next replay")
            return replayed
        try:
            await asyncio.to_thread(self._archiveDbSpool)
        except Exception as ex:
            logger.error(f"Failed to archive DB dead-letter spool: {str(ex)}")
        if replayed:
            logger.info(f"Replayed {replayed} spooled dead-letter DB actions")
        return replayed

    def _loadDbDeadLetterRows(self):
        cursor = self.writeConn.cursor()
        cursor.execute("SELECT id, actionType, actionData, attempts FROM dbDeadLetters ORDER BY id ASC")
        rows = cursor.fetchall()
        cursor.close()
        return rows

    def _deleteDbDeadLetterRows(self, rowIds):
        if not rowIds:
            return
        cursor = self.writeConn.cursor()
        cursor.executemany("DELETE FROM dbDeadLetters WHERE id = ?", [(rowId,) for rowId in rowIds])
        self.writeConn.commit()
        cursor.close()

    async def replayDbDeadLetters(self):
        if not self.isReady or not self.writeConn:
            return 0
        try:
            async with self.writeLock:
                rows = await asyncio.to_thread(self._loadDbDeadLetterRows)
        except Exception as ex:
            logger.error(f"Failed to load DB dead letters for replay: {str(ex)}")
            return 0
        replayed = 0
        replayedIds = []
        for rowId, actionType, actionData, attempts in rows:
            try:
                payload = json.loads(actionData) if isinstance(actionData, str) else actionData
            except Exception:
                logger.error(f"Dropping unreadable DB dead letter {rowId} of type {actionType}")
                replayedIds.append(rowId)
                continue
            try:
                self.dbQueue.put_nowait((actionType, payload))
            except asyncio.QueueFull:
                logger.warning(f"DB queue full during dead-letter replay; {len(rows) - replayed} actions stay in the table")
                break
            replayedIds.append(rowId)
            replayed += 1
        try:
            async with self.writeLock:
                await asyncio.to_thread(self._deleteDbDeadLetterRows, replayedIds)
        except Exception as delEx:
            logger.error(f"Failed to clear replayed DB dead letters (will replay again): {str(delEx)}")
        if replayed:
            logger.info(f"Replayed {replayed} dead-letter DB actions into the write queue")
        return replayed

    def _requeueFailedActions(self, normalizedActions):
        for qName, actType, actData, attempts in normalizedActions:
            nextAttempts = attempts + 1
            if nextAttempts < DEAD_LETTER_MAX_ATTEMPTS:
                try:
                    self.retryQueue.put_nowait((actType, actData, nextAttempts))
                    if self.metricsTracker:
                        self.metricsTracker.incrementRetryEnqueued()
                except asyncio.QueueFull:
                    logger.warning(f"Retry queue full during cancel recovery; action {actType} dropped to dead letter")
            else:
                logger.warning(f"Batch failed after retries during cancel; action {actType} needs manual recovery")

    def _runBatch(self, normalizedActions):
        cursor = self.writeConn.cursor()
        try:
            for index, (qName, actType, actData, attempts) in enumerate(normalizedActions, start=1):
                if actType == "save":
                    cursor.execute("""
                        INSERT INTO cachedMessages (
                            messageId, authorId, authorName, authorDisplayName, authorGlobalName, authorAvatar,
                            channelId, channelName, parentChannelName, content, attachments, stickers, embeds,
                            replyReference, messageType, contentTypes, updatedAt
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(messageId) DO UPDATE SET
                            authorName=excluded.authorName,
                            authorDisplayName=excluded.authorDisplayName,
                            authorGlobalName=excluded.authorGlobalName,
                            authorAvatar=excluded.authorAvatar,
                            content=excluded.content,
                            attachments=excluded.attachments,
                            stickers=excluded.stickers,
                            embeds=excluded.embeds,
                            replyReference=excluded.replyReference,
                            contentTypes=excluded.contentTypes,
                            updatedAt=excluded.updatedAt
                        WHERE excluded.updatedAt >= cachedMessages.updatedAt
                    """, actData)
                elif actType == "bulkSave":
                    cursor.executemany("""
                        INSERT INTO cachedMessages (
                            messageId, authorId, authorName, authorDisplayName, authorGlobalName, authorAvatar,
                            channelId, channelName, parentChannelName, content, attachments, stickers, embeds,
                            replyReference, messageType, contentTypes, updatedAt
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(messageId) DO UPDATE SET
                            authorName=excluded.authorName,
                            authorDisplayName=excluded.authorDisplayName,
                            authorGlobalName=excluded.authorGlobalName,
                            authorAvatar=excluded.authorAvatar,
                            content=excluded.content,
                            attachments=excluded.attachments,
                            stickers=excluded.stickers,
                            embeds=excluded.embeds,
                            replyReference=excluded.replyReference,
                            contentTypes=excluded.contentTypes,
                            updatedAt=excluded.updatedAt
                        WHERE excluded.updatedAt >= cachedMessages.updatedAt
                    """, actData)
                elif actType == "bulkUpdateOffline":
                    cursor.executemany(
                        "UPDATE cachedMessages SET content=?, attachments=?, contentTypes=?, replyReference=?, updatedAt=? WHERE messageId=? AND updatedAt <= ?",
                        actData
                    )
                elif actType == "bulkDelete":
                    cursor.executemany("DELETE FROM cachedMessages WHERE messageId = ?", [(mId,) for mId in actData])
                elif actType == "delete":
                    cursor.execute("DELETE FROM cachedMessages WHERE messageId = ?", (actData,))
                elif actType == "updateFields":
                    mId, fields = actData
                    illegalKeys = set(fields) - UPDATABLE_FIELDS
                    if illegalKeys:
                        raise ValueError(f"updateFields rejected unknown columns: {sorted(illegalKeys)}")
                    setClauses = ", ".join([f"{k} = ?" for k in fields.keys()])
                    values = list(fields.values()) + [mId]
                    if "updatedAt" in fields:
                        values.append(fields["updatedAt"])
                        cursor.execute(f"UPDATE cachedMessages SET {setClauses} WHERE messageId = ? AND updatedAt <= ?", values)
                    else:
                        cursor.execute(f"UPDATE cachedMessages SET {setClauses} WHERE messageId = ?", values)
                if index % BATCH_PROGRESS_INTERVAL == 0:
                    self.lastBatchProgressAt = time.perf_counter()
                    if getattr(self.bot, "watchdog", None):
                        self.bot.watchdog.feedHeartbeat("DatabaseWorker")
            self.writeConn.commit()
        except BaseException:
            try:
                self.writeConn.rollback()
            except Exception:
                pass
            raise
        finally:
            try:
                cursor.close()
            except Exception:
                pass

    async def dbWorker(self):
        while True:
            trackedItems = []
            normalizedActions = []
            try:
                try:
                    actionItem = self.retryQueue.get_nowait()
                    trackedItems.append(("retry", actionItem))
                except asyncio.QueueEmpty:
                    try:
                        actionItem = await asyncio.wait_for(self.dbQueue.get(), timeout=1.0)
                        trackedItems.append(("db", actionItem))
                    except asyncio.TimeoutError:
                        if getattr(self.bot, "watchdog", None):
                            self.bot.watchdog.feedHeartbeat("DatabaseWorker")
                        continue

                rowBudget = 0
                for _, firstItem in trackedItems:
                    rowBudget += actionRowCount(firstItem[0], firstItem[1])
                while len(trackedItems) < BATCH_SIZE and rowBudget < BATCH_ROW_BUDGET:
                    try:
                        candidate = ("retry", self.retryQueue.get_nowait())
                    except asyncio.QueueEmpty:
                        try:
                            candidate = ("db", self.dbQueue.get_nowait())
                        except asyncio.QueueEmpty:
                            break
                    rowBudget += actionRowCount(candidate[1][0], candidate[1][1])
                    trackedItems.append(candidate)

                for qName, item in trackedItems:
                    nextAttempts = item[2] if qName == "retry" and len(item) == 3 else 0
                    if qName == "retry":
                        normalizedActions.append((qName, item[0], item[1], nextAttempts))
                    else:
                        normalizedActions.append((qName, item[0], item[1], 0))

                self.isBatchActive = True
                self.lastBatchProgressAt = time.perf_counter()
                batchStart = time.perf_counter()
                failedError = None
                async with self.writeLock:
                    if not self.writeConn:
                        raise RuntimeError("write connection unavailable")
                    batchThread = asyncio.ensure_future(asyncio.to_thread(self._runBatch, normalizedActions))
                    try:
                        await asyncio.shield(batchThread)
                    except asyncio.CancelledError:
                        try:
                            await batchThread
                        except Exception as threadError:
                            logger.error(f"Shielded batch failed during cancel: {str(threadError)}")
                            self._requeueFailedActions(normalizedActions)
                        raise
                    except Exception as batchError:
                        failedError = batchError
                        logger.error(f"Error processing database batch: {str(batchError)}")
                        if not await asyncio.to_thread(self._isConnectionHealthy, self.writeConn):
                            try:
                                self.writeConn.close()
                            except Exception:
                                pass
                            self.writeConn = None
                if self.metricsTracker and failedError is None:
                    self.metricsTracker.recordDbLatency(time.perf_counter() - batchStart)
                    self.metricsTracker.recordThroughput(len(normalizedActions))

                if failedError is not None:
                    for qName, actType, actData, attempts in normalizedActions:
                        nextAttempts = attempts + 1
                        if nextAttempts < DEAD_LETTER_MAX_ATTEMPTS:
                            try:
                                self.retryQueue.put_nowait((actType, actData, nextAttempts))
                                if self.metricsTracker:
                                    self.metricsTracker.incrementRetryEnqueued()
                            except asyncio.QueueFull:
                                await self._persistDeadLetter(actType, actData, nextAttempts, failedError)
                        else:
                            await self._persistDeadLetter(actType, actData, nextAttempts, failedError)
                    if not self.writeConn or not self.isReady:
                        logger.warning("Database write connection is unavailable; worker will exit for watchdog recovery")
                        return
            except asyncio.CancelledError:
                raise
            except Exception as workerError:
                logger.error(f"Error in database worker loop: {str(workerError)}")
                await asyncio.sleep(1)
            finally:
                self.isBatchActive = False
                for qName, _ in trackedItems:
                    if qName == "retry":
                        self.retryQueue.task_done()
                    else:
                        self.dbQueue.task_done()

    def getStartupMetadata(self):
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            cursor.execute("SELECT MIN(messageId) FROM cachedMessages")
            oldestRow = cursor.fetchone()
            oldestId = oldestRow[0] if oldestRow else None
            cursor.execute("SELECT channelId, MAX(messageId) FROM cachedMessages GROUP BY channelId")
            rows = cursor.fetchall()
            cursor.close()
            return oldestId, {row[0]: row[1] for row in rows}
        except Exception as ex:
            logger.error(f"Error fetching startup metadata combo: {str(ex)}")
            return None, None
        finally:
            if conn:
                conn.close()

    def getChannelRowsAfter(self, channelId, afterId, limit=500):
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            cursor.execute(
                "SELECT m.messageId, m.authorId, m.authorName, m.authorAvatar, m.content, m.attachments, m.replyReference, "
                "r.content, m.contentTypes "
                "FROM cachedMessages AS m "
                "LEFT JOIN cachedMessages AS r ON r.messageId = CAST(CASE WHEN json_valid(m.replyReference) THEN json_extract(m.replyReference, '$.messageId') END AS INTEGER) "
                "WHERE m.channelId = ? AND m.messageId > ? ORDER BY m.messageId ASC LIMIT ?",
                (channelId, afterId, limit)
            )
            rows = cursor.fetchall()
            cursor.close()
            return rows
        except Exception as ex:
            logger.error(f"Error reading cached rows after {afterId} for channel {channelId}: {str(ex)}")
            return None
        finally:
            if conn:
                conn.close()

    def getMessagesFromId(self, channelId, minId, limit=500):
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            cursor.execute(
                "SELECT authorId, authorName, authorAvatar, content, attachments, replyReference, contentTypes, messageId, updatedAt "
                "FROM cachedMessages WHERE channelId = ? AND messageId >= ? ORDER BY messageId ASC LIMIT ?",
                (channelId, minId, limit)
            )
            rows = cursor.fetchall()
            cursor.close()
            cacheMap = {}
            for row in rows:
                if row[7] is not None:
                    cacheMap[row[7]] = row[:7] + (row[8],)
            return cacheMap
        except Exception as ex:
            logger.error(f"Error reading messages from ID {minId} for channel {channelId}: {str(ex)}")
            return None
        finally:
            if conn:
                conn.close()

    def getMessage(self, messageId):
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            cursor.execute("SELECT messageId, authorId, authorName, authorDisplayName, authorGlobalName, authorAvatar, channelId, channelName, parentChannelName, content, attachments, stickers, embeds, replyReference, messageType, contentTypes FROM cachedMessages WHERE messageId = ?", (messageId,))
            dataRow = cursor.fetchone()
            cursor.close()
            return dataRow
        except Exception as executionException:
            logger.error(f"Error reading message {messageId}: {str(executionException)}")
            return None
        finally:
            if conn:
                conn.close()

    def getMessagesBulk(self, messageIds):
        if not messageIds:
            return {}
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            result = {}
            chunkSize = 900
            idList = list(messageIds)
            for i in range(0, len(idList), chunkSize):
                chunk = idList[i:i + chunkSize]
                sqlPlaceholders = ", ".join(["?"] * len(chunk))
                sqlQuery = f"SELECT messageId, authorId, authorName, authorDisplayName, authorGlobalName, authorAvatar, channelId, channelName, parentChannelName, content, attachments, stickers, embeds, replyReference, messageType, contentTypes, updatedAt FROM cachedMessages WHERE messageId IN ({sqlPlaceholders})"
                cursor.execute(sqlQuery, chunk)
                for row in cursor.fetchall():
                    result[row[0]] = row
            cursor.close()
            return result
        except Exception as executionException:
            logger.error(f"Error bulk reading messages: {str(executionException)}")
            return {}
        finally:
            if conn:
                conn.close()

    def getTotalMessageCount(self):
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM cachedMessages")
            row = cursor.fetchone()
            cursor.close()
            return row[0] if row else 0
        except Exception as ex:
            logger.error(f"Error counting total messages: {str(ex)}")
            return 0
        finally:
            if conn:
                conn.close()

    def getChannelScanStates(self):
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            cursor.execute(
                "SELECT channelId, lastFullSweepAt, COALESCE(resumeBeforeId, 0), COALESCE(lastSeenMessageId, 0), "
                "COALESCE(lastCheckAt, 0.0) FROM channelScanState"
            )
            rows = cursor.fetchall()
            cursor.close()
            return {row[0]: (row[1], row[2], row[3], row[4]) for row in rows}
        except Exception as ex:
            logger.error(f"Error reading channel scan state: {str(ex)}")
            return {}
        finally:
            if conn:
                conn.close()

    def _writeChannelScanStates(self, entries):
        cursor = self.writeConn.cursor()
        cursor.executemany(
            "INSERT INTO channelScanState (channelId, lastFullSweepAt, resumeBeforeId, lastSeenMessageId, lastCheckAt) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(channelId) DO UPDATE SET lastFullSweepAt = excluded.lastFullSweepAt, "
            "resumeBeforeId = excluded.resumeBeforeId, lastSeenMessageId = excluded.lastSeenMessageId, "
            "lastCheckAt = excluded.lastCheckAt",
            entries
        )
        self.writeConn.commit()
        cursor.close()

    async def saveChannelScanStates(self, entries):
        if not entries:
            return
        try:
            async with self.writeLock:
                await asyncio.to_thread(self._writeChannelScanStates, entries)
        except Exception as ex:
            logger.error(f"Error saving channel scan state: {str(ex)}")

    def getOldestMessageDate(self):
        conn = None
        try:
            conn = self.getReadConnection()
            cursor = conn.cursor()
            cursor.execute("SELECT MIN(messageId) FROM cachedMessages")
            row = cursor.fetchone()
            cursor.close()
            return row[0] if row else None
        except Exception as ex:
            logger.error(f"Error reading oldest message id: {str(ex)}")
            return None
        finally:
            if conn:
                conn.close()

    async def flushAndClose(self):
        workerAlive = self.workerTask is not None and not self.workerTask.done()
        if workerAlive:
            for queue, label in ((self.dbQueue, "DB"), (self.retryQueue, "retry")):
                try:
                    await asyncio.wait_for(queue.join(), timeout=30.0)
                except asyncio.TimeoutError:
                    logger.warning(f"{label} queue drain timed out; {queue.qsize()} actions unprocessed")
        else:
            drained = 0
            for queue in (self.retryQueue, self.dbQueue):
                while True:
                    try:
                        item = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    actionType = item[0]
                    actionData = item[1]
                    attempts = item[2] if len(item) == 3 else 0
                    await self._persistDeadLetter(actionType, actionData, attempts, "worker unavailable at shutdown")
                    queue.task_done()
                    drained += 1
            logger.warning(f"DB worker not running; persisted {drained} queued actions to the dead-letter store")
        if self.workerTask and not self.workerTask.done():
            self.workerTask.cancel()
            try:
                await self.workerTask
            except (asyncio.CancelledError, Exception):
                pass
        self.isReady = False
        if self.writeConn:
            self.writeConn.close()
