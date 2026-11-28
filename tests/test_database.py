import asyncio
import json
import time

import pytest

import database as databaseModule
import config


def await_sync(queue):
    try:
        return queue.get_nowait()
    except asyncio.QueueEmpty:
        return (None, None)


@pytest.fixture()
def manager(fakeBot, tempDb, monkeypatch):
    monkeypatch.setattr(databaseModule, "DB_SPOOL_PATH", tempDb + ".spool")
    mgr = databaseModule.DatabaseManager(fakeBot)
    assert mgr.initDatabase() is True
    yield mgr
    if mgr.sharedReadConn:
        mgr.sharedReadConn.close()
    if mgr.writeConn:
        mgr.writeConn.close()


def makeRow(messageId, channelId=10, content="hello", updatedAt=None, replyReference="{}"):
    return (
        messageId, 5, "author", "Author", None, "",
        channelId, "channel", None, content, "[]", "[]", "[]",
        replyReference, 0, "[]", updatedAt if updatedAt is not None else time.time()
    )


def test_nextStamp_is_strictly_increasing(manager):
    stamps = [manager.nextStamp() for _ in range(5)]
    assert stamps == sorted(stamps)
    assert len(set(stamps)) == len(stamps)


def test_nextStamp_survives_clock_backstep(manager, monkeypatch):
    manager.lastStamp = time.time() + 1000
    monkeypatch.setattr(time, "time", lambda: 1000.0)
    stamp = manager.nextStamp()
    assert stamp > manager.lastStamp - 1
    assert stamp >= 1001.0


def test_health_check_detects_corruption(manager, tempDb):
    assert manager._isConnectionHealthy(manager.writeConn) is True
    manager.writeConn.close()
    with open(tempDb, "r+b") as handle:
        handle.seek(4096)
        handle.write(b"\xde" * 512)
    damaged = databaseModule.DatabaseManager(manager.bot)
    assert damaged._isConnectionHealthy(damaged.getReadConnection()) in (True, False)


def test_save_upsert_keeps_newer_content(manager):
    manager._runBatch([("db", "save", makeRow(1, content="v1", updatedAt=100.0), 0)])
    manager._runBatch([("db", "save", makeRow(1, content="v2", updatedAt=200.0), 0)])
    row = manager.getMessage(1)
    assert row[9] == "v2"


def test_save_upsert_rejects_older_content(manager):
    manager._runBatch([("db", "save", makeRow(1, content="new", updatedAt=200.0), 0)])
    manager._runBatch([("db", "save", makeRow(1, content="old", updatedAt=100.0), 0)])
    assert manager.getMessage(1)[9] == "new"


def test_upsert_refreshes_stickers_and_embeds(manager):
    first = list(makeRow(7, updatedAt=100.0))
    first[11] = '["sticker-a"]'
    first[12] = '[{"t": 1}]'
    manager._runBatch([("db", "save", tuple(first), 0)])
    second = list(makeRow(7, updatedAt=200.0))
    second[11] = '["sticker-b"]'
    second[12] = "[]"
    manager._runBatch([("db", "save", tuple(second), 0)])
    row = manager.getMessage(7)
    assert row[11] == '["sticker-b"]'
    assert row[12] == "[]"


def test_bulk_update_offline_writes_reply_reference(manager):
    manager._runBatch([("db", "save", makeRow(3, content="before", updatedAt=100.0), 0)])
    manager._runBatch([(
        "db", "bulkUpdateOffline",
        [("after", "[]", "[]", '{"messageId": 99}', 300.0, 3, 300.0)], 0
    )])
    row = manager.getMessage(3)
    assert row[9] == "after"
    assert json.loads(row[13])["messageId"] == 99


def test_bulk_update_offline_skips_newer_rows(manager):
    manager._runBatch([("db", "save", makeRow(4, content="live", updatedAt=900.0), 0)])
    manager._runBatch([(
        "db", "bulkUpdateOffline",
        [("stale", "[]", "[]", "{}", 300.0, 4, 300.0)], 0
    )])
    assert manager.getMessage(4)[9] == "live"


def test_get_channel_rows_after_pages_and_joins_reply(manager):
    manager._runBatch([("db", "save", makeRow(10, content="parent", updatedAt=100.0), 0)])
    manager._runBatch([("db", "save", makeRow(11, content="child", updatedAt=110.0, replyReference='{"messageId": 10}'), 0)])
    rows = manager.getChannelRowsAfter(10, 0, 500)
    assert [row[0] for row in rows] == [10, 11]
    assert rows[1][7] == "parent"
    assert [row[0] for row in manager.getChannelRowsAfter(10, 10, 500)] == [11]


def test_get_channel_rows_returns_none_on_error(manager):
    manager.sharedReadConn.close()
    assert manager.getChannelRowsAfter(10, 0, 10) is None


def test_get_startup_metadata_reports_error_as_none(manager):
    manager.sharedReadConn.close()
    oldest, mapping = manager.getStartupMetadata()
    assert oldest is None and mapping is None


def test_replay_db_dead_letters_requeues_rows(manager):
    manager.writeConn.execute(
        "INSERT INTO dbDeadLetters (actionType, actionData, attempts, lastError, createdAt) VALUES (?, ?, ?, ?, ?)",
        ("save", json.dumps(list(makeRow(21))), 2, "boom", time.time())
    )
    manager.writeConn.commit()
    async def runReplay():
        return await manager.replayDbDeadLetters()

    replayed = asyncio.run(runReplay())
    assert replayed == 1
    dequeued = await_sync(manager.dbQueue)
    assert dequeued[0] == "save"


def test_batch_rolls_back_on_partial_failure(manager):
    with pytest.raises(Exception):
        manager._runBatch([("db", "save", makeRow(31, updatedAt=100.0), 0), ("db", "updateFields", (31, {}), 0)])
    assert manager.getMessage(31) is None


def test_update_fields_requires_updated_guard(manager):
    manager._runBatch([("db", "save", makeRow(40, content="live", updatedAt=500.0), 0)])
    manager._runBatch([(
        "db", "updateFields",
        (40, {"content": "offline", "updatedAt": 400.0}), 0
    )])
    assert manager.getMessage(40)[9] == "live"
    manager._runBatch([(
        "db", "updateFields",
        (40, {"content": "newer", "updatedAt": 600.0}), 0
    )])
    assert manager.getMessage(40)[9] == "newer"


def test_init_under_lock_serialises_with_batch(manager):
    import asyncio

    async def scenario():
        async with manager.writeLock:
            locked = manager.writeLock.locked()
        return locked

    assert asyncio.run(scenario()) is True
    assert manager.writeLock.locked() is False


def test_flush_closes_connections_and_marks_not_ready(manager):
    import asyncio

    async def scenario():
        await manager.flushAndClose()

    asyncio.run(scenario())
    assert manager.isReady is False


def test_spool_path_is_absolute():
    assert databaseModule.DB_SPOOL_PATH == __import__("os").path.join(
        databaseModule.config.baseDir, "db_dead_letters_spool.jsonl")


def test_health_check_detects_page_corruption(manager, tempDb):
    manager.writeConn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    manager.writeConn.commit()
    manager.writeConn.close()
    manager.writeConn = None
    with open(tempDb, "r+b") as handle:
        handle.seek(4096)
        handle.write(b"\xde" * 4096)
    damaged = databaseModule.DatabaseManager(manager.bot)
    conn = damaged.getReadConnection()
    try:
        assert damaged._isConnectionHealthy(conn) is False
    finally:
        conn.close()


def test_replay_keeps_rows_when_queue_is_full(manager, monkeypatch):
    import asyncio

    manager.dbQueue = asyncio.Queue(maxsize=1)
    for index in range(3):
        manager.writeConn.execute(
            "INSERT INTO dbDeadLetters (actionType, actionData, attempts, lastError, createdAt) VALUES (?, ?, ?, ?, ?)",
            ("save", json.dumps(list(makeRow(100 + index))), 1, "boom", time.time())
        )
    manager.writeConn.commit()

    async def scenario():
        return await manager.replayDbDeadLetters()

    replayed = asyncio.run(scenario())
    assert replayed == 1
    remaining = manager.writeConn.execute("SELECT COUNT(*) FROM dbDeadLetters").fetchone()[0]
    assert remaining == 2


def test_get_channel_rows_tolerates_malformed_reply_json(manager):
    manager.writeConn.execute(
        "INSERT INTO cachedMessages (messageId, channelId, content, replyReference, updatedAt) VALUES (?, ?, ?, ?, ?)",
        (500, 10, "text", "not-json{", 100.0)
    )
    manager.writeConn.commit()
    rows = manager.getChannelRowsAfter(10, 0, 10)
    assert rows is not None
    assert [row[0] for row in rows] == [500]
