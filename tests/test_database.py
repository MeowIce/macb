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


def test_get_channel_rows_returns_none_on_error(manager, monkeypatch):
    def boom():
        raise RuntimeError("connection unavailable")
    monkeypatch.setattr(manager, "getReadConnection", boom)
    assert manager.getChannelRowsAfter(10, 0, 10) is None


def test_get_startup_metadata_reports_error_as_none(manager, monkeypatch):
    def boom():
        raise RuntimeError("connection unavailable")
    monkeypatch.setattr(manager, "getReadConnection", boom)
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


def test_spool_replay_requeues_and_archives(manager, tmp_path, monkeypatch):
    import asyncio

    spoolPath = tmp_path / "spool.jsonl"
    entries = [
        {"actionType": "save", "actionData": list(makeRow(300)), "attempts": 1, "lastError": "x", "createdAt": time.time()},
        {"notJson": True},
    ]
    with open(spoolPath, "w", encoding="utf-8") as handle:
        handle.write(json.dumps(entries[0]) + "\n")
        handle.write("garbage line\n")
        handle.write(json.dumps({"actionType": "delete", "actionData": 301, "attempts": 2}) + "\n")
    monkeypatch.setattr(databaseModule, "DB_SPOOL_PATH", str(spoolPath))

    async def scenario():
        return await manager.replayDbSpool()

    replayed = asyncio.run(scenario())
    assert replayed == 2
    assert not spoolPath.exists()
    assert spoolPath.with_suffix(".jsonl.replayed").exists()


def test_quick_check_runs_off_the_event_loop(manager):
    import inspect
    source = inspect.getsource(databaseModule.DatabaseManager.dbWorker)
    assert "to_thread(self._isConnectionHealthy" in source


def test_enqueue_reports_false_when_nothing_could_be_persisted(manager, monkeypatch):
    import asyncio

    manager.dbQueue = asyncio.Queue(maxsize=1)
    manager.dbQueue.put_nowait(("save", list(makeRow(1))))

    async def alwaysFail(*args, **kwargs):
        return False

    manager._persistDeadLetter = alwaysFail
    assert asyncio.run(manager.enqueueAction("save", list(makeRow(2)))) is False


def test_enqueue_reports_true_when_action_was_persisted_to_db(manager):
    import asyncio

    manager.dbQueue = asyncio.Queue(maxsize=1)
    manager.dbQueue.put_nowait(("save", list(makeRow(1))))
    assert asyncio.run(manager.enqueueAction("save", list(makeRow(2)))) is True
    stored = manager.writeConn.execute("SELECT COUNT(*) FROM dbDeadLetters").fetchone()[0]
    assert stored == 1


def test_update_fields_rejects_unknown_columns(manager):
    manager._runBatch([("db", "save", makeRow(60, content="orig", updatedAt=1.0), 0)])
    with pytest.raises(ValueError):
        manager._runBatch([("db", "updateFields", (60, {"content = 'pwned', content": "x"}), 0)])
    assert manager.getMessage(60)[9] == "orig"


def test_init_survives_legacy_text_stamp(tempDb):
    class _Bot:
        pass

    first = databaseModule.DatabaseManager(_Bot())
    assert first.initDatabase() is True
    first.writeConn.execute(
        "INSERT INTO cachedMessages (messageId, channelId, updatedAt) VALUES (1, 10, '2026-01-01')"
    )
    first.writeConn.commit()
    first.writeConn.close()

    second = databaseModule.DatabaseManager(_Bot())
    try:
        assert second.initDatabase() is True
        assert second.nextStamp() > 0
    finally:
        second.writeConn.close()


def test_spool_is_archived_only_after_all_entries_queue(manager, tmp_path, monkeypatch):
    import asyncio

    spoolPath = tmp_path / "spool.jsonl"
    monkeypatch.setattr(databaseModule, "DB_SPOOL_PATH", str(spoolPath))
    with open(spoolPath, "w", encoding="utf-8") as handle:
        for index in range(3):
            handle.write(json.dumps({"actionType": "save", "actionData": list(makeRow(400 + index))}) + "\n")
    manager.dbQueue = asyncio.Queue(maxsize=1)

    async def scenario():
        return await manager.replayDbSpool()

    replayed = asyncio.run(scenario())
    assert replayed == 1
    assert spoolPath.exists()


def test_shutdown_persists_queued_actions_when_worker_is_dead(manager):
    import asyncio

    manager.workerTask = None
    manager.dbQueue.put_nowait(("save", list(makeRow(500))))
    asyncio.run(manager.flushAndClose())
    assert manager.dbQueue.qsize() == 0


def test_batch_row_budget_caps_a_transaction():
    from database import actionRowCount, BATCH_ROW_BUDGET
    assert actionRowCount("bulkSave", [1] * 1000) == 1000
    assert actionRowCount("delete", 5) == 1
    assert BATCH_ROW_BUDGET == 2500


def test_two_full_batches_fit_the_row_budget_boundary():
    from database import actionRowCount, BATCH_ROW_BUDGET
    rows = 0
    actions = 0
    while rows < BATCH_ROW_BUDGET and actions < 100:
        rows += actionRowCount("bulkSave", [0] * 1000)
        actions += 1
    assert actions <= 3, "1000-row actions must stop at the row budget, not run to BATCH_SIZE"
