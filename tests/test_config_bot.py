import os
import asyncio
import json
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

import config
import localization
import bot as botModule


def runReadInt(monkeypatch, name, value, default=5, minimum=1):
    if value is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, value)
    return config.readInt(name, default, minimum)


def test_read_int_accepts_plain_value(monkeypatch):
    assert runReadInt(monkeypatch, "MACB_TEST_INT", "42") == 42


def test_read_int_rejects_garbage(monkeypatch):
    with pytest.raises(SystemExit):
        runReadInt(monkeypatch, "MACB_TEST_INT", "30 # tuned")


def test_read_int_rejects_below_minimum(monkeypatch):
    with pytest.raises(SystemExit):
        runReadInt(monkeypatch, "MACB_TEST_INT", "0")


def test_read_choice_normalises_case_and_space(monkeypatch):
    monkeypatch.setenv("MACB_TEST_CHOICE", "  HOURLY ")
    assert config.readChoice("MACB_TEST_CHOICE", "hourly", ("hourly", "daily")) == "hourly"


def test_read_choice_rejects_unknown(monkeypatch):
    monkeypatch.setenv("MACB_TEST_CHOICE", "hourlyy")
    with pytest.raises(SystemExit):
        config.readChoice("MACB_TEST_CHOICE", "hourly", ("hourly", "daily"))


def test_resolve_path_is_relative_to_project(monkeypatch):
    resolved = config.resolvePath("data/chatlog.db", "chatlog.db")
    assert os.path.isabs(resolved)
    assert resolved.startswith(config.baseDir)


def test_locale_maps_have_identical_keys():
    assert set(localization.stringsMap["vi"]) == set(localization.stringsMap["en"])


def test_locale_required_keys_exist():
    for key in ("consoleReportHeader", "unknown", "targetLogChannelIdField", "scanStateField", "editFieldsChanged"):
        assert localization.stringsMap["vi"].get(key)
        assert localization.stringsMap["en"].get(key)


def test_get_locale_string_formats_placeholders():
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(config, "botLang", "en")
    assert "SYSTEM" in localization.getLocaleString("consoleReportHeader", type="HOURLY")
    monkeypatch.setattr(config, "botLang", "vi")
    assert "Không rõ" == localization.getLocaleString("unknown")
    monkeypatch.undo()


def test_no_unused_or_duplicate_locale_keys():
    import ast
    import pathlib
    projectRoot = pathlib.Path(config.baseDir)
    used = set()
    for path in projectRoot.glob("*.py"):
        if path.name == "localization.py":
            continue
        text = path.read_text(encoding="utf-8")
        for chunk in text.split("getLocaleString("):
            if len(chunk) > 1 and chunk[0] in "\"'":
                quote = chunk[0]
                end = chunk.find(quote, 1)
                if end > 0:
                    used.add(chunk[1:end])
    defined = set(localization.stringsMap["en"])
    unused = {key for key in defined - used if not key.startswith("reportSchedule")}
    allowed = {"yes", "no", "botStarting", "periodicReportDaily", "scanCompleteSyncStr", "watchdogStagnation",
               "scanCompleteFirstStr", "channelScanStartLog", "channelScanDoneLog", "scanTotals", "scanSlotLine",
               "channelScanIdleLog", "scanSlotsHidden"}
    assert not (unused - allowed), sorted(unused - allowed)


def test_env_example_has_no_bom_and_no_dead_keys():
    raw = open(os.path.join(config.baseDir, ".env.example"), "rb").read()
    assert not raw.startswith(b"\xef\xbb\xbf")
    text = raw.decode("utf-8")
    assert "CACHE_DIR=mediacache" in text
    assert "SCAN_SIZE=" not in text
    assert "TARGET_GUILD_ID=\r\n" in text or "TARGET_GUILD_ID=\n" in text


def test_sigterm_handler_registered():
    source = open(os.path.join(config.baseDir, "bot.py"), encoding="utf-8").read()
    assert "SIGTERM" in source
    assert "requestShutdown" in source
    assert "add_signal_handler" in source


def test_metrics_tracker_records_and_ewma():
    tracker = botModule.MetricsTracker()
    tracker.recordDbLatency(0.5)
    tracker.recordDbLatency(0.1)
    assert 0.1 < tracker.dbLatencyEwma < 0.5
    tracker.incrementDeadLettered()
    tracker.incrementRetryEnqueued()
    tracker.incrementDeadLetterPersistFailed()
    assert tracker.deadLetteredCount == 1
    assert tracker.retryEnqueuedCount == 1
    assert tracker.deadLetterPersistFailedCount == 1


def test_throughput_counts_real_work():
    tracker = botModule.MetricsTracker()
    tracker.lastThroughputCheck = time.perf_counter() - 1.5
    tracker.recordThroughput(10)
    assert tracker.currentThroughputRps > 0


def test_report_counters_restored_when_send_fails(fakeBot):
    class FailingChannel:
        async def send(self, **kwargs):
            raise RuntimeError("boom")

    class FakeImpl(botModule.MACB):
        def __init__(self):
            pass

    implementation = FakeImpl()
    implementation.logDispatcher = SimpleNamespace(logChannelId=0)
    implementation.hourlyNewMessages = 3
    implementation.hourlyEditedMessages = 2
    implementation.hourlyDeletedMessages = 1
    implementation.takeReportCounters = lambda: botModule.MACB.takeReportCounters(implementation)
    implementation.restoreReportCounters = lambda snapshot: botModule.MACB.restoreReportCounters(implementation, snapshot)
    console = []

    async def scenario():
        fakeBot.logDispatcher = SimpleNamespace(logChannelId=10)
        fakeBot.get_channel = lambda channelId: FailingChannel()
        fakeBot.fetch_channel = lambda channelId: None
        implementation.get_channel = fakeBot.get_channel
        implementation.fetch_channel = fakeBot.fetch_channel
        implementation.databaseManager = SimpleNamespace(
            getTotalMessageCount=lambda: 0
        )
        return await botModule.MACB.generateAndSendReport(implementation, False)

    result = asyncio.run(scenario())
    assert result is False
    assert (implementation.hourlyNewMessages, implementation.hourlyEditedMessages, implementation.hourlyDeletedMessages) == (3, 2, 1)


def test_watchdog_has_branch_for_every_heartbeat_name():
    import inspect
    source = inspect.getsource(botModule.HealthWatchdog.resurrectTask)
    for name in ("DatabaseWorker", "LogDispatcherWorker", "PeriodicReportTask", "MetricsTask", "MediaManager"):
        assert name in source


def test_shutdown_steps_are_individually_guarded():
    import inspect
    source = inspect.getsource(botModule.shutdownStep)
    assert "except Exception" in source
    mainSource = inspect.getsource(botModule.main)
    for step in ("pendingEditLogs", "logDispatcher", "databaseManager", "mediaManager", "bot.close"):
        assert f'"{step}"' in mainSource or f"'{step}'" in mainSource


def test_shutdown_awaits_pending_edit_flushes():
    import inspect
    source = inspect.getsource(botModule.main)
    assert "flushPendingEdits" in source
    assert source.index("flushPendingEdits") < source.index("logDispatcher")


def test_failed_delete_enqueue_clears_live_marker():
    import inspect
    source = inspect.getsource(__import__("events").BotEvents.setupEvents)
    assert "activeLiveEventIdSet.discard" in source


def test_media_cache_roundtrip_and_eviction(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "cacheDir", str(tmp_path))
    manager = botModule.MediaManager(SimpleNamespace())

    class FakeSession:
        closed = False

        def get(self, url, timeout=None):
            class Ctx:
                def __enter__(selfInner):
                    return selfInner

                def __exit__(selfInner, *args):
                    return False

                async def __aenter__(selfInner):
                    return FakeResponse()

                async def __aexit__(selfInner, *args):
                    return False
            return Ctx()

    class FakeResponse:
        headers = {"Content-Length": "4"}
        status = 200

        def raise_for_status(self):
            return None

        class content:
            @staticmethod
            async def iter_chunked(size):
                yield b"data"

    manager.session = FakeSession()
    assert asyncio.run(manager.ensureCached("https://cdn/x.png?ex=1")) is True
    assert manager.readCachedBytes("https://cdn/x.png?other=2") == b"data"
    cacheFile = next(tmp_path.glob("*.bin"))
    import os
    os.utime(cacheFile, (time.time() - manager.CACHE_EVICT_SECONDS - 10,) * 2)
    asyncio.run(manager.pruneCache())
    assert manager.readCachedBytes("https://cdn/x.png") is None


def test_receive_path_schedules_media_cache():
    import inspect
    eventsSource = inspect.getsource(__import__("events").BotEvents.setupEvents)
    assert "scheduleCache" in eventsSource


def test_scan_does_not_download_media():
    import inspect
    scannerSource = inspect.getsource(__import__("scanner").StartupScanner.scanChannelAdaptive)
    assert "scheduleCache" not in scannerSource


def test_signal_callback_accepts_zero_and_two_args():
    import inspect
    source = inspect.getsource(botModule.main)
    assert "def requestShutdown(*args)" in source


def test_watchdog_cancel_does_not_swallow_own_cancellation():
    import inspect
    source = inspect.getsource(botModule.HealthWatchdog._cancelTask)
    assert "asyncio.wait([task])" in source
    assert not source.count("except (asyncio.CancelledError, Exception)")


def test_manual_report_does_not_reset_counters():
    import inspect
    source = inspect.getsource(botModule.MACB.generateAndSendReport)
    assert "if not isManual else" in source


def test_throughput_counts_committed_db_work():
    import inspect
    source = inspect.getsource(__import__("database").DatabaseManager.dbWorker)
    assert "recordThroughput(len(normalizedActions))" in source
