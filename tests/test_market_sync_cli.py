"""单元测试: 市场指标同步 CLI 的参数解析、统计与同步状态记录。"""

from datetime import date

import pytest

import main as main_module


def test_parse_sync_start_date_accepts_compact_and_dashed():
    assert main_module._parse_sync_start_date("20261127") == date(2026, 11, 27)
    assert main_module._parse_sync_start_date("2026-11-27") == date(2026, 11, 27)
    assert main_module._parse_sync_start_date(None) is None


def test_parse_sync_start_date_rejects_invalid_value():
    with pytest.raises(ValueError, match="start-date 格式非法"):
        main_module._parse_sync_start_date("2026-13-99")


def test_sync_functions_reject_force_all_with_start_date():
    with pytest.raises(ValueError, match="不能同时使用"):
        main_module.sync_market_indicators(
            groups=["margin"], force_all=True, start_date="2026-01-01"
        )
    with pytest.raises(ValueError, match="不能同时使用"):
        main_module.sync_index_valuation(
            source="csindex", force_all=True, start_date="2026-01-01"
        )


def test_sync_market_indicators_counts_failures_and_skips_success_status(
    monkeypatch,
):
    recorded: list[tuple] = []

    class _FakeCollector:
        def __init__(self, *args, **kwargs):
            pass

        def collect(self, groups=None, force_all=False, start_date=None):
            assert start_date == date(2026, 1, 1)
            return 0, [("a_share", "返回空数据")]

    monkeypatch.setattr(
        "data_ingestion.collectors.market_indicator_collector.MarketIndicatorCollector",
        _FakeCollector,
    )
    monkeypatch.setattr(
        "storage.database.sync_status.record_sync_success",
        lambda *args, **kwargs: recorded.append(args),
    )

    failed = main_module.sync_market_indicators(
        groups=["dividend"], start_date="2026-01-01"
    )

    assert failed == 1
    assert recorded == []


def test_sync_index_valuation_records_success_only_without_failures(monkeypatch):
    recorded: list[tuple] = []
    calls: list[str] = []

    class _FakeCollector:
        def __init__(self, *args, **kwargs):
            pass

        def collect_csindex(self, index_codes=None, start_date=None, force_all=False):
            calls.append("csindex")
            assert start_date == date(2026, 1, 1)
            return 1, []

        def collect_legulegu(self, index_codes=None, force_all=False, start_date=None):
            calls.append("legulegu")
            assert start_date == date(2026, 1, 1)
            return 1, []

    monkeypatch.setattr(
        "data_ingestion.collectors.index_valuation_collector.IndexValuationCollector",
        _FakeCollector,
    )
    monkeypatch.setattr(
        "storage.database.sync_status.record_sync_success",
        lambda *args, **kwargs: recorded.append(args),
    )

    failed = main_module.sync_index_valuation(source="csindex", start_date="2026-01-01")

    assert failed == 0
    assert calls == ["csindex"]
    assert len(recorded) == 1


def test_sync_index_valuation_does_not_record_on_partial_failure(monkeypatch):
    recorded: list[tuple] = []

    class _FakeCollector:
        def __init__(self, *args, **kwargs):
            pass

        def collect_csindex(self, index_codes=None, start_date=None, force_all=False):
            return 1, [("000905.SH", "接口超时")]

        def collect_legulegu(self, index_codes=None, force_all=False, start_date=None):
            return 0, []

    monkeypatch.setattr(
        "data_ingestion.collectors.index_valuation_collector.IndexValuationCollector",
        _FakeCollector,
    )
    monkeypatch.setattr(
        "storage.database.sync_status.record_sync_success",
        lambda *args, **kwargs: recorded.append(args),
    )

    failed = main_module.sync_index_valuation(source="csindex")

    assert failed == 1
    assert recorded == []


def test_cli_invalid_start_date_exits_with_code_1(monkeypatch):
    monkeypatch.setattr(
        "sys.argv",
        ["main.py", "sync-market-indicators", "--start-date", "2026-13-99"],
    )

    with pytest.raises(SystemExit) as exc_info:
        main_module.main()

    assert exc_info.value.code == 1
