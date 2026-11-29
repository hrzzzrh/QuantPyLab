"""单元测试: 交易所两融采集器（mock 数据源与仓库）。"""

from datetime import date

import pandas as pd
import pytest

import storage.file_store.parquet_store as parquet_store_mod
from data_ingestion.collectors.margin_trading_collector import (
    CATEGORY,
    MARGIN_COLUMNS,
    MarginTradingCollector,
    normalize_margin_frame,
)
from storage.file_store.parquet_store import ParquetStore


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(parquet_store_mod, "WAREHOUSE_DIR", tmp_path)
    return ParquetStore(), tmp_path


def _exchange_frame():
    return pd.DataFrame(
        {
            "日期": ["2026-11-04", "2026-11-05", "2026-11-05"],
            "融资买入额": [1.0, 2.0, 2.5],
            "融资余额": [10.0, 20.0, 20.5],
            "融券卖出量": [0.1, 0.2, 0.2],
            "融券余量": [1.0, 2.0, 2.0],
            "融券余额": [3.0, 4.0, 4.0],
            "融资融券余额": [13.0, 24.0, 24.5],
        }
    )


def test_normalize_margin_frame_maps_columns_and_dedups():
    normalized = normalize_margin_frame(_exchange_frame(), "SSE")

    assert list(normalized.columns) == list(MARGIN_COLUMNS)
    assert normalized["date"].tolist() == [date(2026, 11, 4), date(2026, 11, 5)]
    assert normalized["financing_balance"].tolist() == [10.0, 20.5]
    assert normalized["market"].unique().tolist() == ["SSE"]
    assert normalized["source"].unique().tolist() == ["sse"]


def test_normalize_margin_frame_rejects_missing_columns():
    with pytest.raises(ValueError, match="两融数据缺少字段"):
        normalize_margin_frame(pd.DataFrame({"日期": ["2026-11-05"]}), "SSE")


def test_collect_writes_both_markets(store):
    s, base = store
    collector = MarginTradingCollector(
        store=s,
        fetchers={"SSE": _exchange_frame, "SZSE": _exchange_frame},
    )

    success, failures = collector.collect()

    assert success == 2
    assert failures == []
    for market in ("SSE", "SZSE"):
        path = base / CATEGORY / f"symbol={market}" / "data.parquet"
        assert path.exists()
        assert len(pd.read_parquet(path)) == 2


def test_collect_is_incremental(store):
    s, base = store
    collector = MarginTradingCollector(
        store=s,
        fetchers={"SSE": _exchange_frame, "SZSE": _exchange_frame},
    )
    collector.collect()

    collector.collect()

    path = base / CATEGORY / "symbol=SSE" / "data.parquet"
    assert len(pd.read_parquet(path)) == 2


def test_collect_isolates_market_failure(store):
    s, _ = store

    def broken():
        raise RuntimeError("交易所接口异常")

    collector = MarginTradingCollector(
        store=s, fetchers={"SSE": _exchange_frame, "SZSE": broken}
    )

    success, failures = collector.collect()

    assert success == 1
    assert [f[0] for f in failures] == ["SZSE"]


def test_collect_applies_start_date(store):
    s, base = store
    collector = MarginTradingCollector(
        store=s,
        fetchers={"SSE": _exchange_frame, "SZSE": _exchange_frame},
    )

    success, failures = collector.collect(start_date=date(2026, 11, 5))

    assert success == 2
    assert failures == []
    path = base / CATEGORY / "symbol=SSE" / "data.parquet"
    result = pd.read_parquet(path)
    assert result["date"].astype(str).tolist() == ["2026-11-05"]
    assert result["financing_buy"].iloc[0] == 2.5


def test_collect_rejects_force_all_with_start_date(store):
    s, _ = store
    collector = MarginTradingCollector(
        store=s,
        fetchers={"SSE": _exchange_frame, "SZSE": _exchange_frame},
    )

    with pytest.raises(ValueError, match="不能同时使用"):
        collector.collect(force_all=True, start_date=date(2026, 11, 5))
