"""单元测试: 指数估值采集器（乐咕月频 + 中证日频），mock 网络与仓库。"""

from datetime import date

import pandas as pd
import pytest

import storage.file_store.parquet_store as parquet_store_mod
from data_ingestion.collectors.index_valuation_collector import (
    CATEGORY_CSINDEX,
    CATEGORY_LEGULEGU,
    LEGULEGU_COLUMNS,
    IndexValuationCollector,
    csindex_symbol,
    merge_valuation,
    normalize_csindex_valuation,
    normalize_legulegu_pb,
    normalize_legulegu_pe,
)
from storage.file_store.parquet_store import ParquetStore


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(parquet_store_mod, "WAREHOUSE_DIR", tmp_path)
    return ParquetStore(), tmp_path


def _csindex_frame():
    return pd.DataFrame(
        {
            "日期": ["2026-11-20", "2026-11-24", "2026-11-24"],
            "收盘": [3954.57, 3963.82, 3963.82],
            "成交量": [1.0, 2.0, 2.0],
            "成交金额": [3.0, 4.0, 4.0],
            "样本数量": [300, 300, 300],
            "滚动市盈率": [12.74, 13.06, 13.06],
        }
    )


def _legulegu_pe_payload():
    return {
        "data": [
            {
                "date": "2026-10-31T00:00:00.000+08:00",
                "close": 3900.0,
                "lyrPe": 11.0,
                "addLyrPe": 12.0,
                "middleLyrPe": 13.0,
                "ttmPe": 14.0,
                "addTtmPe": 15.0,
                "middleTtmPe": 16.0,
            }
        ]
    }


def _legulegu_pb_payload():
    return {
        "data": [
            {
                "date": "2026-10-31T00:00:00.000+08:00",
                "addPb": 1.20,
                "pb": 1.30,
                "middlePb": 1.40,
            }
        ]
    }


def test_csindex_symbol_strips_suffix():
    assert csindex_symbol("000300.SH") == "000300"
    assert csindex_symbol("930050.CSI") == "930050"


def test_normalize_csindex_sorts_and_dedups():
    normalized = normalize_csindex_valuation(_csindex_frame(), "000300.SH")

    assert normalized["date"].tolist() == [date(2026, 11, 20), date(2026, 11, 24)]
    assert normalized["index_code"].unique().tolist() == ["000300.SH"]
    assert normalized["rolling_pe"].tolist() == [12.74, 13.06]
    assert normalized["source"].unique().tolist() == ["csindex"]


def test_normalize_csindex_drops_boundary_placeholder_row():
    """接口在请求起始日早于可得数据时会回填一行占位记录（1990-01-01）。"""
    frame = pd.DataFrame(
        {
            "日期": ["1990-01-01", "2004-12-31"],
            "收盘": [1000.0, 1000.0],
            "滚动市盈率": [None, 12.0],
        }
    )
    normalized = normalize_csindex_valuation(frame, "000300.SH")

    assert normalized["date"].tolist() == [date(2004, 12, 31)]


def test_normalize_csindex_rejects_missing_columns():
    with pytest.raises(ValueError, match="中证估值缺少字段"):
        normalize_csindex_valuation(pd.DataFrame({"日期": ["2026-11-24"]}), "000300.SH")


def test_normalize_legulegu_pe_maps_aggregate_and_equal_weight():
    normalized = normalize_legulegu_pe(_legulegu_pe_payload(), "000300.SH")

    row = normalized.iloc[0]
    # addXxx 为整体法, xxx 为等权, middleXxx 为中位数
    assert row["lyr_pe"] == 12.0
    assert row["lyr_pe_equal"] == 11.0
    assert row["lyr_pe_median"] == 13.0
    assert row["ttm_pe"] == 15.0
    assert row["ttm_pe_equal"] == 14.0
    assert row["ttm_pe_median"] == 16.0
    assert row["date"] == date(2026, 10, 31)


def test_normalize_legulegu_pb_maps_aggregate_and_equal_weight():
    normalized = normalize_legulegu_pb(_legulegu_pb_payload())

    row = normalized.iloc[0]
    assert row["pb"] == 1.20
    assert row["pb_equal"] == 1.30
    assert row["pb_median"] == 1.40


def test_merge_valuation_outer_joins_without_filling():
    pe = normalize_legulegu_pe(_legulegu_pe_payload(), "000300.SH")
    pb = normalize_legulegu_pb(
        {
            "data": [
                {
                    "date": "2026-11-30T00:00:00.000+08:00",
                    "addPb": 1.5,
                    "pb": 1.6,
                    "middlePb": 1.7,
                }
            ]
        }
    )

    merged = merge_valuation(pe, pb)

    assert len(merged) == 2
    assert merged["pb"].isna().sum() == 1
    assert merged["ttm_pe"].isna().sum() == 1


def test_collect_csindex_writes_partition_and_is_incremental(store):
    s, base = store
    calls: list[tuple[str, str, str]] = []

    def fetcher(index_code, start_date, end_date):
        calls.append((index_code, start_date, end_date))
        return _csindex_frame()

    collector = IndexValuationCollector(store=s, csindex_fetcher=fetcher)
    success, failures = collector.collect_csindex(index_codes=["000300.SH"])

    assert success == 1
    assert failures == []
    path = base / CATEGORY_CSINDEX / "symbol=000300.SH" / "data.parquet"
    assert path.exists()
    assert len(pd.read_parquet(path)) == 2
    assert calls[0][0] == "000300.SH"

    # 重复抓取不应产生重复行
    collector.collect_csindex(index_codes=["000300.SH"])
    assert len(pd.read_parquet(path)) == 2


def test_collect_csindex_isolates_per_index_failure(store):
    s, _ = store

    def fetcher(index_code, start_date, end_date):
        if index_code == "000905.SH":
            raise RuntimeError("接口超时")
        return _csindex_frame()

    collector = IndexValuationCollector(store=s, csindex_fetcher=fetcher)
    success, failures = collector.collect_csindex(
        index_codes=["000300.SH", "000905.SH"]
    )

    assert success == 1
    assert failures and failures[0][0] == "000905.SH"
    assert "接口超时" in failures[0][1]


def test_collect_legulegu_merges_pe_and_pb(store):
    s, base = store

    def fetcher(api_path, index_code):
        if api_path.endswith("index-basic-pe"):
            return _legulegu_pe_payload()
        return _legulegu_pb_payload()

    collector = IndexValuationCollector(store=s, legulegu_fetcher=fetcher)
    success, failures = collector.collect_legulegu(index_codes=["000300.SH"])

    assert success == 1
    assert failures == []
    path = base / CATEGORY_LEGULEGU / "symbol=000300.SH" / "data.parquet"
    result = pd.read_parquet(path)
    assert list(result.columns) == list(LEGULEGU_COLUMNS)
    assert result["index_code"].unique().tolist() == ["000300.SH"]
    assert result["source"].unique().tolist() == ["legulegu"]
    assert result["ttm_pe"].iloc[0] == 15.0
    assert result["pb"].iloc[0] == 1.20


def test_collect_csindex_skips_unsupported_shenzhen_codes(store):
    s, _ = store
    called: list[str] = []

    def fetcher(index_code, start_date, end_date):
        called.append(index_code)
        return _csindex_frame()

    collector = IndexValuationCollector(store=s, csindex_fetcher=fetcher)
    success, failures = collector.collect_csindex(
        index_codes=["399006.SZ", "000300.SH"]
    )

    assert called == ["000300.SH"]
    assert success == 1
    assert failures == []


def test_collect_legulegu_records_empty_payload_as_failure(store):
    s, _ = store
    collector = IndexValuationCollector(
        store=s, legulegu_fetcher=lambda api_path, code: {"data": []}
    )

    success, failures = collector.collect_legulegu(index_codes=["000300.SH"])

    assert success == 0
    assert failures[0][0] == "000300.SH"


def test_collect_csindex_always_requests_fixed_early_start(store):
    """中证接口在用户起始日会回填占位行，因此必须固定从 1990-01-01 请求。"""
    s, base = store
    calls: list[tuple[str, str, str]] = []

    def fetcher(index_code, start_date, end_date):
        calls.append((index_code, start_date, end_date))
        return pd.DataFrame(
            {
                "日期": ["1990-01-01", "2025-01-06", "2026-11-24"],
                "收盘": [1000.0, 3768.97, 3963.82],
                "成交量": [1.0, 2.0, 3.0],
                "成交金额": [1.0, 2.0, 3.0],
                "样本数量": [300, 300, 300],
                "滚动市盈率": [10.0, 12.53, 13.06],
            }
        )

    collector = IndexValuationCollector(store=s, csindex_fetcher=fetcher)
    success, failures = collector.collect_csindex(
        index_codes=["000300.SH"], start_date=date(2026, 1, 1)
    )

    assert success == 1
    assert failures == []
    assert calls[0][1] == "19900101"
    result = pd.read_parquet(
        base / CATEGORY_CSINDEX / "symbol=000300.SH" / "data.parquet"
    )
    assert result["date"].astype(str).tolist() == ["2026-11-24"]


def test_collect_csindex_drops_placeholder_row(store):
    s, base = store

    def fetcher(index_code, start_date, end_date):
        return pd.DataFrame(
            {
                "日期": ["1990-01-01", "2026-11-24"],
                "收盘": [1000.0, 3963.82],
                "成交量": [1.0, 3.0],
                "成交金额": [1.0, 3.0],
                "样本数量": [300, 300],
                "滚动市盈率": [10.0, 13.06],
            }
        )

    collector = IndexValuationCollector(store=s, csindex_fetcher=fetcher)
    collector.collect_csindex(index_codes=["000300.SH"])

    result = pd.read_parquet(
        base / CATEGORY_CSINDEX / "symbol=000300.SH" / "data.parquet"
    )
    assert "1990-01-01" not in result["date"].astype(str).tolist()


def test_collect_legulegu_collapses_same_month_snapshots(store):
    """月频接口当月返回滚动快照，重复运行不能在同一月份堆叠多行。"""
    s, base = store
    state = {"date": "2026-11-05", "pe": 15.0}

    def fetcher(api_path, index_code):
        if api_path.endswith("index-basic-pe"):
            return {
                "data": [
                    {
                        "date": state["date"],
                        "close": 3900.0,
                        "lyrPe": 11.0,
                        "addLyrPe": 12.0,
                        "middleLyrPe": 13.0,
                        "ttmPe": 14.0,
                        "addTtmPe": state["pe"],
                        "middleTtmPe": 16.0,
                    }
                ]
            }
        return {
            "data": [{"date": state["date"], "addPb": 1.2, "pb": 1.3, "middlePb": 1.4}]
        }

    collector = IndexValuationCollector(store=s, legulegu_fetcher=fetcher)
    collector.collect_legulegu(index_codes=["000300.SH"])
    state.update(date="2026-11-27", pe=16.0)
    collector.collect_legulegu(index_codes=["000300.SH"])

    result = pd.read_parquet(
        base / CATEGORY_LEGULEGU / "symbol=000300.SH" / "data.parquet"
    )
    assert len(result) == 1
    assert str(result["date"].iloc[0]) == "2026-11-27"
    assert result["ttm_pe"].iloc[0] == 16.0


def test_collect_csindex_rejects_force_all_with_start_date(store):
    s, _ = store
    collector = IndexValuationCollector(
        store=s, csindex_fetcher=lambda *args: _csindex_frame()
    )

    with pytest.raises(ValueError, match="不能同时使用"):
        collector.collect_csindex(
            index_codes=["000300.SH"],
            start_date=date(2026, 1, 1),
            force_all=True,
        )


def test_collect_legulegu_rejects_force_all_with_start_date(store):
    s, _ = store
    collector = IndexValuationCollector(
        store=s, legulegu_fetcher=lambda *args: {"data": []}
    )

    with pytest.raises(ValueError, match="不能同时使用"):
        collector.collect_legulegu(
            index_codes=["000300.SH"],
            start_date=date(2026, 1, 1),
            force_all=True,
        )
