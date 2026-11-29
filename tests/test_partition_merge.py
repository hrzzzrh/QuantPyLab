"""单元测试: 指标分区增量落库（含尾部空行裁剪）。"""

from datetime import date

import pandas as pd
import pytest

import storage.file_store.parquet_store as parquet_store_mod
from data_ingestion.collectors.partition_merge import (
    local_max_date,
    read_partition,
    save_incremental,
)
from storage.file_store.parquet_store import ParquetStore


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(parquet_store_mod, "WAREHOUSE_DIR", tmp_path)
    return ParquetStore()


def test_save_incremental_dedups_and_keeps_latest(store):
    first = pd.DataFrame({"date": ["2026-01-31", "2026-02-28"], "value": [1.0, 2.0]})
    save_incremental(store, first, "demo", "series")

    second = pd.DataFrame({"date": ["2026-02-28", "2026-03-31"], "value": [2.5, 3.0]})
    rows = save_incremental(store, second, "demo", "series")

    result = read_partition(store, "demo", "series")
    assert rows == 3
    assert result["value"].tolist() == [1.0, 2.5, 3.0]


def test_save_incremental_ignores_empty_frame(store):
    save_incremental(
        store, pd.DataFrame({"date": ["2026-01-31"], "value": [1.0]}), "demo", "s"
    )
    before = read_partition(store, "demo", "s")

    rows = save_incremental(store, pd.DataFrame(), "demo", "s")

    assert rows == 0
    assert read_partition(store, "demo", "s").equals(before)


def test_trailing_null_rows_are_trimmed(store):
    """源接口停更后会继续返回空行，不能让它把分区「最后日期」推到今天。"""
    frame = pd.DataFrame(
        {
            "date": ["2026-09-06", "2026-09-07", "2026-11-24"],
            "value": [1.0, 2.0, None],
        }
    )
    save_incremental(store, frame, "demo", "stale")

    result = read_partition(store, "demo", "stale")
    assert len(result) == 2
    assert local_max_date(store, "demo", "stale") == date(2026, 9, 7)


def test_interior_nulls_are_preserved(store):
    frame = pd.DataFrame(
        {
            "date": ["2026-01-31", "2026-02-28", "2026-03-31"],
            "value": [1.0, None, 3.0],
        }
    )
    save_incremental(store, frame, "demo", "gap")

    assert len(read_partition(store, "demo", "gap")) == 3


def test_force_all_overwrites(store):
    save_incremental(
        store, pd.DataFrame({"date": ["2026-01-31"], "value": [1.0]}), "demo", "s"
    )
    save_incremental(
        store,
        pd.DataFrame({"date": ["2026-02-28"], "value": [9.0]}),
        "demo",
        "s",
        force_all=True,
    )

    result = read_partition(store, "demo", "s")
    assert result["value"].tolist() == [9.0]


def test_timestamp_column_without_date_cast(store):
    frame = pd.DataFrame(
        {
            "snapshot_time": ["2026-11-25 11:10:00", "2026-11-25 15:00:00"],
            "value": [1.0, 2.0],
        }
    )
    save_incremental(
        store, frame, "demo", "snap", date_col="snapshot_time", cast_date=False
    )

    result = read_partition(store, "demo", "snap")
    assert len(result) == 2
    assert pd.api.types.is_datetime64_any_dtype(result["snapshot_time"])


def test_monthly_period_keeps_latest_row_per_month(store):
    """月频接口当月返回滚动快照，同月多次运行只能保留日期最新的一行。"""
    save_incremental(
        store,
        pd.DataFrame({"date": ["2026-09-30"], "value": [1.0]}),
        "demo",
        "monthly",
        period="M",
    )
    save_incremental(
        store,
        pd.DataFrame({"date": ["2026-10-31", "2026-11-05"], "value": [2.0, 3.0]}),
        "demo",
        "monthly",
        period="M",
    )
    rows = save_incremental(
        store,
        pd.DataFrame({"date": ["2026-11-27"], "value": [4.0]}),
        "demo",
        "monthly",
        period="M",
    )

    result = read_partition(store, "demo", "monthly")
    assert rows == 3
    assert result["date"].astype(str).tolist() == [
        "2026-09-30",
        "2026-10-31",
        "2026-11-27",
    ]
    assert result["value"].tolist() == [1.0, 2.0, 4.0]


def test_yearly_period_keeps_latest_row_per_year(store):
    save_incremental(
        store,
        pd.DataFrame({"date": ["2022-12-31", "2023-12-31"], "value": [1.0, 2.0]}),
        "demo",
        "yearly",
        period="Y",
    )
    save_incremental(
        store,
        pd.DataFrame({"date": ["2023-06-30"], "value": [3.0]}),
        "demo",
        "yearly",
        period="Y",
    )

    result = read_partition(store, "demo", "yearly")
    assert result["date"].astype(str).tolist() == ["2022-12-31", "2023-12-31"]
    assert result["value"].tolist() == [1.0, 2.0]


def test_trailing_nulls_trimmed_when_metadata_column_present(store):
    """分类列（country）非空不应阻止尾部空值裁剪。"""
    frame = pd.DataFrame(
        {
            "date": ["2022-12-31", "2023-12-31"],
            "m2": [100.0, None],
            "country": ["CN", "CN"],
        }
    )
    save_incremental(store, frame, "demo", "meta")

    result = read_partition(store, "demo", "meta")
    assert len(result) == 1
    assert local_max_date(store, "demo", "meta") == date(2022, 12, 31)
