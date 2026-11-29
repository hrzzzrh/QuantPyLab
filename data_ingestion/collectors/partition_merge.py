"""指标类数据集的增量落库工具。

所有市场指标都按 ``{category}/symbol={key}/data.parquet`` 单文件分片存储，
增量语义统一为「按日期去重、保留最新值、升序落盘」。月频/年频序列用
``period`` 参数按自然月/自然年去重，避免同一期内多次运行堆叠滚动快照。

写锁约定：本模块是「读-合并-写」流程，同一分区禁止并发写入；当前 CLI
（``sync-index-valuation`` / ``sync-market-indicators``）串行执行，调度层
也不得并发调用这两个命令。
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from storage.file_store.parquet_store import ParquetStore
from utils.logger import logger


def partition_path(store: ParquetStore, category: str, key: str) -> Path:
    return store.base_dir / category / f"symbol={key}" / "data.parquet"


def read_partition(store: ParquetStore, category: str, key: str) -> pd.DataFrame:
    """读取本地分区；不存在时返回空表。"""
    path = partition_path(store, category, key)
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)


def local_max_date(
    store: ParquetStore, category: str, key: str, date_col: str = "date"
):
    """本地最新日期；无数据返回 None。"""
    frame = read_partition(store, category, key)
    if frame.empty or date_col not in frame.columns:
        return None
    series = pd.to_datetime(frame[date_col], errors="coerce").dropna()
    if series.empty:
        return None
    return series.max().date()


def _trim_trailing_empty_rows(frame: pd.DataFrame, date_col: str) -> pd.DataFrame:
    """裁掉尾部「除日期与元信息外全部为空」的行。

    乐咕部分指标在停更后仍返回空行（日期照常推进、数值为 null），
    若原样落库会让分区最后日期看起来是最新的，导致增量同步永久跳过该序列。
    只裁尾部，不动中部空洞。
    """
    if frame.empty:
        return frame
    value_columns = [
        column
        for column in frame.columns
        if column != date_col and pd.api.types.is_numeric_dtype(frame[column])
    ]
    if not value_columns:
        meta_columns = {
            date_col,
            "source",
            "updated_at",
            "series",
            "market",
            "index_code",
            "country",
        }
        value_columns = [c for c in frame.columns if c not in meta_columns]
    if not value_columns:
        return frame
    has_value = frame[value_columns].notna().any(axis=1).to_numpy()
    if not has_value.any():
        return frame.iloc[0:0]
    last_index = int(np.flatnonzero(has_value)[-1])
    return frame.iloc[: last_index + 1]


def _period_series(values: pd.Series, period: str) -> pd.Series:
    """把日期列映射为自然月/自然年键（``M`` / ``Y``）。"""
    if period not in {"M", "Y"}:
        raise ValueError("period 仅支持 'M' 或 'Y'")
    return pd.to_datetime(values, errors="coerce").dt.to_period(period).astype("string")


def _dedupe_by_key(
    frame: pd.DataFrame, date_col: str, period: str | None
) -> pd.DataFrame:
    """按日期（或自然月/年）去重，保留日期最新的一行。"""
    if date_col not in frame.columns:
        raise ValueError(f"去重需要日期列 {date_col!r}")
    if period is None:
        return frame.drop_duplicates(subset=[date_col], keep="last")
    period_column = "__period_key__"
    keyed = frame.copy()
    keyed[period_column] = _period_series(keyed[date_col], period)
    keyed = keyed.dropna(subset=[period_column])
    keyed = keyed.sort_values(date_col, kind="mergesort")
    keyed = keyed.drop_duplicates(subset=[period_column], keep="last")
    return keyed.drop(columns=[period_column])


def save_incremental(
    store: ParquetStore,
    frame: pd.DataFrame,
    category: str,
    key: str,
    date_col: str = "date",
    force_all: bool = False,
    cast_date: bool = True,
    period: str | None = None,
) -> int:
    """合并并落盘一个分区，返回写入后的总行数。

    - ``frame`` 为空时直接返回 0，不覆盖本地数据；
    - ``force_all`` 用新数据整体覆盖；
    - ``period`` 为 ``M`` / ``Y`` 时，同一自然月/自然年内只保留日期最新的一行
      （乐咕月频接口在当月返回滚动快照，若按精确日期去重会在同一月份堆叠多行）；
    - 否则与本地按 ``date_col`` 去重（保留新值）后升序保存。
    """
    if frame is None or frame.empty:
        return 0

    prepared = frame.copy()
    if date_col in prepared.columns:
        if cast_date:
            prepared[date_col] = pd.to_datetime(
                prepared[date_col], errors="coerce"
            ).dt.date
        else:
            prepared[date_col] = pd.to_datetime(prepared[date_col], errors="coerce")
        prepared = prepared.dropna(subset=[date_col])
        prepared = prepared.sort_values(date_col, kind="mergesort")
    prepared = _dedupe_by_key(prepared, date_col, period)
    prepared = _trim_trailing_empty_rows(prepared, date_col)

    if force_all:
        combined = prepared
    else:
        existing = read_partition(store, category, key)
        if existing.empty:
            combined = prepared
        else:
            if date_col in existing.columns:
                if cast_date:
                    existing[date_col] = pd.to_datetime(
                        existing[date_col], errors="coerce"
                    ).dt.date
                else:
                    existing[date_col] = pd.to_datetime(
                        existing[date_col], errors="coerce"
                    )
            combined = pd.concat([existing, prepared], ignore_index=True)
            if date_col in combined.columns:
                combined = combined.sort_values(date_col, kind="mergesort")
                combined = _dedupe_by_key(combined, date_col, period)

    combined = _trim_trailing_empty_rows(combined, date_col)
    store.save_partition(combined, category, key)
    logger.debug(f"指标落库: {category}/symbol={key} 共 {len(combined)} 行")
    return len(combined)
