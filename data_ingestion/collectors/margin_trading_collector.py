"""融资融券采集器：沪深交易所两融数据（经 akshare 金十数据中心转载）。

akshare 的 ``macro_china_market_margin_sh/sz`` 实际读取金十数据中心 CDN 的
``fs_1.json`` / ``fs_2.json``（转载交易所披露值），并非交易所原始文件接口。
数据自 2010-03-31 起，远长于乐咕（仅 500 天），故两融一律走该通道。
注意：交易所数据通常滞后约 1—2 周，同步时以日志形式输出滞后天数，不做补齐；
深交所 ``short_sell_volume`` / ``short_balance_volume`` 自 2020-08-20 起为空。
"""

from __future__ import annotations

from datetime import date, datetime

import akshare as ak
import pandas as pd

from data_ingestion.collectors.partition_merge import local_max_date, save_incremental
from storage.file_store.parquet_store import ParquetStore
from utils.logger import logger

CATEGORY = "margin_trading"
MARKETS = ("SSE", "SZSE")

SOURCE_SSE = "sse"
SOURCE_SZSE = "szse"

MARGIN_COLUMNS = (
    "date",
    "market",
    "financing_buy",
    "financing_balance",
    "short_sell_volume",
    "short_balance_volume",
    "short_balance",
    "margin_total_balance",
    "source",
    "updated_at",
)

_SOURCE_COLUMNS = {
    "日期": "date",
    "融资买入额": "financing_buy",
    "融资余额": "financing_balance",
    "融券卖出量": "short_sell_volume",
    "融券余量": "short_balance_volume",
    "融券余额": "short_balance",
    "融资融券余额": "margin_total_balance",
}

_NUMERIC_COLUMNS = (
    "financing_buy",
    "financing_balance",
    "short_sell_volume",
    "short_balance_volume",
    "short_balance",
    "margin_total_balance",
)


def normalize_margin_frame(frame: pd.DataFrame, market: str) -> pd.DataFrame:
    """归一化交易所两融数据（纯函数）。"""
    if frame is None or frame.empty:
        return pd.DataFrame(columns=list(MARGIN_COLUMNS))

    missing = set(_SOURCE_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError("两融数据缺少字段: " + ", ".join(sorted(missing)))

    normalized = frame.loc[:, list(_SOURCE_COLUMNS)].rename(columns=_SOURCE_COLUMNS)
    normalized = normalized.copy()
    normalized["date"] = pd.to_datetime(normalized["date"], errors="coerce").dt.date
    for column in _NUMERIC_COLUMNS:
        normalized[column] = pd.to_numeric(normalized[column], errors="coerce")

    normalized = normalized.dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    normalized["market"] = market
    normalized["source"] = SOURCE_SSE if market == "SSE" else SOURCE_SZSE
    normalized["updated_at"] = datetime.now()
    return normalized.loc[:, list(MARGIN_COLUMNS)].reset_index(drop=True)


def _default_fetcher_sse() -> pd.DataFrame:
    return ak.macro_china_market_margin_sh()


def _default_fetcher_szse() -> pd.DataFrame:
    return ak.macro_china_market_margin_sz()


class MarginTradingCollector:
    """沪深两融采集器，两市独立结算。"""

    def __init__(self, store: ParquetStore | None = None, fetchers: dict | None = None):
        self.store = store or ParquetStore()
        self.fetchers = fetchers or {
            "SSE": _default_fetcher_sse,
            "SZSE": _default_fetcher_szse,
        }

    def _log_lag(self, market: str, latest) -> None:
        if latest is None:
            return
        lag = (date.today() - latest).days
        if lag > 7:
            logger.warning(f"{market} 两融数据滞后 {lag} 天（最新 {latest}）")
        else:
            logger.info(f"{market} 两融数据最新 {latest}（滞后 {lag} 天）")

    def collect(
        self, force_all: bool = False, start_date: date | None = None
    ) -> tuple[int, list[tuple[str, str]]]:
        if force_all and start_date is not None:
            raise ValueError("force_all 与 start_date 不能同时使用")
        success, failures = 0, []
        for market in MARKETS:
            try:
                raw = self.fetchers[market]()
                frame = normalize_margin_frame(raw, market)
                if frame.empty:
                    failures.append((market, "返回空数据"))
                    continue
                empty_columns = [
                    column for column in _NUMERIC_COLUMNS if frame[column].isna().all()
                ]
                if empty_columns:
                    logger.warning(
                        f"{market} 两融以下字段整列为空（源头未提供）: "
                        + ", ".join(empty_columns)
                    )
                if start_date is not None:
                    frame = frame[frame["date"] >= start_date]
                    if frame.empty:
                        logger.info(f"{market} 两融起始日期之后无数据")
                        success += 1
                        continue
                start = (
                    None if force_all else local_max_date(self.store, CATEGORY, market)
                )
                if start is not None:
                    frame = frame[frame["date"] > start]
                if frame.empty:
                    logger.info(f"{market} 两融无新增数据")
                    success += 1
                    continue
                save_incremental(self.store, frame, CATEGORY, market, force_all=False)
                self._log_lag(market, frame["date"].max())
                success += 1
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"{market} 两融同步失败: {type(exc).__name__}: {exc}")
                failures.append((market, f"{type(exc).__name__}: {exc}"))
        return success, failures
