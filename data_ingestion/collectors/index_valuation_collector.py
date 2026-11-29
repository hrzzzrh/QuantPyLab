"""指数估值采集器：乐咕月频口径 + 中证官方日频口径。

两套口径并存且不可混用：
- 乐咕（legulegu）：月频，2005-01 起，含静态/滚动 PE 的等权、整体法、中位数三套，
  以及 PB 的整体法、等权、中位数三套。
- 中证（csindex）：日频，滚动市盈率自 2011-06-28 起有值（官方口径）。
重叠期两套口径相关系数 0.969，但中证系统性高约 8.6%，绝对阈值必须绑定口径。
"""

from __future__ import annotations

from collections import OrderedDict
from datetime import date, datetime

import akshare as ak
import pandas as pd

from data_ingestion.collectors.legulegu_client import LeguleguSession
from data_ingestion.collectors.partition_merge import save_incremental
from storage.file_store.parquet_store import ParquetStore
from utils.logger import logger

CATEGORY_LEGULEGU = "index_valuation"
CATEGORY_CSINDEX = "index_valuation_csindex"

# 规模指数（乐咕「规模指数」页面清单）
SCALE_INDEXES: OrderedDict[str, str] = OrderedDict(
    [
        ("000300.SH", "沪深300"),
        ("000016.SH", "上证50"),
        ("000905.SH", "中证500"),
        ("000852.SH", "中证1000"),
        ("000906.SH", "中证800"),
        ("000903.SH", "中证100"),
        ("000010.SH", "上证180"),
        ("000009.SH", "上证380"),
        ("399673.SZ", "创业板50"),
        ("399330.SZ", "深证100"),
        ("399303.SZ", "国证2000"),
        ("399006.SZ", "创业板指"),
        ("000688.SH", "科创50"),
        ("000510.SH", "中证A500"),
        ("930050.CSI", "中证A50"),
    ]
)

LEGULEGU_PAGE = "/stockdata/index-basic-overview"
LEGULEGU_PE_API = "/api/stockdata/index-basic-pe"
LEGULEGU_PB_API = "/api/stockdata/index-basic-pb"

CSINDEX_COLUMNS = (
    "date",
    "index_code",
    "close",
    "volume",
    "amount",
    "sample_count",
    "rolling_pe",
    "source",
    "updated_at",
)
LEGULEGU_COLUMNS = (
    "date",
    "index_code",
    "close",
    "lyr_pe_equal",
    "lyr_pe",
    "lyr_pe_median",
    "ttm_pe_equal",
    "ttm_pe",
    "ttm_pe_median",
    "pb",
    "pb_equal",
    "pb_median",
    "source",
    "updated_at",
)

SOURCE_LEGULEGU = "legulegu"
SOURCE_CSINDEX = "csindex"

# 中证指数官网不发布深证/国证系列（399xxx）的指数估值，
# 这些代码只有乐咕通道有数据，因此中证通道直接跳过而不是记失败。
CSINDEX_SKIPPED_PREFIXES = ("399",)

# 中证接口在请求起始日早于指数可得数据时会回填一行以「请求起始日」为日期的
# 占位记录（内容与首条真实记录完全相同）。因此采集器始终用固定远早起点请求，
# 让占位行必然落在 1990-01-01，再在本地按用户起始日过滤。
EARLIEST_VALID_TRADE_DATE = date(1990, 12, 19)
CSINDEX_FETCH_START = "19900101"


def csindex_symbol(index_code: str) -> str:
    """把 ``000300.SH`` 转成中证接口要求的裸代码 ``000300``。"""
    return index_code.split(".")[0]


def _to_cn_date(values: pd.Series) -> pd.Series:
    """把带时区/字符串的日期统一成中国时区的 date。"""
    parsed = pd.to_datetime(values, errors="coerce")
    try:
        if getattr(parsed.dt, "tz", None) is not None:
            parsed = parsed.dt.tz_convert("Asia/Shanghai")
    except (AttributeError, TypeError):
        pass
    return parsed.dt.date


def normalize_csindex_valuation(frame: pd.DataFrame, index_code: str) -> pd.DataFrame:
    """归一化中证指数官网日频估值（纯函数）。"""
    if frame is None or frame.empty:
        return pd.DataFrame(columns=list(CSINDEX_COLUMNS))

    required = {"日期", "收盘", "滚动市盈率"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError("中证估值缺少字段: " + ", ".join(sorted(missing)))

    normalized = pd.DataFrame(
        {
            "date": _to_cn_date(frame["日期"]),
            "index_code": index_code,
            "close": pd.to_numeric(frame["收盘"], errors="coerce"),
            "volume": pd.to_numeric(frame.get("成交量"), errors="coerce"),
            "amount": pd.to_numeric(frame.get("成交金额"), errors="coerce"),
            "sample_count": pd.to_numeric(frame.get("样本数量"), errors="coerce"),
            "rolling_pe": pd.to_numeric(frame["滚动市盈率"], errors="coerce"),
        }
    )
    normalized = normalized.dropna(subset=["date"])
    normalized = normalized[normalized["date"] >= EARLIEST_VALID_TRADE_DATE]
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    normalized["source"] = SOURCE_CSINDEX
    normalized["updated_at"] = datetime.now()
    return normalized.loc[:, list(CSINDEX_COLUMNS)].reset_index(drop=True)


def normalize_legulegu_pe(payload: dict, index_code: str) -> pd.DataFrame:
    """归一化乐咕指数 PE 响应（纯函数）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    required = {
        "date",
        "close",
        "lyrPe",
        "addLyrPe",
        "middleLyrPe",
        "ttmPe",
        "addTtmPe",
        "middleTtmPe",
    }
    missing = required - set(frame.columns)
    if missing:
        raise ValueError("乐咕指数 PE 缺少字段: " + ", ".join(sorted(missing)))

    normalized = pd.DataFrame(
        {
            "date": _to_cn_date(frame["date"]),
            "close": pd.to_numeric(frame["close"], errors="coerce"),
            # addXxx 为整体法（市值加权），xxx 为等权，middleXxx 为中位数
            "lyr_pe_equal": pd.to_numeric(frame["lyrPe"], errors="coerce"),
            "lyr_pe": pd.to_numeric(frame["addLyrPe"], errors="coerce"),
            "lyr_pe_median": pd.to_numeric(frame["middleLyrPe"], errors="coerce"),
            "ttm_pe_equal": pd.to_numeric(frame["ttmPe"], errors="coerce"),
            "ttm_pe": pd.to_numeric(frame["addTtmPe"], errors="coerce"),
            "ttm_pe_median": pd.to_numeric(frame["middleTtmPe"], errors="coerce"),
        }
    )
    normalized = normalized.dropna(subset=["date"])
    return normalized.sort_values("date", kind="mergesort").reset_index(drop=True)


def normalize_legulegu_pb(payload: dict) -> pd.DataFrame:
    """归一化乐咕指数 PB 响应（纯函数）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    required = {"date", "addPb", "pb", "middlePb"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError("乐咕指数 PB 缺少字段: " + ", ".join(sorted(missing)))

    normalized = pd.DataFrame(
        {
            "date": _to_cn_date(frame["date"]),
            # addPb 为整体法，pb 为等权，middlePb 为中位数
            "pb": pd.to_numeric(frame["addPb"], errors="coerce"),
            "pb_equal": pd.to_numeric(frame["pb"], errors="coerce"),
            "pb_median": pd.to_numeric(frame["middlePb"], errors="coerce"),
        }
    )
    normalized = normalized.dropna(subset=["date"])
    return normalized.sort_values("date", kind="mergesort").reset_index(drop=True)


def merge_valuation(pe_frame: pd.DataFrame, pb_frame: pd.DataFrame) -> pd.DataFrame:
    """按日期外连接 PE 与 PB（两侧缺失互不填充）。"""
    if pe_frame.empty and pb_frame.empty:
        return pd.DataFrame(columns=list(LEGULEGU_COLUMNS))
    if pe_frame.empty:
        merged = pb_frame.copy()
    elif pb_frame.empty:
        merged = pe_frame.copy()
    else:
        merged = pd.merge(
            pe_frame, pb_frame, on="date", how="outer", suffixes=("_pe", "_pb")
        )
        if "close_pe" in merged.columns and "close_pb" in merged.columns:
            merged["close"] = merged["close_pe"].fillna(merged["close_pb"])
            merged = merged.drop(columns=["close_pe", "close_pb"])
    merged = merged.sort_values("date", kind="mergesort").reset_index(drop=True)
    return merged


def _default_csindex_fetcher(
    index_code: str, start_date: str, end_date: str
) -> pd.DataFrame:
    return ak.stock_zh_index_hist_csindex(
        symbol=csindex_symbol(index_code), start_date=start_date, end_date=end_date
    )


def _default_legulegu_fetcher(session: LeguleguSession, api_path: str, index_code: str):
    return session.get_json(LEGULEGU_PAGE, api_path, {"indexCode": index_code})


class IndexValuationCollector:
    """指数估值采集器，两条通道独立结算成功/失败。"""

    def __init__(
        self,
        store: ParquetStore | None = None,
        csindex_fetcher=None,
        legulegu_fetcher=None,
        session: LeguleguSession | None = None,
    ):
        self.store = store or ParquetStore()
        self.csindex_fetcher = csindex_fetcher or _default_csindex_fetcher
        self._session = session
        self.legulegu_fetcher = legulegu_fetcher or self._fetch_legulegu

    def _fetch_legulegu(self, api_path: str, index_code: str):
        if self._session is None:
            self._session = LeguleguSession()
        return _default_legulegu_fetcher(self._session, api_path, index_code)

    def collect_csindex(
        self,
        index_codes: list[str] | None = None,
        start_date: date | None = None,
        end_date: str | None = None,
        force_all: bool = False,
    ) -> tuple[int, list[tuple[str, str]]]:
        """抓取中证官方日频估值；返回 (成功数, 失败清单)。

        始终从 1990-01-01 请求，避免中证接口在用户起始日回填占位行；
        再在本地按 ``start_date`` 过滤。
        """
        if force_all and start_date is not None:
            raise ValueError("force_all 与 start_date 不能同时使用")
        codes = index_codes or list(SCALE_INDEXES)
        end = end_date or date.today().strftime("%Y%m%d")
        success, failures = 0, []
        for code in codes:
            if code.startswith(CSINDEX_SKIPPED_PREFIXES):
                logger.info(f"中证官网不发布 {code} 的估值（深证/国证系列），跳过")
                continue
            try:
                raw = self.csindex_fetcher(code, CSINDEX_FETCH_START, end)
                frame = normalize_csindex_valuation(raw, code)
                if frame.empty:
                    failures.append((code, "返回空数据"))
                    continue
                if start_date is not None:
                    frame = frame[frame["date"] >= start_date]
                    if frame.empty:
                        logger.info(f"中证估值 {code} 起始日期之后无数据")
                        success += 1
                        continue
                save_incremental(
                    self.store, frame, CATEGORY_CSINDEX, code, force_all=force_all
                )
                success += 1
                logger.info(f"中证估值 {code} 完成: {len(frame)} 行")
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"中证估值 {code} 失败: {type(exc).__name__}: {exc}")
                failures.append((code, f"{type(exc).__name__}: {exc}"))
        return success, failures

    def collect_legulegu(
        self,
        index_codes: list[str] | None = None,
        force_all: bool = False,
        start_date=None,
    ) -> tuple[int, list[tuple[str, str]]]:
        """抓取乐咕月频估值（PE+PB 合并）；返回 (成功数, 失败清单)。"""
        if force_all and start_date is not None:
            raise ValueError("force_all 与 start_date 不能同时使用")
        codes = index_codes or list(SCALE_INDEXES)
        success, failures = 0, []
        for code in codes:
            try:
                pe_frame = normalize_legulegu_pe(
                    self.legulegu_fetcher(LEGULEGU_PE_API, code), code
                )
                pb_frame = normalize_legulegu_pb(
                    self.legulegu_fetcher(LEGULEGU_PB_API, code)
                )
                merged = merge_valuation(pe_frame, pb_frame)
                if merged.empty:
                    failures.append((code, "返回空数据"))
                    continue
                if start_date is not None:
                    merged = merged[merged["date"] >= start_date]
                    if merged.empty:
                        logger.info(f"乐咕指数估值 {code} 起始日期之后无数据")
                        success += 1
                        continue
                merged["index_code"] = code
                merged["source"] = SOURCE_LEGULEGU
                merged["updated_at"] = datetime.now()
                merged = merged.loc[:, list(LEGULEGU_COLUMNS)]
                save_incremental(
                    self.store,
                    merged,
                    CATEGORY_LEGULEGU,
                    code,
                    force_all=force_all,
                    period="M",
                )
                success += 1
                logger.info(f"乐咕指数估值 {code} 完成: {len(merged)} 行")
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"乐咕指数估值 {code} 失败: {type(exc).__name__}: {exc}")
                failures.append((code, f"{type(exc).__name__}: {exc}"))
        return success, failures
