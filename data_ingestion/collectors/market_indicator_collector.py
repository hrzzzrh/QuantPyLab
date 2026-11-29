"""市场指标采集器：估值温度、股息率、底部风险、情绪拥挤、赚钱效应、宏观、基金仓位。

覆盖设计文档 T2—T5、T7、T8 共 7 组指标，数据来源为 akshare 乐咕封装与乐咕直连两种。
两融（T6）走交易所披露值（经 akshare/金十转载），见 ``margin_trading_collector``。

约定：
- 每个序列写成 ``{category}/symbol={key}/data.parquet`` 单文件分片；
- 统一列 ``date`` + ``source`` + ``updated_at``，其余列按语义命名；
- 空响应不覆盖本地数据，失败按序列隔离。
"""

from __future__ import annotations

import re
import time
from datetime import date, datetime

import akshare as ak
import pandas as pd

from data_ingestion.collectors.legulegu_client import LeguleguSession
from data_ingestion.collectors.partition_merge import save_incremental
from storage.file_store.parquet_store import ParquetStore
from utils.logger import logger

DEFAULT_REQUEST_INTERVAL = 2.0

CATEGORY_VALUATION = "market_valuation"
CATEGORY_DIVIDEND = "dividend_yield"
CATEGORY_BOTTOM = "market_bottom"
CATEGORY_SENTIMENT = "market_sentiment"
CATEGORY_ACTIVITY = "market_activity_snapshot"
CATEGORY_MACRO = "macro_indicator"
CATEGORY_FUND = "fund_position"

GROUP_CATEGORIES = {
    "valuation": CATEGORY_VALUATION,
    "dividend": CATEGORY_DIVIDEND,
    "bottom": CATEGORY_BOTTOM,
    "sentiment": CATEGORY_SENTIMENT,
    "activity": CATEGORY_ACTIVITY,
    "margin": "margin_trading",
    "macro": CATEGORY_MACRO,
    "fund": CATEGORY_FUND,
}
ALL_GROUPS = tuple(GROUP_CATEGORIES)

SOURCE_LEGULEGU = "legulegu"
SOURCE_AKSHARE = "akshare"

LEGULEGU_PAGE = "/stockdata/index-basic-overview"


def _snake(name: str) -> str:
    """camelCase → snake_case（用于保留接口里未显式映射的字段）。"""
    step1 = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", str(name))
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", step1).lower()


def _finalize(frame: pd.DataFrame, source: str) -> pd.DataFrame:
    if frame.empty:
        return frame
    frame = frame.copy()
    frame["source"] = source
    frame["updated_at"] = datetime.now()
    return frame


def _parse_date(values, freq_hint: str | None = None) -> pd.Series:
    """解析日期：兼容 YYYYMM / YYYYMMDD / ISO 字符串。"""
    series = pd.Series(values)
    text = series.astype("string").str.strip()
    digits = text.str.fullmatch(r"\d{6}")
    if digits is not None and digits.fillna(False).all():
        return pd.to_datetime(text, format="%Y%m", errors="coerce").dt.date
    if text.str.fullmatch(r"\d{8}").fillna(False).all():
        return pd.to_datetime(text, format="%Y%m%d", errors="coerce").dt.date
    parsed = pd.to_datetime(series, errors="coerce")
    return parsed.dt.date


# --------------------------------------------------------------------------- #
# 归一化：估值温度
# --------------------------------------------------------------------------- #


def normalize_market_pe(frame: pd.DataFrame, market: str) -> pd.DataFrame:
    """上证/深证/创业板平均市盈率（月频）。"""
    if frame is None or frame.empty:
        return pd.DataFrame(
            columns=["date", "market", "close", "pe", "source", "updated_at"]
        )
    missing = {"日期", "指数", "平均市盈率"} - set(frame.columns)
    if missing:
        raise ValueError("市场 PE 缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": pd.to_datetime(
                frame["日期"], format="mixed", errors="coerce"
            ).dt.date,
            "market": market,
            "close": pd.to_numeric(frame["指数"], errors="coerce"),
            "pe": pd.to_numeric(frame["平均市盈率"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


def normalize_market_pb(frame: pd.DataFrame, market: str) -> pd.DataFrame:
    """上证/深证/创业板平均市净率（月频）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    missing = {"日期", "指数", "市净率", "等权市净率", "市净率中位数"} - set(
        frame.columns
    )
    if missing:
        raise ValueError("市场 PB 缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": pd.to_datetime(
                frame["日期"], format="mixed", errors="coerce"
            ).dt.date,
            "market": market,
            "close": pd.to_numeric(frame["指数"], errors="coerce"),
            "pb": pd.to_numeric(frame["市净率"], errors="coerce"),
            "pb_equal": pd.to_numeric(frame["等权市净率"], errors="coerce"),
            "pb_median": pd.to_numeric(frame["市净率中位数"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


def normalize_all_a_pe(frame: pd.DataFrame) -> pd.DataFrame:
    """全A 等权/中位数 PE（含分位）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    if "date" not in frame.columns:
        raise ValueError("全A PE 缺少 date 字段")
    normalized = frame.copy()
    normalized["date"] = _parse_date(normalized["date"])
    normalized = normalized.dropna(subset=["date"])
    rename = {
        "middlePETTM": "middle_pe_ttm",
        "averagePETTM": "average_pe_ttm",
        "middlePELYR": "middle_pe_lyr",
        "averagePELYR": "average_pe_lyr",
        "close": "close",
    }
    for column in normalized.columns:
        if column == "date" or column in rename:
            continue
        rename[column] = _snake(column)
    normalized = normalized.rename(columns=rename)
    for column in normalized.columns:
        if column != "date":
            normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


def normalize_all_a_pb(frame: pd.DataFrame) -> pd.DataFrame:
    """全A 等权/中位数 PB（含分位）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    if "date" not in frame.columns:
        raise ValueError("全A PB 缺少 date 字段")
    normalized = frame.copy()
    normalized["date"] = _parse_date(normalized["date"])
    normalized = normalized.dropna(subset=["date"])
    rename = {
        "middlePB": "middle_pb",
        "equalWeightAveragePB": "equal_weight_average_pb",
        "close": "close",
    }
    for column in normalized.columns:
        if column == "date" or column in rename:
            continue
        rename[column] = _snake(column)
    normalized = normalized.rename(columns=rename)
    for column in normalized.columns:
        if column != "date":
            normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


def normalize_kcb_pe(payload: dict) -> pd.DataFrame:
    """科创板市盈率（日频，含全历史/近10年分位）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    required = {"date", "close", "pe"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError("科创板 PE 缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "close": pd.to_numeric(frame["close"], errors="coerce"),
            "pe": pd.to_numeric(frame["pe"], errors="coerce"),
            "quantile_all_history": pd.to_numeric(
                frame.get("quantileInAllHistory"), errors="coerce"
            ),
            "quantile_recent_10y": pd.to_numeric(
                frame.get("quantileInRecent10Years"), errors="coerce"
            ),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


# --------------------------------------------------------------------------- #
# 归一化：股息率
# --------------------------------------------------------------------------- #


def normalize_dividend_yield(frame: pd.DataFrame, series: str) -> pd.DataFrame:
    """A股/恒指股息率（`日期`,`股息率`）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    missing = {"日期", "股息率"} - set(frame.columns)
    if missing:
        raise ValueError("股息率缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": pd.to_datetime(
                frame["日期"], format="mixed", errors="coerce"
            ).dt.date,
            "series": series,
            "dividend_yield": pd.to_numeric(frame["股息率"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


# --------------------------------------------------------------------------- #
# 归一化：底部与风险
# --------------------------------------------------------------------------- #


def normalize_equity_bond_spread(frame: pd.DataFrame) -> pd.DataFrame:
    """股债利差（日频，含均线）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    missing = {"日期", "沪深300指数", "股债利差", "股债利差均线"} - set(frame.columns)
    if missing:
        raise ValueError("股债利差缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": pd.to_datetime(
                frame["日期"], format="mixed", errors="coerce"
            ).dt.date,
            "close": pd.to_numeric(frame["沪深300指数"], errors="coerce"),
            "spread": pd.to_numeric(frame["股债利差"], errors="coerce"),
            "spread_ma": pd.to_numeric(frame["股债利差均线"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


def normalize_buffett_index(frame: pd.DataFrame) -> pd.DataFrame:
    """巴菲特指标（收盘价/总市值/GDP）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    missing = {"日期", "收盘价", "总市值", "GDP"} - set(frame.columns)
    if missing:
        raise ValueError("巴菲特指标缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": pd.to_datetime(
                frame["日期"], format="mixed", errors="coerce"
            ).dt.date,
            "close": pd.to_numeric(frame["收盘价"], errors="coerce"),
            "total_market_cap": pd.to_numeric(frame["总市值"], errors="coerce"),
            "gdp": pd.to_numeric(frame["GDP"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized["market_cap_to_gdp"] = normalized["total_market_cap"] / normalized["gdp"]
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


def normalize_market_cap_deposit(payload: dict) -> pd.DataFrame:
    """A股总市值/存款比 + 回归通道。

    ``points`` 是 ``[{date, value}]``，而 ``mid/upper/lower/hs300`` 是**与 points
    按下标对齐的纯数值数组**（首项可能为 None），因此只能按位置赋值。
    """
    payload = payload or {}
    points = payload.get("points") or []
    if not points:
        return pd.DataFrame()
    merged = pd.DataFrame(points).rename(columns={"value": "ratio"})
    for field in ("mid", "upper", "lower", "hs300"):
        values = payload.get(field)
        if not isinstance(values, list) or len(values) != len(merged):
            continue
        merged[field] = pd.to_numeric(pd.Series(values), errors="coerce")
    merged["date"] = _parse_date(merged["date"])
    merged = merged.dropna(subset=["date"])
    for column in merged.columns:
        if column != "date":
            merged[column] = pd.to_numeric(merged[column], errors="coerce")
    merged = merged.rename(columns={"hs300": "hs300_close"})
    merged = merged.sort_values("date", kind="mergesort")
    merged = merged.drop_duplicates(subset=["date"], keep="last")
    return _finalize(merged.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_risk_premium(payload: dict) -> pd.DataFrame:
    """风险溢价（全A/沪深300/上证50/沪深300剔除金融）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    missing = {"date", "close", "riskPremium"} - set(frame.columns)
    if missing:
        raise ValueError("风险溢价缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "close": pd.to_numeric(frame["close"], errors="coerce"),
            "risk_premium": pd.to_numeric(frame["riskPremium"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_etf300_ratio(payload: dict) -> pd.DataFrame:
    """头部 300ETF 占沪深300流通市值比例。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    if "tradeDate" not in frame.columns:
        raise ValueError("300ETF 占比缺少 tradeDate 字段")
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["tradeDate"]),
            "etf_nav_mv": pd.to_numeric(frame.get("etfNavMv"), errors="coerce"),
            "float_mv": pd.to_numeric(frame.get("floatMv"), errors="coerce"),
            "free_float_mv": pd.to_numeric(frame.get("freeFloatMv"), errors="coerce"),
            "total_mv": pd.to_numeric(frame.get("totalMv"), errors="coerce"),
            "ratio": pd.to_numeric(frame.get("ratio"), errors="coerce"),
            "hs300_close": pd.to_numeric(frame.get("hs300Close"), errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_below_net_asset(frame: pd.DataFrame) -> pd.DataFrame:
    """破净股统计（家数 + 占比）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    missing = {
        "date",
        "below_net_asset",
        "total_company",
        "below_net_asset_ratio",
    } - set(frame.columns)
    if missing:
        raise ValueError("破净统计缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "below_net_asset": pd.to_numeric(frame["below_net_asset"], errors="coerce"),
            "total_company": pd.to_numeric(frame["total_company"], errors="coerce"),
            "below_net_asset_ratio": pd.to_numeric(
                frame["below_net_asset_ratio"], errors="coerce"
            ),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


# --------------------------------------------------------------------------- #
# 归一化：情绪与拥挤度
# --------------------------------------------------------------------------- #


def normalize_congestion(payload: dict) -> pd.DataFrame:
    """大盘/深市/创业板拥挤度。"""
    items = (payload or {}).get("items") or []
    if not items:
        return pd.DataFrame()
    frame = pd.DataFrame(items)
    if "date" not in frame.columns:
        raise ValueError("拥挤度缺少 date 字段")
    rename = {
        "close": "close",
        "congestion": "congestion",
        "congestionPercent": "congestion_percent",
        "top5Amount": "top5_amount",
        "totalAmount": "total_amount",
        "top5AmountYi": "top5_amount_yi",
        "totalAmountYi": "total_amount_yi",
    }
    normalized = frame.loc[:, [c for c in rename if c in frame.columns]].rename(
        columns=rename
    )
    normalized.insert(0, "date", _parse_date(frame["date"]))
    for column in normalized.columns:
        if column != "date":
            normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
    normalized = normalized.dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_market_turnover(payload: dict) -> pd.DataFrame:
    """全市场换手率（1/7/30 日）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    if "tradeDate" not in frame.columns:
        raise ValueError("换手率缺少 tradeDate 字段")
    rename = {
        "turnover1d": "turnover_1d",
        "turnover7d": "turnover_7d",
        "turnover30d": "turnover_30d",
        "shClose": "sh_close",
        "szClose": "sz_close",
        "hs300Close": "hs300_close",
        "cybClose": "cyb_close",
        "zz500Close": "zz500_close",
    }
    normalized = frame.loc[:, [c for c in rename if c in frame.columns]].rename(
        columns=rename
    )
    normalized.insert(0, "date", _parse_date(frame["tradeDate"]))
    for column in normalized.columns:
        if column != "date":
            normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
    normalized = normalized.dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_stock_day_limit(payload) -> pd.DataFrame:
    """涨停板统计（接口返回裸数组）。"""
    data = payload if isinstance(payload, list) else (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    if "tradeDate" not in frame.columns:
        raise ValueError("涨停统计缺少 tradeDate 字段")
    normalized = frame.copy()
    normalized["date"] = _parse_date(normalized.pop("tradeDate"))
    normalized = normalized.rename(columns={c: _snake(c) for c in normalized.columns})
    for column in normalized.columns:
        if column != "date":
            normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
    normalized = normalized.dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_high_low(frame: pd.DataFrame) -> pd.DataFrame:
    """创新高/新低数量（20/60/120 日）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    if "date" not in frame.columns:
        raise ValueError("新高低缺少 date 字段")
    normalized = frame.copy()
    normalized["date"] = _parse_date(normalized["date"])
    for column in normalized.columns:
        if column != "date":
            normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
    normalized = normalized.dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


def normalize_kdj_statistics(payload: dict) -> pd.DataFrame:
    """KDJ 指标平均值（指标行可能缺 k/d/j）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    if "date" not in frame.columns:
        raise ValueError("KDJ 缺少 date 字段")
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "index_code": frame.get("indexCode"),
            "close": pd.to_numeric(frame.get("close"), errors="coerce"),
            "k": pd.to_numeric(frame.get("k"), errors="coerce"),
            "d": pd.to_numeric(frame.get("d"), errors="coerce"),
            "j": pd.to_numeric(frame.get("j"), errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_small_cap_crowding(payload: dict) -> pd.DataFrame:
    """小市值因子拥挤度与估值。"""
    items = (payload or {}).get("items") or []
    if not items:
        return pd.DataFrame()
    frame = pd.DataFrame(items)
    if "date" not in frame.columns:
        raise ValueError("小市值因子缺少 date 字段")
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "index_code": frame.get("indexCode"),
            "pb_rate": pd.to_numeric(frame.get("pbRate"), errors="coerce"),
            "turnover_rate": pd.to_numeric(frame.get("turnoverRate"), errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


# --------------------------------------------------------------------------- #
# 归一化：赚钱效应快照
# --------------------------------------------------------------------------- #

_ACTIVITY_ITEMS = {
    "上涨": "up_count",
    "涨停": "limit_up_count",
    "真实涨停": "real_limit_up_count",
    "st st*涨停": "st_limit_up_count",
    "下跌": "down_count",
    "跌停": "limit_down_count",
    "真实跌停": "real_limit_down_count",
    "st st*跌停": "st_limit_down_count",
    "平盘": "flat_count",
    "停牌": "suspended_count",
    "活跃度": "activity",
    "统计日期": "snapshot_time",
}


def normalize_market_activity(frame: pd.DataFrame) -> pd.DataFrame:
    """赚钱效应（实时快照，宽表化）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    missing = {"item", "value"} - set(frame.columns)
    if missing:
        raise ValueError("赚钱效应缺少字段: " + ", ".join(sorted(missing)))
    mapped = {
        _ACTIVITY_ITEMS.get(
            str(row["item"]).strip(), _snake(str(row["item"]).strip())
        ): row["value"]
        for _, row in frame.iterrows()
    }
    snapshot_time = pd.to_datetime(mapped.pop("snapshot_time", None), errors="coerce")
    if pd.isna(snapshot_time):
        return pd.DataFrame()
    record = {"snapshot_time": snapshot_time}
    for key, value in mapped.items():
        if key == "activity":
            record[key] = str(value)
        else:
            record[key] = pd.to_numeric(value, errors="coerce")
    record["date"] = snapshot_time.date()
    result = pd.DataFrame([record])
    return _finalize(result, SOURCE_AKSHARE)


# --------------------------------------------------------------------------- #
# 归一化：宏观
# --------------------------------------------------------------------------- #


def normalize_m1_ppi(payload: dict) -> pd.DataFrame:
    """M1-PPI 剪刀差（月频）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    required = {"date", "m1MinusPpi", "m1Yoy", "ppiYoy"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError("M1-PPI 缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "m1_minus_ppi": pd.to_numeric(frame["m1MinusPpi"], errors="coerce"),
            "m1_yoy": pd.to_numeric(frame["m1Yoy"], errors="coerce"),
            "ppi_yoy": pd.to_numeric(frame["ppiYoy"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


def normalize_m2_gdp(payload: dict) -> pd.DataFrame:
    """M2/GDP（年频）。"""
    data = (payload or {}).get("data") or []
    if not data:
        return pd.DataFrame()
    frame = pd.DataFrame(data)
    required = {"date", "m2", "gdp"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError("M2/GDP 缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "m2": pd.to_numeric(frame["m2"], errors="coerce"),
            "gdp": pd.to_numeric(frame["gdp"], errors="coerce"),
            "country": frame.get("country"),
        }
    ).dropna(subset=["date"])
    normalized["m2_to_gdp"] = normalized["m2"] / normalized["gdp"]
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_LEGULEGU)


# --------------------------------------------------------------------------- #
# 归一化：基金仓位
# --------------------------------------------------------------------------- #


def normalize_fund_position(frame: pd.DataFrame, series: str) -> pd.DataFrame:
    """基金仓位（周频）。"""
    if frame is None or frame.empty:
        return pd.DataFrame()
    missing = {"date", "close", "position"} - set(frame.columns)
    if missing:
        raise ValueError("基金仓位缺少字段: " + ", ".join(sorted(missing)))
    normalized = pd.DataFrame(
        {
            "date": _parse_date(frame["date"]),
            "series": series,
            "close": pd.to_numeric(frame["close"], errors="coerce"),
            "position": pd.to_numeric(frame["position"], errors="coerce"),
        }
    ).dropna(subset=["date"])
    normalized = normalized.sort_values("date", kind="mergesort")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    return _finalize(normalized.reset_index(drop=True), SOURCE_AKSHARE)


# --------------------------------------------------------------------------- #
# 采集器
# --------------------------------------------------------------------------- #


class MarketIndicatorCollector:
    """按分组采集市场指标，序列级失败隔离。"""

    def __init__(
        self,
        store: ParquetStore | None = None,
        session: LeguleguSession | None = None,
        akshare_module=ak,
        legulegu_fetcher=None,
        request_interval: float = DEFAULT_REQUEST_INTERVAL,
        sleep_fn=time.sleep,
        clock=time.monotonic,
    ):
        self.store = store or ParquetStore()
        self.ak = akshare_module
        self._session = session
        self._legulegu_fetcher = legulegu_fetcher or self._fetch_legulegu
        self._start_date = None
        self.request_interval = request_interval
        self._sleep = sleep_fn
        self._clock = clock
        self._last_request_at: float | None = None

    def _throttle_request(self) -> None:
        """所有乐咕请求（直连 + akshare 封装）共享同一节流窗口。"""
        if self._last_request_at is not None:
            remaining = self.request_interval - (self._clock() - self._last_request_at)
            if remaining > 0:
                self._sleep(remaining)
        self._last_request_at = self._clock()

    def _ak(self, method_name: str, *args, **kwargs):
        """调用 akshare 乐咕封装，并在调用前统一节流。"""
        self._throttle_request()
        return getattr(self.ak, method_name)(*args, **kwargs)

    def _fetch_legulegu(self, api_path: str, params: dict | None = None):
        if self._session is None:
            self._session = LeguleguSession()
        self._throttle_request()
        return self._session.get_json(LEGULEGU_PAGE, api_path, params or {})

    # -- 内部执行器 ---------------------------------------------------------

    def _run(
        self,
        category: str,
        key: str,
        produce,
        force_all: bool,
        date_col: str = "date",
        cast_date: bool = True,
        start_date=None,
        period: str | None = None,
    ) -> bool:
        try:
            frame = produce()
            if frame is None or frame.empty:
                logger.warning(f"{category}/{key} 返回空数据，未写入并记为失败")
                return False
            effective_start = (
                start_date
                if start_date is not None
                else getattr(self, "_start_date", None)
            )
            if effective_start is not None and date_col in frame.columns:
                prepared = frame.copy()
                if cast_date:
                    prepared[date_col] = pd.to_datetime(
                        prepared[date_col], errors="coerce"
                    ).dt.date
                else:
                    prepared[date_col] = pd.to_datetime(
                        prepared[date_col], errors="coerce"
                    )
                frame = prepared[prepared[date_col] >= effective_start]
                if frame.empty:
                    logger.info(f"{category}/{key} 起始日期之后无数据")
                    return True
            rows = save_incremental(
                self.store,
                frame,
                category,
                key,
                date_col=date_col,
                force_all=force_all,
                cast_date=cast_date,
                period=period,
            )
            logger.info(f"{category}/{key} 落库 {rows} 行")
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"{category}/{key} 同步失败: {type(exc).__name__}: {exc}")
            return False

    # -- 分组 ---------------------------------------------------------------

    def collect_valuation(self, force_all: bool = False) -> list[tuple[str, str]]:
        failures: list[tuple[str, str]] = []
        markets = {"sh": "上证", "sz": "深证", "cyb": "创业板"}
        for prefix, symbol in markets.items():
            if not self._run(
                CATEGORY_VALUATION,
                f"{prefix}_pe",
                lambda s=symbol: normalize_market_pe(
                    self._ak("stock_market_pe_lg", symbol=s), s
                ),
                force_all,
                period="M",
            ):
                failures.append((f"{prefix}_pe", "见日志"))
        for prefix, symbol in markets.items():
            if not self._run(
                CATEGORY_VALUATION,
                f"{prefix}_pb",
                lambda s=symbol: normalize_market_pb(
                    self._ak("stock_market_pb_lg", symbol=s), s
                ),
                force_all,
                period="M",
            ):
                failures.append((f"{prefix}_pb", "见日志"))
        if not self._run(
            CATEGORY_VALUATION,
            "kcb_pe",
            lambda: normalize_kcb_pe(
                self._fetch_legulegu("/api/stockdata/get-ke-chuang-ban-pe")
            ),
            force_all,
        ):
            failures.append(("kcb_pe", "见日志"))
        if not self._run(
            CATEGORY_VALUATION,
            "all_a_pe",
            lambda: normalize_all_a_pe(self._ak("stock_a_ttm_lyr")),
            force_all,
            period="M",
        ):
            failures.append(("all_a_pe", "见日志"))
        if not self._run(
            CATEGORY_VALUATION,
            "all_a_pb",
            lambda: normalize_all_a_pb(self._ak("stock_a_all_pb")),
            force_all,
            period="M",
        ):
            failures.append(("all_a_pb", "见日志"))
        return failures

    def collect_dividend(self, force_all: bool = False) -> list[tuple[str, str]]:
        failures: list[tuple[str, str]] = []
        if not self._run(
            CATEGORY_DIVIDEND,
            "a_share",
            lambda: normalize_dividend_yield(
                self._ak("stock_a_gxl_lg", symbol="上证A股"), "a_share"
            ),
            force_all,
        ):
            failures.append(("a_share", "见日志"))
        if not self._run(
            CATEGORY_DIVIDEND,
            "hsi",
            lambda: normalize_dividend_yield(self._ak("stock_hk_gxl_lg"), "hsi"),
            force_all,
            period="M",
        ):
            failures.append(("hsi", "见日志"))
        return failures

    def collect_bottom(self, force_all: bool = False) -> list[tuple[str, str]]:
        failures: list[tuple[str, str]] = []

        def add(key: str, produce) -> None:
            if not self._run(CATEGORY_BOTTOM, key, produce, force_all):
                failures.append((key, "见日志"))

        add(
            "equity_bond_spread",
            lambda: normalize_equity_bond_spread(self._ak("stock_ebs_lg")),
        )
        add(
            "buffett",
            lambda: normalize_buffett_index(self._ak("stock_buffett_index_lg")),
        )
        add(
            "mktcap_deposit",
            lambda: normalize_market_cap_deposit(
                self._fetch_legulegu("/api/stockdata/market-cap-deposit-ratio")
            ),
        )
        for key, api, params in (
            ("risk_premium_all_a", "/api/stockdata/risk-premium/a", {}),
            ("risk_premium_hs300", "/api/stockdata/risk-premium/hs300", {}),
            ("risk_premium_sz50", "/api/stockdata/risk-premium/sz50", {}),
            (
                "risk_premium_hs300_ex_fin",
                "/api/stockdata/hs300-tcjr-risk-premium",
                {},
            ),
        ):
            add(
                key,
                lambda a=api, p=params: normalize_risk_premium(
                    self._fetch_legulegu(a, p)
                ),
            )
        add(
            "etf300_ratio",
            lambda: normalize_etf300_ratio(
                self._fetch_legulegu("/api/stockdata/hs300-etf-ratio")
            ),
        )
        add(
            "below_net_asset",
            lambda: normalize_below_net_asset(
                self._ak("stock_a_below_net_asset_statistics")
            ),
        )
        return failures

    def collect_sentiment(self, force_all: bool = False) -> list[tuple[str, str]]:
        failures: list[tuple[str, str]] = []

        def add(key: str, produce) -> None:
            if not self._run(CATEGORY_SENTIMENT, key, produce, force_all):
                failures.append((key, "见日志"))

        for key, api in (
            ("congestion_all", "/api/stockdata/ashares-congestion"),
            ("congestion_sz", "/api/stockdata/szshares-congestion"),
            ("congestion_cyb", "/api/stockdata/cyshares-congestion"),
        ):
            add(key, lambda a=api: normalize_congestion(self._fetch_legulegu(a)))
        add(
            "turnover",
            lambda: normalize_market_turnover(
                self._fetch_legulegu("/api/stockdata/market-turnover-rate")
            ),
        )
        add(
            "limit_up",
            lambda: normalize_stock_day_limit(
                self._fetch_legulegu("/api/stockdata/stock-day-limit-total")
            ),
        )
        add(
            "high_low",
            lambda: normalize_high_low(
                self._ak("stock_a_high_low_statistics", symbol="all")
            ),
        )
        add(
            "kdj",
            lambda: normalize_kdj_statistics(
                self._fetch_legulegu(
                    "/api/stockdata/member-ship/get-kdj-statistics/all"
                )
            ),
        )
        add(
            "small_cap_crowding",
            lambda: normalize_small_cap_crowding(
                self._fetch_legulegu("/api/stockdata/low-market-cap")
            ),
        )
        return failures

    def collect_activity(self, force_all: bool = False) -> list[tuple[str, str]]:
        failures: list[tuple[str, str]] = []
        if force_all:
            logger.warning(
                "market_activity_snapshot 为逐日累积的唯一快照源，忽略 --force-all，始终合并"
            )
        if not self._run(
            CATEGORY_ACTIVITY,
            "market",
            lambda: normalize_market_activity(self._ak("stock_market_activity_legu")),
            False,
            date_col="date",
        ):
            failures.append(("market_activity", "见日志"))
        return failures

    def collect_macro(self, force_all: bool = False) -> list[tuple[str, str]]:
        failures: list[tuple[str, str]] = []
        if not self._run(
            CATEGORY_MACRO,
            "m1_ppi",
            lambda: normalize_m1_ppi(self._fetch_legulegu("/api/stock-data/m1-ppi")),
            force_all,
            period="M",
        ):
            failures.append(("m1_ppi", "见日志"))
        if not self._run(
            CATEGORY_MACRO,
            "m2_gdp",
            lambda: normalize_m2_gdp(self._fetch_legulegu("/api/stock-data/m2-gdp")),
            force_all,
            period="Y",
        ):
            failures.append(("m2_gdp", "见日志"))
        return failures

    def collect_fund(self, force_all: bool = False) -> list[tuple[str, str]]:
        failures: list[tuple[str, str]] = []
        if not self._run(
            CATEGORY_FUND,
            "equity_fund",
            lambda: normalize_fund_position(
                self._ak("fund_stock_position_lg"), "equity_fund"
            ),
            force_all,
        ):
            failures.append(("equity_fund", "见日志"))
        if not self._run(
            CATEGORY_FUND,
            "flexible_fund",
            lambda: normalize_fund_position(
                self._ak("fund_linghuo_position_lg"), "flexible_fund"
            ),
            force_all,
        ):
            failures.append(("flexible_fund", "见日志"))
        return failures

    # -- 调度 ---------------------------------------------------------------

    def _collect_margin(
        self, force_all: bool = False, start_date: date | None = None
    ) -> list[tuple[str, str]]:
        from data_ingestion.collectors.margin_trading_collector import (
            MarginTradingCollector,
        )

        _, failures = MarginTradingCollector(store=self.store).collect(
            force_all=force_all, start_date=start_date
        )
        return failures

    def collect(
        self,
        groups: list[str] | None = None,
        force_all: bool = False,
        start_date=None,
    ):
        """按分组执行，返回 (成功组数, 失败清单)。"""
        selected = list(groups or ALL_GROUPS)
        unknown = [g for g in selected if g not in GROUP_CATEGORIES]
        if unknown:
            raise ValueError("未知分组: " + ", ".join(unknown))

        self._start_date = start_date
        handlers = {
            "valuation": self.collect_valuation,
            "dividend": self.collect_dividend,
            "bottom": self.collect_bottom,
            "sentiment": self.collect_sentiment,
            "activity": self.collect_activity,
            "margin": self._collect_margin,
            "macro": self.collect_macro,
            "fund": self.collect_fund,
        }
        success, failures = 0, []
        for group in selected:
            logger.info(f"开始同步分组: {group}")
            if group == "margin":
                group_failures = handlers[group](
                    force_all=force_all, start_date=start_date
                )
            else:
                group_failures = handlers[group](force_all=force_all)
            if group_failures:
                failures.extend(group_failures)
            else:
                success += 1
        return success, failures
