"""单元测试: 市场指标归一化与采集调度（mock 网络与仓库）。"""

from datetime import date

import pandas as pd
import pytest

import storage.file_store.parquet_store as parquet_store_mod
from data_ingestion.collectors.market_indicator_collector import (
    CATEGORY_ACTIVITY,
    CATEGORY_DIVIDEND,
    CATEGORY_MACRO,
    CATEGORY_VALUATION,
    MarketIndicatorCollector,
    _snake,
    normalize_all_a_pb,
    normalize_all_a_pe,
    normalize_below_net_asset,
    normalize_buffett_index,
    normalize_congestion,
    normalize_dividend_yield,
    normalize_equity_bond_spread,
    normalize_etf300_ratio,
    normalize_fund_position,
    normalize_high_low,
    normalize_kcb_pe,
    normalize_kdj_statistics,
    normalize_m1_ppi,
    normalize_m2_gdp,
    normalize_market_activity,
    normalize_market_cap_deposit,
    normalize_market_pb,
    normalize_market_pe,
    normalize_market_turnover,
    normalize_risk_premium,
    normalize_small_cap_crowding,
    normalize_stock_day_limit,
)
from data_ingestion.collectors.partition_merge import save_incremental
from storage.file_store.parquet_store import ParquetStore


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(parquet_store_mod, "WAREHOUSE_DIR", tmp_path)
    return ParquetStore(), tmp_path


def test_snake_case_conversion():
    assert (
        _snake("quantileInAllHistoryMiddlePeTtm")
        == "quantile_in_all_history_middle_pe_ttm"
    )
    assert _snake("high20") == "high20"


def test_normalize_market_pe_dedups_and_sorts():
    frame = pd.DataFrame(
        {
            "日期": ["2026-10-31", "2026-11-24", "2026-11-24"],
            "指数": [3900.0, 3963.82, 3963.82],
            "平均市盈率": [12.0, 13.0, 13.1],
        }
    )
    normalized = normalize_market_pe(frame, "sh")

    assert normalized["date"].tolist() == [date(2026, 10, 31), date(2026, 11, 24)]
    assert normalized["pe"].iloc[-1] == 13.1
    assert normalized["market"].unique().tolist() == ["sh"]


def test_normalize_market_pb_keeps_three_variants():
    frame = pd.DataFrame(
        {
            "日期": ["2026-11-24"],
            "指数": [3963.82],
            "市净率": [1.2],
            "等权市净率": [1.5],
            "市净率中位数": [1.1],
        }
    )
    row = normalize_market_pb(frame, "sh").iloc[0]

    assert (row["pb"], row["pb_equal"], row["pb_median"]) == (1.2, 1.5, 1.1)


def test_normalize_all_a_pe_converts_camel_case_quantiles():
    frame = pd.DataFrame(
        {
            "date": ["2026-11-24"],
            "middlePETTM": [30.82],
            "averagePETTM": [50.26],
            "middlePELYR": [33.0],
            "averagePELYR": [55.0],
            "close": [3963.82],
            "quantileInAllHistoryMiddlePeTtm": [0.61],
        }
    )
    row = normalize_all_a_pe(frame).iloc[0]

    assert row["middle_pe_ttm"] == 30.82
    assert row["average_pe_ttm"] == 50.26
    assert row["quantile_in_all_history_middle_pe_ttm"] == 0.61


def test_normalize_all_a_pb_maps_fields():
    frame = pd.DataFrame(
        {
            "date": ["2026-11-24"],
            "middlePB": [2.18],
            "equalWeightAveragePB": [3.18],
            "close": [3963.82],
        }
    )
    row = normalize_all_a_pb(frame).iloc[0]

    assert row["middle_pb"] == 2.18
    assert row["equal_weight_average_pb"] == 3.18


def test_normalize_kcb_pe_carries_quantiles():
    payload = {
        "data": [
            {
                "date": "2026-11-24",
                "close": 1300.0,
                "pe": 55.5,
                "quantileInAllHistory": 0.72,
                "quantileInRecent10Years": 0.65,
            }
        ]
    }
    row = normalize_kcb_pe(payload).iloc[0]

    assert row["pe"] == 55.5
    assert row["quantile_all_history"] == 0.72
    assert row["quantile_recent_10y"] == 0.65


def test_normalize_dividend_yield():
    frame = pd.DataFrame({"日期": ["2026-11-24"], "股息率": [2.86]})
    row = normalize_dividend_yield(frame, "a_share").iloc[0]

    assert row["dividend_yield"] == 2.86
    assert row["series"] == "a_share"


def test_normalize_equity_bond_spread():
    frame = pd.DataFrame(
        {
            "日期": ["2026-11-24"],
            "沪深300指数": [3963.82],
            "股债利差": [0.063011],
            "股债利差均线": [0.06173],
        }
    )
    row = normalize_equity_bond_spread(frame).iloc[0]

    assert row["spread"] == 0.063011
    assert row["spread_ma"] == 0.06173


def test_normalize_buffett_index_computes_ratio():
    frame = pd.DataFrame(
        {
            "日期": ["2026-11-24"],
            "收盘价": [3963.82],
            "总市值": [1125659.23],
            "GDP": [1401879.0],
        }
    )
    row = normalize_buffett_index(frame).iloc[0]

    assert row["market_cap_to_gdp"] == pytest.approx(1125659.23 / 1401879.0)


def test_normalize_market_cap_deposit_merges_positional_channels():
    payload = {
        "points": [
            {"date": "2004-12-31", "value": 0.2779},
            {"date": "2026-11-24", "value": 0.6446},
        ],
        # mid/upper/lower/hs300 是与 points 按下标对齐的纯数值数组
        "mid": [None, 0.60],
        "upper": [None, 0.70],
        "lower": [None, 0.50],
        "hs300": [None, 3963.82],
    }
    normalized = normalize_market_cap_deposit(payload)

    assert len(normalized) == 2
    row = normalized.iloc[1]
    assert row["ratio"] == 0.6446
    assert row["mid"] == 0.60
    assert row["upper"] == 0.70
    assert row["lower"] == 0.50
    assert row["hs300_close"] == 3963.82
    assert pd.isna(normalized.iloc[0]["mid"])


def test_normalize_risk_premium():
    payload = {"data": [{"date": "2026-10-13", "close": 4275.68, "riskPremium": 3.86}]}
    row = normalize_risk_premium(payload).iloc[0]

    assert row["risk_premium"] == 3.86


def test_normalize_etf300_ratio():
    payload = {
        "data": [
            {
                "tradeDate": "2026-11-24",
                "etfNavMv": 1.0,
                "floatMv": 2.0,
                "freeFloatMv": 3.0,
                "totalMv": 4.0,
                "ratio": 0.25,
                "hs300Close": 3963.82,
            }
        ]
    }
    row = normalize_etf300_ratio(payload).iloc[0]

    assert row["ratio"] == 0.25
    assert row["hs300_close"] == 3963.82


def test_normalize_below_net_asset():
    frame = pd.DataFrame(
        {
            "date": ["2026-11-24"],
            "below_net_asset": [560],
            "total_company": [4540],
            "below_net_asset_ratio": [0.1233],
        }
    )
    row = normalize_below_net_asset(frame).iloc[0]

    assert row["below_net_asset_ratio"] == 0.1233


def test_normalize_congestion_keeps_amount_detail():
    payload = {
        "items": [
            {
                "date": "2026-11-24",
                "close": 3963.82,
                "congestion": 0.31,
                "congestionPercent": 31.0,
                "top5Amount": 3.3e8,
                "totalAmount": 1.0e9,
            }
        ]
    }
    row = normalize_congestion(payload).iloc[0]

    assert row["congestion"] == 0.31
    assert row["congestion_percent"] == 31.0
    assert row["top5_amount"] == 3.3e8


def test_normalize_market_turnover():
    payload = {
        "data": [
            {
                "tradeDate": "2026-11-24",
                "turnover1d": 1.71,
                "turnover7d": 10.5,
                "turnover30d": 47.4,
                "shClose": 3548.37,
                "szClose": 10423.6,
                "hs300Close": 3963.82,
                "cybClose": 2278.99,
                "zz500Close": 6112.43,
            }
        ]
    }
    row = normalize_market_turnover(payload).iloc[0]

    assert row["turnover_1d"] == 1.71
    assert row["hs300_close"] == 3963.82


def test_normalize_stock_day_limit_accepts_bare_list():
    payload = [
        {
            "tradeDate": "2026-11-24",
            "uTotalStock": 55,
            "dTotalStock": 2,
            "limitTimes": 30,
        }
    ]
    row = normalize_stock_day_limit(payload).iloc[0]

    assert row["date"] == date(2026, 11, 24)
    assert row["u_total_stock"] == 55
    assert row["limit_times"] == 30


def test_normalize_high_low():
    frame = pd.DataFrame(
        {
            "date": ["2026-11-24"],
            "close": [3963.82],
            "high20": [94],
            "low20": [1245],
        }
    )
    row = normalize_high_low(frame).iloc[0]

    assert row["high20"] == 94
    assert row["low20"] == 1245


def test_normalize_kdj_tolerates_missing_indicator_values():
    payload = {
        "data": [
            {
                "date": "2026-11-23",
                "indexCode": "all",
                "close": 3540.0,
                "k": 48,
                "d": 53,
                "j": 38,
            },
            {"date": "2026-11-24", "indexCode": "all", "close": 3548.37},
        ]
    }
    normalized = normalize_kdj_statistics(payload)

    assert len(normalized) == 2
    assert pd.isna(normalized.iloc[1]["k"])


def test_normalize_small_cap_crowding():
    payload = {
        "items": [
            {
                "date": "2026-11-24",
                "indexCode": "5",
                "pbRate": 71.5,
                "turnoverRate": 485.65,
            }
        ]
    }
    row = normalize_small_cap_crowding(payload).iloc[0]

    assert row["pb_rate"] == 71.5
    assert row["index_code"] == "5"


def test_normalize_market_activity_wide_format():
    frame = pd.DataFrame(
        {
            "item": ["上涨", "涨停", "活跃度", "统计日期"],
            "value": [2737.0, 69.0, "52.39%", "2026-11-25 11:10:00"],
        }
    )
    row = normalize_market_activity(frame).iloc[0]

    assert row["up_count"] == 2737
    assert row["limit_up_count"] == 69
    assert row["activity"] == "52.39%"
    assert row["snapshot_time"] == pd.Timestamp("2026-11-25 11:10:00")


def test_normalize_market_activity_without_snapshot_time_is_empty():
    frame = pd.DataFrame({"item": ["上涨"], "value": [1.0]})
    assert normalize_market_activity(frame).empty


def test_normalize_m1_ppi_parses_year_month():
    payload = {
        "data": [{"date": "202610", "m1MinusPpi": -1.3, "m1Yoy": 4.4, "ppiYoy": 5.7}]
    }
    row = normalize_m1_ppi(payload).iloc[0]

    assert row["date"] == date(2026, 10, 1)
    assert row["m1_minus_ppi"] == -1.3


def test_normalize_m2_gdp_computes_ratio():
    payload = {
        "data": [
            {"date": "2023-12-31", "m2": 2922713.33, "gdp": 1260582.1, "country": "CN"}
        ]
    }
    row = normalize_m2_gdp(payload).iloc[0]

    assert row["m2_to_gdp"] == pytest.approx(2922713.33 / 1260582.1)
    assert row["country"] == "CN"


def test_normalize_fund_position():
    frame = pd.DataFrame(
        {"date": ["2026-11-20"], "close": [3954.57], "position": [96.5]}
    )
    row = normalize_fund_position(frame, "equity_fund").iloc[0]

    assert row["position"] == 96.5
    assert row["series"] == "equity_fund"


class _FakeAkshare:
    """最小化的 akshare 替身：只实现被测分组用到的方法。"""

    def __init__(self, dividend_frame=None, raise_on=None, activity_frame=None):
        self._dividend_frame = dividend_frame
        self._raise_on = raise_on
        self._activity_frame = activity_frame

    def _maybe_raise(self, name):
        if self._raise_on == name:
            raise RuntimeError(f"{name} 失败")

    def stock_a_gxl_lg(self, symbol="上证A股"):
        self._maybe_raise("stock_a_gxl_lg")
        return self._dividend_frame

    def stock_hk_gxl_lg(self):
        self._maybe_raise("stock_hk_gxl_lg")
        return self._dividend_frame

    def stock_market_activity_legu(self):
        self._maybe_raise("stock_market_activity_legu")
        return self._activity_frame


def test_collect_dividend_writes_partitions(store):
    s, base = store
    frame = pd.DataFrame({"日期": ["2026-11-24"], "股息率": [2.86]})
    collector = MarketIndicatorCollector(
        store=s, akshare_module=_FakeAkshare(dividend_frame=frame), request_interval=0
    )

    failures = collector.collect_dividend()

    assert failures == []
    for key in ("a_share", "hsi"):
        path = base / CATEGORY_DIVIDEND / f"symbol={key}" / "data.parquet"
        assert path.exists()
        assert pd.read_parquet(path)["dividend_yield"].iloc[0] == 2.86


def test_collect_dividend_isolates_failure(store):
    s, _ = store
    frame = pd.DataFrame({"日期": ["2026-11-24"], "股息率": [2.86]})
    collector = MarketIndicatorCollector(
        store=s,
        akshare_module=_FakeAkshare(dividend_frame=frame, raise_on="stock_hk_gxl_lg"),
        request_interval=0,
    )

    failures = collector.collect_dividend()

    assert [f[0] for f in failures] == ["hsi"]


def test_collect_rejects_unknown_group(store):
    s, _ = store
    collector = MarketIndicatorCollector(
        store=s, akshare_module=_FakeAkshare(), request_interval=0
    )

    with pytest.raises(ValueError, match="未知分组"):
        collector.collect(groups=["nonexistent"])


def test_start_date_filters_rows(store):
    s, base = store
    frame = pd.DataFrame({"日期": ["2020-01-31", "2026-11-24"], "股息率": [1.0, 2.86]})
    collector = MarketIndicatorCollector(
        store=s, akshare_module=_FakeAkshare(dividend_frame=frame), request_interval=0
    )

    collector.collect(groups=["dividend"], start_date=date(2026, 1, 1))

    result = pd.read_parquet(
        base / CATEGORY_DIVIDEND / "symbol=a_share" / "data.parquet"
    )
    assert len(result) == 1
    assert result["dividend_yield"].iloc[0] == 2.86


def test_collect_macro_uses_legulegu_fetcher(store):
    s, base = store

    def fetcher(api_path, params=None):
        if api_path.endswith("m1-ppi"):
            return {
                "data": [
                    {"date": "202610", "m1MinusPpi": -1.3, "m1Yoy": 4.4, "ppiYoy": 5.7}
                ]
            }
        return {
            "data": [{"date": "2023-12-31", "m2": 100.0, "gdp": 50.0, "country": "CN"}]
        }

    collector = MarketIndicatorCollector(
        store=s,
        legulegu_fetcher=fetcher,
        akshare_module=_FakeAkshare(),
        request_interval=0,
    )

    failures = collector.collect_macro()

    assert failures == []
    assert (base / CATEGORY_MACRO / "symbol=m1_ppi" / "data.parquet").exists()
    assert (base / CATEGORY_MACRO / "symbol=m2_gdp" / "data.parquet").exists()


def _activity_frame(date_text: str, up_count: int, time_text: str = "15:00:00"):
    return pd.DataFrame(
        {
            "item": ["上涨", "下跌", "统计日期"],
            "value": [up_count, 100 - up_count, f"{date_text} {time_text}"],
        }
    )


def test_collect_activity_keeps_one_row_per_day(store):
    s, base = store
    collector = MarketIndicatorCollector(
        store=s,
        akshare_module=_FakeAkshare(
            activity_frame=_activity_frame("2026-11-25", 3000, "11:10:00")
        ),
        request_interval=0,
    )
    assert collector.collect_activity() == []
    collector.ak = _FakeAkshare(
        activity_frame=_activity_frame("2026-11-25", 3200, "15:00:00")
    )
    assert collector.collect_activity() == []

    result = pd.read_parquet(
        base / CATEGORY_ACTIVITY / "symbol=market" / "data.parquet"
    )
    assert len(result) == 1
    assert result["up_count"].iloc[0] == 3200
    assert result["snapshot_time"].iloc[0] == pd.Timestamp("2026-11-25 15:00:00")


def test_collect_activity_ignores_force_all_and_preserves_history(store):
    s, base = store
    path = base / CATEGORY_ACTIVITY / "symbol=market"
    path.mkdir(parents=True)
    save_incremental(
        s,
        pd.DataFrame(
            {
                "date": [date(2026, 11, 24)],
                "snapshot_time": [pd.Timestamp("2026-11-24 15:00:00")],
                "up_count": [2000],
            }
        ),
        CATEGORY_ACTIVITY,
        "market",
    )
    collector = MarketIndicatorCollector(
        store=s,
        akshare_module=_FakeAkshare(activity_frame=_activity_frame("2026-11-25", 3000)),
        request_interval=0,
    )

    assert collector.collect_activity(force_all=True) == []

    result = pd.read_parquet(
        base / CATEGORY_ACTIVITY / "symbol=market" / "data.parquet"
    )
    assert result["date"].astype(str).tolist() == ["2026-11-24", "2026-11-25"]


def test_empty_response_is_counted_as_failure(store):
    s, _ = store
    empty = pd.DataFrame({"日期": [], "股息率": []})
    collector = MarketIndicatorCollector(
        store=s,
        akshare_module=_FakeAkshare(dividend_frame=empty),
        request_interval=0,
    )

    success, failures = collector.collect(groups=["dividend"])

    assert success == 0
    assert {f[0] for f in failures} == {"a_share", "hsi"}


def test_normalize_congestion_amount_units_ratio():
    """源字段 *_amount 为千元、*_amount_yi 为亿元，两者应恒差 1e5。"""
    payload = {
        "items": [
            {
                "date": "2026-09-10",
                "close": 3800.0,
                "top5Amount": 736868264.5223,
                "totalAmount": 1662337526.0149,
                "top5AmountYi": 7368.682645223,
                "totalAmountYi": 16623.375260149,
            }
        ]
    }
    row = normalize_congestion(payload).iloc[0]

    assert row["total_amount"] / row["total_amount_yi"] == pytest.approx(1e5)
    assert row["top5_amount"] / row["top5_amount_yi"] == pytest.approx(1e5)
    assert row["total_amount"] == pytest.approx(1.6623375260149e9)
    assert row["top5_amount"] == pytest.approx(7.368682645223e8)


def test_collect_valuation_uses_monthly_period(store):
    s, base = store

    class _MonthlyFakeAkshare:
        def __init__(self):
            self.date = "2026-11-05"
            self.pe = 20.0

        def stock_market_pe_lg(self, symbol="上证"):
            return pd.DataFrame(
                {"日期": [self.date], "指数": [3900.0], "平均市盈率": [self.pe]}
            )

        def stock_market_pb_lg(self, symbol="上证"):
            return pd.DataFrame(
                {
                    "日期": [self.date],
                    "指数": [3900.0],
                    "市净率": [1.5],
                    "等权市净率": [2.5],
                    "市净率中位数": [2.2],
                }
            )

        def stock_a_ttm_lyr(self):
            return pd.DataFrame()

        def stock_a_all_pb(self):
            return pd.DataFrame()

    fake = _MonthlyFakeAkshare()
    collector = MarketIndicatorCollector(
        store=s,
        akshare_module=fake,
        legulegu_fetcher=lambda *args, **kwargs: {"data": []},
        request_interval=0,
    )

    collector.collect_valuation()
    fake.date, fake.pe = "2026-11-27", 21.0
    collector.collect_valuation()

    result = pd.read_parquet(
        base / CATEGORY_VALUATION / "symbol=sh_pe" / "data.parquet"
    )
    assert len(result) == 1
    assert str(result["date"].iloc[0]) == "2026-11-27"
    assert result["pe"].iloc[0] == 21.0


def test_ak_requests_share_one_throttle_window():
    times = iter([0.0, 0.5, 3.0])
    sleeps: list[float] = []
    collector = MarketIndicatorCollector(
        store=object(),
        akshare_module=_FakeAkshare(),
        request_interval=2.0,
        sleep_fn=sleeps.append,
        clock=lambda: next(times),
    )

    collector._ak("stock_hk_gxl_lg")
    collector._ak("stock_hk_gxl_lg")

    assert sleeps == [1.5]
