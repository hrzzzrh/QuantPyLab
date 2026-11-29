"""单元测试: 市场指标视图定义与 schema 数据集注册。"""

import pytest

import storage.database.view_base as view_base
from storage.database.schema_builder import DATASET_PATTERNS
from storage.database.views.market.dividend_yield import DividendYieldView
from storage.database.views.market.fund_position import FundPositionView
from storage.database.views.market.index_valuation import IndexValuationView
from storage.database.views.market.index_valuation_csindex import (
    IndexValuationCsindexView,
)
from storage.database.views.market.macro_indicator import MacroIndicatorView
from storage.database.views.market.margin_trading import MarginTradingView
from storage.database.views.market.market_activity_snapshot import (
    MarketActivitySnapshotView,
)
from storage.database.views.market.market_bottom import MarketBottomView
from storage.database.views.market.market_sentiment import MarketSentimentView
from storage.database.views.market.market_valuation import MarketValuationView

VIEW_CLASSES = (
    IndexValuationView,
    IndexValuationCsindexView,
    MarketValuationView,
    DividendYieldView,
    MarketBottomView,
    MarketSentimentView,
    MarketActivitySnapshotView,
    MarginTradingView,
    MacroIndicatorView,
    FundPositionView,
)


@pytest.fixture(autouse=True)
def _stub_schema(monkeypatch):
    """避免读真实 parquet：schema 由桩替代。"""
    monkeypatch.setattr(
        view_base,
        "ensure_schema",
        lambda dataset: {"date": "DATE", "source": "VARCHAR"},
    )


def test_every_view_registered_in_dataset_patterns():
    for view_class in VIEW_CLASSES:
        name = view_class().name
        assert name in DATASET_PATTERNS
        assert DATASET_PATTERNS[name] == f"{name}/*/*.parquet"


def test_views_read_atomic_partition_files_only():
    for view_class in VIEW_CLASSES:
        name = view_class().name
        sql = view_class().get_sql("/warehouse")
        assert f"{name}/*/data.parquet" in sql
        assert "*/*.parquet" not in sql
        assert "symbol=([^/]+)/data" in sql


def test_views_have_no_interdependencies():
    for view_class in VIEW_CLASSES:
        assert view_class().dependencies == []
