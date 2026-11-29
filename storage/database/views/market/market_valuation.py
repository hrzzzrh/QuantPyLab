from storage.database.view_base import DuckDBView, build_schema_map_expr


class MarketValuationView(DuckDBView):
    """市场整体估值温度（上证/深证/创业板/科创板 PE·PB、全A 等权与中位数）。"""

    name = "market_valuation"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/market_valuation/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
