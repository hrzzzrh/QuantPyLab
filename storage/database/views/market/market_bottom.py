from storage.database.view_base import DuckDBView, build_schema_map_expr


class MarketBottomView(DuckDBView):
    """底部与风险指标（股债利差、巴菲特指标、风险溢价、破净率等）。"""

    name = "market_bottom"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/market_bottom/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
