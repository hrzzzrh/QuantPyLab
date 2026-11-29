from storage.database.view_base import DuckDBView, build_schema_map_expr


class MarketSentimentView(DuckDBView):
    """情绪与拥挤度（拥挤度、换手率、涨停统计、新高低、KDJ、小市值因子）。"""

    name = "market_sentiment"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/market_sentiment/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
