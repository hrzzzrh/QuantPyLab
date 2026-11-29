from storage.database.view_base import DuckDBView, build_schema_map_expr


class MarginTradingView(DuckDBView):
    """沪深融资融券（交易所披露值，经 akshare/金十转载；2010-03 起）。"""

    name = "margin_trading"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/margin_trading/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
