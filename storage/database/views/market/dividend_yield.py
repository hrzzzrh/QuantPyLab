from storage.database.view_base import DuckDBView, build_schema_map_expr


class DividendYieldView(DuckDBView):
    """股息率（A股、恒生指数）。"""

    name = "dividend_yield"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/dividend_yield/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
