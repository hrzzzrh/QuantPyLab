from storage.database.view_base import DuckDBView, build_schema_map_expr


class FundPositionView(DuckDBView):
    """基金仓位（股票型、灵活配置型，周频）。"""

    name = "fund_position"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/fund_position/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
