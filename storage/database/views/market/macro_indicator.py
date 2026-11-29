from storage.database.view_base import DuckDBView, build_schema_map_expr


class MacroIndicatorView(DuckDBView):
    """宏观指标（M1-PPI 剪刀差、M2/GDP）。"""

    name = "macro_indicator"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/macro_indicator/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
