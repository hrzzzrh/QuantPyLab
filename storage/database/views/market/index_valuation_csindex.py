from storage.database.view_base import DuckDBView, build_schema_map_expr


class IndexValuationCsindexView(DuckDBView):
    """规模指数估值（中证官方口径，日频）。"""

    name = "index_valuation_csindex"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/index_valuation_csindex/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
