from storage.database.view_base import DuckDBView, build_schema_map_expr


class MarketActivitySnapshotView(DuckDBView):
    """赚钱效应快照（涨跌停家数、活跃度），按快照时间逐日累积。"""

    name = "market_activity_snapshot"

    def get_sql(self, warehouse_dir: str) -> str:
        schema_expr = build_schema_map_expr(self.name)
        return rf"""CREATE OR REPLACE VIEW {self.name} AS
            SELECT *, regexp_extract(filename, 'symbol=([^/]+)/data\.parquet', 1) AS symbol
            FROM read_parquet(
                '{warehouse_dir}/market_activity_snapshot/*/data.parquet',
                filename=true,
                schema={schema_expr}
            )"""
