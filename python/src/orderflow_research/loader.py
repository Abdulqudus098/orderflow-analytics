from pathlib import Path

import duckdb
import polars as pl


def load_signals_duckdb(data_dir: str | Path, symbol: str | None = None) -> pl.DataFrame:
    """Query recorded Parquet signal parts via DuckDB and return a sorted Polars DataFrame."""
    data_path = Path(data_dir)
    pattern = str(data_path / "*_signals_part*.parquet")
    if not list(data_path.glob("*_signals_part*.parquet")):
        raise FileNotFoundError(f"No Parquet signal files found in {data_path}")

    con = duckdb.connect()
    where_clause = f"WHERE symbol = '{symbol}'" if symbol else ""
    query = f"""
        SELECT
            timestamp_ms,
            symbol,
            best_bid,
            best_ask,
            best_bid_size,
            best_ask_size,
            mid_price,
            micro_price,
            (micro_price - mid_price) / mid_price * 10000.0 AS micro_div_bps,
            spread_bps,
            obi_l1,
            obi_l5,
            obi_l10,
            ofi,
            tfi,
            vpin,
            realized_vol_bps,
            tick_to_signal_us
        FROM read_parquet('{pattern}')
        {where_clause}
        ORDER BY timestamp_ms ASC
    """
    return con.execute(query).pl()
