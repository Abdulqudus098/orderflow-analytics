from dataclasses import dataclass

import numpy as np
import polars as pl
from scipy import stats


SIGNALS = ["obi_l1", "obi_l5", "obi_l10", "ofi", "tfi", "micro_div_bps"]
DEFAULT_HORIZONS = [1, 5, 10, 25, 50]


@dataclass
class BacktestSummary:
    signal: str
    horizon_ticks: int
    trades: int
    gross_pnl_bps: float
    net_pnl_bps: float
    avg_spread_bps: float
    win_rate: float
    sharpe_per_trade: float


def add_forward_returns(df: pl.DataFrame, horizons: list[int] = DEFAULT_HORIZONS) -> pl.DataFrame:
    """Compute forward mid-price log returns in basis points over tick horizons."""
    exprs = [
        ((pl.col("mid_price").shift(-h) / pl.col("mid_price")).log() * 10_000.0).alias(
            f"fwd_ret_{h}t_bps"
        )
        for h in horizons
    ]
    return df.with_columns(exprs)


def compute_ic_table(df: pl.DataFrame, horizons: list[int] = DEFAULT_HORIZONS) -> pl.DataFrame:
    """Compute Pearson & Spearman Information Coefficient (IC) and t-stats across signals & horizons."""
    rows = []
    for sig in SIGNALS:
        if sig not in df.columns:
            continue
        for h in horizons:
            ret_col = f"fwd_ret_{h}t_bps"
            sub = df.select([sig, ret_col]).drop_nulls()
            x = sub[sig].to_numpy()
            y = sub[ret_col].to_numpy()
            if len(x) < 10 or np.std(x) < 1e-12 or np.std(y) < 1e-12:
                continue
            pearson_r, p_val = stats.pearsonr(x, y)
            spearman_r, _ = stats.spearmanr(x, y)
            t_stat = pearson_r * np.sqrt((len(x) - 2) / max(1e-12, 1.0 - pearson_r**2))
            rows.append(
                {
                    "signal": sig,
                    "horizon_ticks": h,
                    "n": len(x),
                    "pearson_ic": float(pearson_r),
                    "spearman_ic": float(spearman_r),
                    "t_stat": float(t_stat),
                    "p_value": float(p_val),
                }
            )
    return pl.DataFrame(rows)


def compute_quantile_returns(
    df: pl.DataFrame, signal: str, horizon: int = 10, n_quantiles: int = 5
) -> pl.DataFrame:
    """Bucket a signal into quantiles and measure conditional mean forward return (bps)."""
    ret_col = f"fwd_ret_{horizon}t_bps"
    sub = df.select([signal, ret_col]).drop_nulls()
    x = sub[signal].to_numpy()
    y = sub[ret_col].to_numpy()
    edges = np.quantile(x, np.linspace(0, 1, n_quantiles + 1))
    edges[0] -= 1e-9
    edges[-1] += 1e-9
    bins = np.clip(np.digitize(x, edges[1:-1]), 0, n_quantiles - 1)

    rows = []
    for q in range(n_quantiles):
        mask = bins == q
        if mask.sum() == 0:
            continue
        rows.append(
            {
                "quantile": q + 1,
                "count": int(mask.sum()),
                "mean_signal": float(np.mean(x[mask])),
                "mean_fwd_ret_bps": float(np.mean(y[mask])),
                "std_fwd_ret_bps": float(np.std(y[mask])),
            }
        )
    return pl.DataFrame(rows)


def run_taker_backtest(
    df: pl.DataFrame,
    signal: str = "obi_l5",
    horizon: int = 10,
    z_threshold: float = 1.5,
    taker_fee_bps: float = 1.0,
) -> BacktestSummary:
    """Simple non-overlapping threshold strategy checking gross vs spread+fee-adjusted PnL."""
    ret_col = f"fwd_ret_{horizon}t_bps"
    sub = df.select([signal, ret_col, "spread_bps"]).drop_nulls()
    s = sub[signal].to_numpy()
    r = sub[ret_col].to_numpy()
    sp = sub["spread_bps"].to_numpy()

    z = (s - np.mean(s)) / max(np.std(s), 1e-12)
    gross_pnls = []
    net_pnls = []
    i = 0
    n = len(z)
    while i < n:
        if abs(z[i]) >= z_threshold:
            direction = 1.0 if z[i] > 0 else -1.0
            gross = direction * r[i]
            # Crossing the spread on entry + exit + round-trip taker fees
            cost = sp[i] + 2.0 * taker_fee_bps
            gross_pnls.append(gross)
            net_pnls.append(gross - cost)
            i += horizon  # non-overlapping holding period
        else:
            i += 1

    if not gross_pnls:
        return BacktestSummary(signal, horizon, 0, 0.0, 0.0, float(np.mean(sp)), 0.0, 0.0)

    g_arr = np.array(gross_pnls)
    n_arr = np.array(net_pnls)
    sharpe = float(np.mean(g_arr) / max(np.std(g_arr), 1e-12))
    return BacktestSummary(
        signal=signal,
        horizon_ticks=horizon,
        trades=len(g_arr),
        gross_pnl_bps=float(np.sum(g_arr)),
        net_pnl_bps=float(np.sum(n_arr)),
        avg_spread_bps=float(np.mean(sp)),
        win_rate=float(np.mean(g_arr > 0)),
        sharpe_per_trade=sharpe,
    )
