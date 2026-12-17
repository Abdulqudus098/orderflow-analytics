import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from orderflow_research.evaluation import (
    DEFAULT_HORIZONS,
    add_forward_returns,
    compute_ic_table,
    compute_quantile_returns,
    run_taker_backtest,
)
from orderflow_research.loader import load_signals_duckdb


def generate_report(data_dir: Path, out_dir: Path, symbol: str | None = None) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    df = load_signals_duckdb(data_dir, symbol=symbol)
    df = add_forward_returns(df, DEFAULT_HORIZONS)

    print(f"\nLoaded {len(df):,} signal rows from {data_dir}")
    lat = df["tick_to_signal_us"].to_numpy()
    print(
        f"Rust tick-to-signal latency: p50={np.percentile(lat, 50):.2f}us | "
        f"p95={np.percentile(lat, 95):.2f}us | p99={np.percentile(lat, 99):.2f}us"
    )

    ic_df = compute_ic_table(df, DEFAULT_HORIZONS)
    print("\n=== Information Coefficient (IC) by Signal & Horizon ===")
    print(ic_df)
    ic_df.write_csv(out_dir / "ic_summary.csv")

    # Quantile breakdown for OBI L5 @ 10 ticks
    q_df = compute_quantile_returns(df, signal="obi_l5", horizon=10, n_quantiles=5)
    print("\n=== Conditional Forward Return by OBI (L5) Quintile (10-tick horizon) ===")
    print(q_df)

    # Gross vs net backtest comparison
    bt = run_taker_backtest(df, signal="obi_l5", horizon=10, z_threshold=1.5, taker_fee_bps=0.5)
    print("\n=== Threshold Taker Backtest (OBI L5, |z| >= 1.5, h=10t) ===")
    print(bt)

    # Save diagnostic figure
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    fig.patch.set_facecolor("#0b0e14")
    for ax in axes:
        ax.set_facecolor("#121722")
        ax.tick_params(colors="#cbd5e1")
        for spine in ax.spines.values():
            spine.set_color("#334155")

    # Left: IC decay across horizons
    for sig in ["obi_l1", "obi_l5", "ofi", "tfi"]:
        sub = ic_df.filter(ic_df["signal"] == sig)
        if len(sub) > 0:
            axes[0].plot(
                sub["horizon_ticks"].to_list(),
                sub["pearson_ic"].to_list(),
                marker="o",
                label=sig,
            )
    axes[0].axhline(0, color="#64748b", linestyle="--", linewidth=0.8)
    axes[0].set_title("Signal IC Decay Across Tick Horizons", color="#e2e8f0")
    axes[0].set_xlabel("Horizon (ticks)", color="#94a3b8")
    axes[0].set_ylabel("Pearson IC", color="#94a3b8")
    axes[0].legend(facecolor="#1e293b", labelcolor="#e2e8f0")

    # Right: OBI L5 quintile forward returns
    qs = q_df["quantile"].to_list()
    rets = q_df["mean_fwd_ret_bps"].to_list()
    colors = ["#ef4444" if r < 0 else "#10b981" for r in rets]
    axes[1].bar(qs, rets, color=colors)
    axes[1].axhline(0, color="#64748b", linestyle="--", linewidth=0.8)
    axes[1].set_title("Mean 10-Tick Forward Return by OBI (L5) Quintile", color="#e2e8f0")
    axes[1].set_xlabel("OBI (L5) Quintile (1=Ask Heavy, 5=Bid Heavy)", color="#94a3b8")
    axes[1].set_ylabel("Mean Forward Return (bps)", color="#94a3b8")

    plt.tight_layout()
    plot_path = out_dir / "signal_evaluation.png"
    plt.savefig(plot_path, dpi=150)
    print(f"\nSaved evaluation chart to {plot_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate recorded microstructure signals.")
    parser.add_argument("--data-dir", type=Path, default=Path("../data"))
    parser.add_argument("--out-dir", type=Path, default=Path("../data/report"))
    parser.add_argument("--symbol", type=str, default=None)
    args = parser.parse_args()
    generate_report(args.data_dir, args.out_dir, args.symbol)


if __name__ == "__main__":
    main()
