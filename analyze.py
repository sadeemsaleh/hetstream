#!/usr/bin/env python3
"""Summarize results/runs.csv and results/stream_runs.csv into tables and figures."""
import argparse, os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

COLOR = {"spark": "#2F6DB5", "flink": "#1E9E8A", "blocking": "#1E9E8A", "pipelined": "#D9822B",
         "flink-lowlat": "#D9822B", "python": "#6B7280"}
NAME = {"spark": "Spark", "flink": "Flink", "blocking": "Blocking", "pipelined": "Pipelined",
        "flink-lowlat": "Flink (low-latency)", "python": "Python baseline"}
INK, MUTED, GRID = "#1F2937", "#6B7280", "#E5E7EB"

plt.rcParams.update({
    "font.family": "serif", "font.serif": ["Times New Roman", "Times", "STIXGeneral", "DejaVu Serif"],
    "mathtext.fontset": "stix", "font.size": 9, "axes.titlesize": 9, "axes.labelsize": 9,
    "xtick.labelsize": 8, "ytick.labelsize": 8, "legend.fontsize": 8, "axes.edgecolor": MUTED,
    "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED, "text.color": INK,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "axes.grid.axis": "y",
    "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True, "figure.dpi": 150,
})

METRICS = ["processing_s", "wall_s", "startup_s", "throughput_rps", "cpu_avg_pct", "rss_avg_mb", "rss_peak_mb"]


def summarize(df):
    keys = ["experiment", "engine", "workload", "image_size", "parallelism", "shuffle"]
    g = df.groupby(keys, dropna=False)
    out = g[METRICS].agg(["mean", "std"])
    out.columns = [f"{m}_{s}" for m, s in out.columns]
    out["n"] = g.size()
    out["records_total"] = g["records_total"].first()
    out["agreement"] = g["agreement"].mean()
    return out.reset_index()


def save(fig, res, name):
    for ext in ("pdf", "png"):
        fig.savefig(os.path.join(res, f"{name}.{ext}"), bbox_inches="tight", dpi=300)
    plt.close(fig)


def bars(ax, groups, series, get, err, colors, labels, ylabel):
    """Grouped bars with error bars (one standard deviation) and a small gap between bars."""
    n = len(series)
    width = 0.8 / n
    for j, s in enumerate(series):
        xs = [i + (j - (n - 1) / 2) * width for i in range(len(groups))]
        ys = [get(g, s) for g in groups]
        es = [err(g, s) for g in groups]
        ax.bar(xs, ys, width * 0.92, yerr=es, color=colors[s], label=labels[s], capsize=2.5,
               error_kw={"elinewidth": 0.8, "ecolor": INK, "capthick": 0.8})
        for x, y in zip(xs, ys):
            if pd.notna(y):
                ax.annotate(f"{y:.1f}", (x, y), xytext=(0, 5), textcoords="offset points", ha="center",
                            va="bottom", fontsize=7, color=INK)
    ax.set_xticks(range(len(groups)))
    ax.set_ylabel(ylabel)
    ax.margins(y=0.12)
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=n)


def lines(ax, xs_by, series, colors, labels, xlabel, ylabel, logx=False):
    for s in series:
        xs, ys, es = xs_by[s]
        if not xs:
            continue
        ax.errorbar(xs, ys, yerr=es, color=colors[s], label=labels[s], marker="o", markersize=4.5,
                    linewidth=1.6, capsize=2.5, elinewidth=0.8)
    if logx:
        ax.set_xscale("log", base=2)
    ax.set_xticks(sorted({x for s in series for x in xs_by[s][0]}))
    ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.set_ylim(bottom=0)
    ax.margins(y=0.12)
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=len(series))


def pm(m, s, d=1):
    if pd.isna(m):
        return "--"
    return f"{m:.{d}f} $\\pm$ {0 if pd.isna(s) else s:.{d}f}"


def stream(res):
    """E5: latency per record kind vs input rate, one panel per layout; returns LaTeX tables."""
    path = os.path.join(res, "stream_runs.csv")
    if not os.path.exists(path):
        return []
    d = pd.read_csv(path)
    d = d[(d["status"] == "ok") & d["kind"].notna()]
    if d.empty:
        return []
    g = d.groupby(["engine", "layout", "rate_fps", "kind"])
    s = g[["lat_p50_ms", "lat_p95_ms", "lat_p99_ms", "completeness", "cpu_avg_pct", "rss_avg_mb"]].agg(["mean", "std"])
    s.columns = [f"{m}_{k}" for m, k in s.columns]
    s["n"] = g.size()
    s = s.reset_index()
    s.to_csv(os.path.join(res, "stream_summary.csv"), index=False)

    engines = [e for e in ("spark", "flink", "flink-lowlat", "python") if e in set(s.engine)]
    layouts = [l for l in ("separate", "rich") if l in set(s.layout)]
    fig, axes = plt.subplots(1, len(layouts), figsize=(3.5 * len(layouts), 2.6), sharey=True, squeeze=False)
    style = {"image": "-", "text": "--", "rich": "-"}
    for ax, lay in zip(axes[0], layouts):
        for e in engines:
            for kind in ("image", "text", "rich"):
                q = s[(s.engine == e) & (s.layout == lay) & (s.kind == kind)].sort_values("rate_fps")
                if q.empty:
                    continue
                lab = NAME[e] + ("" if kind == "rich" else f", {kind}")
                ax.errorbar(q.rate_fps, q.lat_p95_ms_mean, yerr=q.lat_p95_ms_std.fillna(0), color=COLOR[e],
                            linestyle=style[kind], marker="o" if kind != "text" else "s", markersize=4,
                            linewidth=1.5, capsize=2, elinewidth=0.7, label=lab)
        ax.set_xscale("log", base=2)
        ax.set_yscale("log")
        fmt = matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:g}")
        ax.yaxis.set_major_formatter(fmt)
        ax.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        xs = sorted(set(s.rate_fps))
        ax.set_xticks(xs)
        ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
        ax.set_xlabel("Input rate (frames/s)")
        ax.set_title("Image and text as separate records" if lay == "separate" else "One rich record per frame")
        ax.grid(True, axis="both", which="major")
    axes[0][0].set_ylabel("95th-percentile latency (ms)")
    h, l = axes[0][0].get_legend_handles_labels()
    fig.legend(h, l, frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=min(4, len(l)), fontsize=7)
    save(fig, res, "fig_e5_latency")

    rows = []
    for _, r in s.sort_values(["layout", "kind", "rate_fps", "engine"]).iterrows():
        rows.append(" & ".join([r.layout, r.kind, str(int(r.rate_fps)), NAME[r.engine],
                                pm(r.lat_p50_ms_mean, r.lat_p50_ms_std, 0), pm(r.lat_p95_ms_mean, r.lat_p95_ms_std, 0),
                                pm(r.lat_p99_ms_mean, r.lat_p99_ms_std, 0), f"{100 * r.completeness_mean:.1f}"]) + r" \\ \hline")
    return [r"""\begin{table}[htbp]
\caption{E5: Latency of each record kind through Kafka (milliseconds, mean $\pm$ standard deviation over %d runs)}\label{tab:e5}
\begin{tabularx}{\textwidth}{|L{1.4cm}|L{1.0cm}|L{1.2cm}|L{2.4cm}|Y|Y|Y|L{1.5cm}|} \hline
\textbf{Layout} & \textbf{Kind} & \textbf{Rate (frames/s)} & \textbf{Engine} & \textbf{p50} & \textbf{p95} & \textbf{p99} & \textbf{Received (\%%)} \\ \hline
%s
\end{tabularx}
\end{table}""" % (int(s["n"].min()), "\n".join(rows))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    a = ap.parse_args()
    if not os.path.exists(os.path.join(a.results, "runs.csv")):
        tex = stream(a.results)
        open(os.path.join(a.results, "tables.tex"), "w").write("\n\n".join(tex) + "\n")
        print("Wrote streaming summary, table and figure to", a.results)
        return
    df = pd.read_csv(os.path.join(a.results, "runs.csv"))
    failed = df[df["status"] != "ok"]
    if len(failed):
        print(f"note: {len(failed)} failed runs are excluded (see results/logs)")
    df = df[df["status"] == "ok"].copy()
    df["shuffle"] = df["shuffle"].fillna("")
    df["image_size"] = df["image_size"].astype(str)
    s = summarize(df)
    s.to_csv(os.path.join(a.results, "summary.csv"), index=False)
    tex = []

    def cell(exp, eng, col, **kw):
        q = s[(s.experiment == exp) & (s.engine == eng)]
        for k, v in kw.items():
            q = q[q[k].astype(str) == str(v)]
        return (q[col + "_mean"].iloc[0], q[col + "_std"].iloc[0]) if len(q) else (float("nan"), float("nan"))

    if (s.experiment == "E1").any():
        wls = ["text", "image", "mixed"]
        fig, ax = plt.subplots(figsize=(3.5, 2.4))
        bars(ax, wls, ["spark", "flink"], lambda g, e: cell("E1", e, "processing_s", workload=g)[0],
             lambda g, e: cell("E1", e, "processing_s", workload=g)[1], COLOR, NAME, "Processing time (s)")
        ax.set_xticklabels(["Text only", "Image only", "Mixed (join)"])
        save(fig, a.results, "fig_e1_decomposition")
        rows = []
        for w in wls:
            for e in ("spark", "flink"):
                r = [NAME[e], w]
                for col, d in (("processing_s", 2), ("wall_s", 2), ("throughput_rps", 0), ("cpu_avg_pct", 0), ("rss_avg_mb", 0)):
                    r.append(pm(*cell("E1", e, col, workload=w), d))
                rows.append(" & ".join(r) + r" \\ \hline")
        n = int(s[s.experiment == "E1"]["n"].min())
        tex.append(r"""\begin{table}[htbp]
\caption{E1: Processing time, end-to-end time, throughput, CPU, and memory per workload (mean $\pm$ standard deviation over %d runs)}\label{tab:e1}
\begin{tabularx}{\textwidth}{|L{1.3cm}|L{1.3cm}|Y|Y|Y|Y|Y|} \hline
\textbf{Engine} & \textbf{Workload} & \textbf{Processing time (s)} & \textbf{End-to-end time (s)} & \textbf{Throughput (records/s)} & \textbf{CPU (\%% of one core)} & \textbf{Memory, RSS (MB)} \\ \hline
%s
\end{tabularx}
\end{table}""" % (n, "\n".join(rows)))

    if (s.experiment == "E2").any():
        xs_by = {}
        for e in ("spark", "flink"):
            q = s[(s.experiment == "E2") & (s.engine == e)].copy()
            q["sz"] = q["image_size"].astype(int)
            q = q.sort_values("sz")
            xs_by[e] = (list(q["sz"]), list(q["throughput_rps_mean"]), list(q["throughput_rps_std"].fillna(0)))
        fig, ax = plt.subplots(figsize=(3.5, 2.4))
        lines(ax, xs_by, ["spark", "flink"], COLOR, NAME, "Image size (pixels per side)", "Throughput (images/s)", logx=True)
        save(fig, a.results, "fig_e2_payload")

    if (s.experiment == "E3").any():
        xs_by = {}
        for e in ("spark", "flink"):
            q = s[(s.experiment == "E3") & (s.engine == e)].sort_values("parallelism")
            xs_by[e] = (list(q["parallelism"]), list(q["processing_s_mean"]), list(q["processing_s_std"].fillna(0)))
        fig, ax = plt.subplots(figsize=(3.5, 2.4))
        lines(ax, xs_by, ["spark", "flink"], COLOR, NAME, "Parallelism", "Processing time (s)", logx=True)
        save(fig, a.results, "fig_e3_scalability")

    if (s.experiment == "E4").any():
        fig, ax = plt.subplots(figsize=(3.0, 2.4))
        modes = ["blocking", "pipelined"]
        q = s[s.experiment == "E4"]
        ys = [q[q["shuffle"] == m]["processing_s_mean"].iloc[0] for m in modes]
        es = [q[q["shuffle"] == m]["processing_s_std"].fillna(0).iloc[0] for m in modes]
        ax.bar(range(2), ys, 0.55, yerr=es, color=[COLOR[m] for m in modes], capsize=2.5,
               error_kw={"elinewidth": 0.8, "ecolor": INK})
        for i, y in enumerate(ys):
            ax.annotate(f"{y:.1f}", (i, y + es[i]), xytext=(0, 4), textcoords="offset points", ha="center", fontsize=7)
        ax.margins(y=0.12)
        ax.set_xticks(range(2))
        ax.set_xticklabels(["Blocking\nexchanges", "Pipelined\nexchanges"])
        ax.set_ylabel("Processing time (s)")
        save(fig, a.results, "fig_e4_exchange")

    tex += stream(a.results)
    open(os.path.join(a.results, "tables.tex"), "w").write("\n\n".join(tex) + "\n")
    pd.set_option("display.width", 200)
    cols = ["experiment", "engine", "workload", "image_size", "parallelism", "shuffle", "n",
            "processing_s_mean", "processing_s_std", "throughput_rps_mean", "cpu_avg_pct_mean", "rss_avg_mb_mean"]
    print(s[cols].round(2).to_string(index=False))
    print(f"\nWrote summary.csv, tables.tex and figures to {a.results}/")


if __name__ == "__main__":
    main()
