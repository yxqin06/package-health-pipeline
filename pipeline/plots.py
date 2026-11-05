# Task 6: three multi-dimensional plots saved as PNG to plots/
from pathlib import Path
import matplotlib
matplotlib.use("Agg")  # no window: works headless (Prefect worker, ssh)
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter

from pipeline.model import WEIGHTS

PLOTS = Path("plots")

# one fixed color per repo, used in every plot
REPO_COLORS = {
    "numpy/numpy":           "#2a78d6",  # blue
    "networkx/networkx":       "#eb6834",  # orange
    "statsmodels/statsmodels": "#1baf7a",  # aqua
}
INK, MUTED, GRID = "#1f1f1e", "#6b6a63", "#e4e3de"

plt.rcParams.update({
    "figure.facecolor": "white", "axes.facecolor": "white",
    "axes.edgecolor": MUTED, "axes.labelcolor": INK, "axes.titlecolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "text.color": INK,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False,
    "font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold",
})

def plain_log(axis):
    """Log axis with plain tick labels (5, 10, 100) instead of 10^1."""
    axis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))  # ticks at 1, 2, 5, 10, 20, 50...
    axis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    axis.set_minor_formatter(NullFormatter())

def color(repo):
    return REPO_COLORS.get(repo, "#7a7a7a")

def label(row):
    return f"#{row['rank']} {row['repo'].split('/')[1]} (score {row['score']:+.2f})"

def dimension_profile(ranking, path):
    """Small multiples: one panel per scored dimension, repos ordered healthiest -> least healthy"""
    ranking = ranking.sort_values("rank")
    dims = list(WEIGHTS) + ["score"]
    fig, axes = plt.subplots(1, len(dims), figsize=(16, 3.8), sharey=True)
    y = range(len(ranking))[::-1]  # rank 1 at the top
    for ax, dim in zip(axes, dims):
        ax.barh(list(y), ranking[dim], color=[color(r) for r in ranking["repo"]], height=0.6)
        ax.axvline(0, color=MUTED, linewidth=1)
        title = "Overall score" if dim == "score" else f"{dim.replace('_', ' ').title()}\n(weight {WEIGHTS[dim]:.2f})"
        ax.set_title(title)
        ax.set_xlabel("z-score (0 = average)")
        ax.grid(axis="y", visible=False)
        lim = max(1.3, ranking[dim].abs().max() * 1.15)
        ax.set_xlim(-lim, lim)
    axes[0].set_yticks(list(y), [label(r) for _, r in ranking.iterrows()])
    fig.suptitle("Health profile by dimension, repos ordered by final rank (higher = healthier)",
                 fontweight="bold", x=0.01, ha="left")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)

def monthly_trends(monthly, path):
    """Small multiples from mart_repo_monthly: one panel per metric, one line per repo"""
    panels = [
        ("prs_opened",                "PRs opened",                   "PRs / month"),
        ("merge_ratio",               "Merge ratio",                  "merged ÷ (merged + closed unmerged)"),
        ("median_first_review_hours", "Median time to first review",  "hours"),
        ("median_merge_hours",        "Median time to merge",         "hours"),
        ("commits",                   "Commits",                      "commits / month"),
        ("active_contributors",       "Active PR authors (non-bot)",  "authors / month"),
    ]
    fig, axes = plt.subplots(2, 3, figsize=(15, 8), sharex=True)
    for ax, (col, title, unit) in zip(axes.flat, panels):
        for repo in [r for r in REPO_COLORS if r in set(monthly["repo"])]:  # same legend order everywhere
            g = monthly[monthly["repo"] == repo].sort_values("month")
            full, last = g[~g["is_partial_month"]], g[g["is_partial_month"]]
            ax.plot(full["month"], full[col], color=color(repo), linewidth=2, label=repo)
            # partial (current) month drawn as a hollow marker so it isn't read as a real drop
            ax.plot(last["month"], last[col], marker="o", markersize=8, linestyle="none",
                    markerfacecolor="white", markeredgecolor=color(repo), markeredgewidth=2)
        if col in ("median_first_review_hours", "median_merge_hours"):
            ax.set_yscale("log")  # durations are right-skewed
            plain_log(ax.yaxis)
            unit += " (log scale)"
        ax.set_title(title)
        ax.set_ylabel(unit)
        ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 7]))
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
    for ax in axes[-1]:
        ax.set_xlabel("Month")
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", ncol=3, frameon=False)
    fig.suptitle("Monthly activity, January 2024 to run month (hollow dot = partial current month)",
                 fontweight="bold", x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(path, dpi=150)
    plt.close(fig)

def review_vs_merge(monthly, path):
    """Bubble chart, one dot per repo-month: x = review speed, y = merge ratio, size = contributors, color = repo."""
    d = monthly[~monthly["is_partial_month"]].dropna(subset=["median_first_review_hours", "merge_ratio"])
    fig, ax = plt.subplots(figsize=(9, 6.5))
    smax = max(d["active_contributors"].max(), 1)
    for repo in [r for r in REPO_COLORS if r in set(d["repo"])]:
        g = d[d["repo"] == repo]
        ax.scatter(g["median_first_review_hours"], g["merge_ratio"],
                   s=30 + 470 * g["active_contributors"] / smax,
                   color=color(repo), alpha=0.6, edgecolor="white", linewidth=1.5, label=repo)
    ax.set_xscale("log")
    plain_log(ax.xaxis)
    ax.set_xlabel("Median time to first review that month (hours, log scale)")
    ax.set_ylabel("Merge ratio that month (merged ÷ closed)")
    ax.set_title("Faster review vs. merge ratio, one dot per repo-month (dot size = active PR authors)",
                 loc="left")
    leg = ax.legend(frameon=False, loc="lower left")
    for h in leg.legend_handles:
        h.set_sizes([80])
    for n in sorted({round(smax * f) for f in (0.25, 0.5, 1.0)}):  # size key
        ax.scatter([], [], s=30 + 470 * n / smax, color=MUTED, alpha=0.4, label=f"{n} authors")
    handles, labels = ax.get_legend_handles_labels()
    ax.add_artist(leg)
    ax.legend(handles[len(leg.legend_handles):], labels[len(leg.legend_handles):],
              frameon=False, loc="lower right", title="Active PR authors", labelspacing=1.3)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)

def make_plots(con, ranking, log):
    PLOTS.mkdir(exist_ok=True)
    monthly = con.sql("SELECT * FROM mart_repo_monthly ORDER BY repo, month").df()
    for name, fn, data in [
        ("dimension_profile.png", dimension_profile, ranking),
        ("monthly_trends.png",    monthly_trends,    monthly),
        ("review_vs_merge.png",   review_vs_merge,   monthly),
    ]:
        fn(data, PLOTS / name)
        log.info(f"Saved {PLOTS / name}")
