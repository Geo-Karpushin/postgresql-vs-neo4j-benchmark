import json
from statistics import median

import matplotlib.pyplot as plt
from matplotlib.ticker import FixedLocator, StrMethodFormatter


QUERY = "mutual_reachable_3hop"
TIMEOUT = 180


def load_attempts(root, profiles, engines):
    inputs = json.loads((root / "pairs.json").read_text(encoding="utf-8"))
    expected = inputs["pairs"][inputs["warmup"]:]
    attempts = {}
    for profile in profiles:
        result = json.loads((root / f"{profile}.json").read_text(encoding="utf-8"))
        assert result["metadata"]["seed"] == inputs["seed"]
        attempts[profile] = {}
        for engine in engines:
            rows = [row for row in result[engine][QUERY]["attempts"] if not row["warmup"]]
            assert [row["pair"] for row in rows] == expected
            assert all(row["status"] in {"completed", "timeout"} for row in rows)
            attempts[profile][engine] = rows
    return attempts


def plot_paired_remeasure(root, profiles, colors):
    engines = {"postgres": ("PostgreSQL", colors["avg_pg"]), "neo4j": ("Neo4j", colors["avg_neo"])}
    data = load_attempts(root, profiles, engines)
    offsets = (-0.08, -0.04, 0, 0.04, 0.08)
    fig, (latency, ratio) = plt.subplots(
        1, 2, figsize=(11, 4.5), gridspec_kw={"width_ratios": (1.45, 1)}, layout="constrained"
    )
    latency.axhline(TIMEOUT, color="#7E8792", linestyle="--", linewidth=0.9)
    for profile_index, profile in enumerate(profiles):
        for engine_index, (engine, (_, color)) in enumerate(engines.items()):
            center = profile_index + (-0.18 if engine_index == 0 else 0.18)
            rows = data[profile][engine]
            times = [row["seconds"] for row in rows if row["status"] == "completed"]
            for offset, row in zip(offsets, rows):
                timeout = row["status"] == "timeout"
                latency.scatter(center + offset, TIMEOUT if timeout else row["seconds"],
                                color=color, marker="^" if timeout else "o", s=29, zorder=3)
            if times:
                latency.hlines(median(times), center - 0.115, center + 0.115,
                               color=color, linewidth=2.2, zorder=4)
    for label, color in engines.values():
        latency.scatter([], [], color=color, label=label, s=30)
    latency.scatter([], [], color="#555E69", marker="^", label="Timeout at 180 s", s=30)
    latency.plot([], [], color="#555E69", linewidth=2.2, label="Median")
    latency.legend(loc="lower left", frameon=False, ncol=2, fontsize=8.5)
    latency.set(xticks=range(len(profiles)), xticklabels=profiles, xlim=(-0.47, 2.47),
                ylabel="Latency (s, log scale)", yscale="log", ylim=(4.5, 245))
    latency.yaxis.set_major_locator(FixedLocator([5, 10, 20, 40, 80, 180]))
    latency.yaxis.set_major_formatter(StrMethodFormatter("{x:g}"))
    latency.minorticks_off()

    rich = data["rich"]
    ratios = [pg["seconds"] / neo["seconds"] for pg, neo in zip(rich["postgres"], rich["neo4j"])]
    pair_numbers = range(1, len(ratios) + 1)
    ratio.axhline(median(ratios), color=colors["avg_neo"], linewidth=1.6)
    ratio.scatter(pair_numbers, ratios, color=colors["avg_neo"], edgecolor="white", s=60, zorder=3)
    ratio.set(xlabel="Measured pair", ylabel="PostgreSQL time / Neo4j time",
              xticks=list(pair_numbers), xlim=(0.62, 5.38), ylim=(2, 3.7))

    for ax in (latency, ratio):
        ax.grid(axis="y", color="#E2E7ED", linewidth=0.8)
        ax.set_axisbelow(True)
        ax.spines[["right", "top"]].set_visible(False)
    for extension in ("png", "svg"):
        fig.savefig(root / f"{QUERY}.{extension}", dpi=220)
    plt.close(fig)
