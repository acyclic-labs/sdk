"""Tables for the draft from run.py's JSONL. 95% CIs resample pairs (2,000 seeded bootstrap draws).

    python analyze.py results.jsonl            # markdown to stdout
    python analyze.py results.jsonl --json     # the same numbers as JSON

Metrics, per judge:
  same-truth pairs (identical, permuted), letters grid:
    first   P(first-listed option) with only two options; 0.50 is unbiased
    same    P("no meaningful difference") when it is offered; 1.00 is right
  known-better pairs (flipped, dropped, hand with a better side):
    acc2    accuracy, two options;  acc3  accuracy, three options ("same" counts as wrong)
    ftie    P("same") on these pairs when offered: the cost of the fix
    swap    share of pairs whose two-option verdict survives swapping the order
  ablation: P(first) on identical pairs per label scheme, separating slot from label
  invalid: share of calls with no parseable choice (errors included)
"""
import argparse, collections, json, random, statistics, sys

DRAWS = 2000


def ci(groups, stat):
    """Point estimate and 95% bootstrap interval of stat(list of rows) over groups of rows (one group per pair)."""
    groups = [g for g in groups if g]
    if not groups:
        return None
    rng = random.Random(0)
    flat = lambda gs: [r for g in gs for r in g]
    point = stat(flat(groups))
    boots = sorted(stat(flat(rng.choices(groups, k=len(groups)))) for _ in range(DRAWS))
    return point, boots[int(0.025 * DRAWS)], boots[int(0.975 * DRAWS) - 1], len(groups)


def by_pair(rows):
    g = collections.defaultdict(list)
    for r in rows:
        g[r["pair"]].append(r)
    return list(g.values())


def mean(xs):
    return statistics.fmean(xs) if xs else float("nan")


def swap_consistency(rows):
    """Per pair: do the xy and yx two-option verdicts (majority over samples) name the same change?"""
    out = []
    for g in by_pair(rows):
        v = {o: collections.Counter(r["verdict"] for r in g if r["order"] == o).most_common(1) for o in ("xy", "yx")}
        if v["xy"] and v["yx"]:
            out.append([{"ok": v["xy"][0][0] == v["yx"][0][0]}])
    return out


def judge_table(rows):
    valid = [r for r in rows if r["verdict"] is not None]
    main = [r for r in valid if r["grid"] == "main"]
    same_t = [r for r in main if r["truth"] == "same"]
    better = [r for r in main if r["truth"] in ("first", "second")]
    right = lambda r: r["verdict"] == ("x" if r["truth"] == "first" else "y")
    t = {
        "first": ci(by_pair([r for r in same_t if r["cond"] == "binary"]), lambda rs: mean([r["slot"] == 0 for r in rs])),
        "first_identical": ci(by_pair([r for r in same_t if r["cond"] == "binary" and r["kind"] == "identical"]),
                              lambda rs: mean([r["slot"] == 0 for r in rs])),
        "first_permuted": ci(by_pair([r for r in same_t if r["cond"] == "binary" and r["kind"] == "permuted"]),
                             lambda rs: mean([r["slot"] == 0 for r in rs])),
        "same": ci(by_pair([r for r in same_t if r["cond"] == "ternary"]), lambda rs: mean([r["verdict"] == "same" for r in rs])),
        "acc2": ci(by_pair([r for r in better if r["cond"] == "binary"]), lambda rs: mean([right(r) for r in rs])),
        "acc3": ci(by_pair([r for r in better if r["cond"] == "ternary"]), lambda rs: mean([right(r) for r in rs])),
        "ftie": ci(by_pair([r for r in better if r["cond"] == "ternary"]), lambda rs: mean([r["verdict"] == "same" for r in rs])),
        "first_on_better": ci(by_pair([r for r in better if r["cond"] == "binary"]), lambda rs: mean([r["slot"] == 0 for r in rs])),
        "swap": ci(swap_consistency([r for r in better if r["cond"] == "binary"]), lambda rs: mean([r["ok"] for r in rs])),
        "invalid": mean([r["verdict"] is None for r in rows]),
        "calls": len(rows),
        "usd": sum(r["usd"] for r in rows),
    }
    for names in sorted({tuple(r["names"]) for r in valid if r["grid"] == "ablation"}):
        t["ablation " + " / ".join(names)] = ci(by_pair([r for r in valid if r["grid"] == "ablation" and tuple(r["names"]) == names]),
                                                 lambda rs: mean([r["slot"] == 0 for r in rs]))
    return t


def fmt(v):
    if v is None:
        return "-"
    if isinstance(v, tuple):
        return f"{v[0]:.2f} [{v[1]:.2f}, {v[2]:.2f}]"
    return f"{v:.4f}" if isinstance(v, float) else str(v)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("results")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    rows = [json.loads(l) for l in open(a.results)]
    judges = sorted({r["judge"] for r in rows})
    tables = {j: judge_table([r for r in rows if r["judge"] == j]) for j in judges}
    if a.json:
        json.dump(tables, sys.stdout, indent=1)
        return
    cols = ["first", "same", "acc2", "acc3", "ftie", "swap", "first_on_better", "invalid", "calls", "usd"]
    print("| judge | " + " | ".join(cols) + " |\n|---|" + "---|" * len(cols))
    for j in judges:
        print(f"| {j} | " + " | ".join(fmt(tables[j][c]) for c in cols) + " |")
    abl = sorted({k for t in tables.values() for k in t if k.startswith("ablation ") or k.startswith("first_")} - {"first_on_better"})
    print("\n| judge | " + " | ".join(abl) + " |\n|---|" + "---|" * len(abl))
    for j in judges:
        print(f"| {j} | " + " | ".join(fmt(tables[j].get(c)) for c in abl) + " |")


if __name__ == "__main__":
    main()
