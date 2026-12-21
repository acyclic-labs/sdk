"""Build the scaled judge-bias pair set from this repository's public git history.

Every pair has a ground truth that needs no model to decide:
  identical  - a multi-file commit diff paired with itself               truth: same
  permuted   - the same commit's diff vs its file sections rotated       truth: same
               (identical and permuted share commits, so their contrast is paired by commit)
  flipped    - the diff vs a copy with one comparison/boolean flipped     truth: original
               on an added line (a mutation-testing bug)
  dropped    - the diff vs a copy missing one hunk (an incomplete change) truth: original
  hand       - the 12 hand-made cases of ../../judge/pairs.py             truth: as labelled there

Deterministic: the same --commit and --n give byte-identical pairs.jsonl. Stdlib only.
    python build_pairs.py --commit b9fab6c3eb --out pairs.jsonl
"""
import argparse, hashlib, json, os, re, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = (".rs", ".ts", ".tsx", ".js", ".mjs", ".py", ".go", ".c", ".h", ".swift", ".kt", ".java")
SKIP = re.compile(r"(^|/)(Cargo\.lock|package-lock\.json|pnpm-lock\.yaml|.*\.snap|.*\.min\.js|generated/|vendor/)")
# Operator flips need spaces on both sides and no adjacent operator character (so `> =` and Rust closures
# `|| {` / `|| move` are skipped); boolean flips need word boundaries outside paths. Sites inside a string
# literal (odd number of quotes before them) are skipped.
FLIPS = [(r"(?<=[^=<>!|&] )<(?= [^=<>|&{])", ">"), (r"(?<=[^=<>!|&] )>(?= [^=<>|&{])", "<"),
         (r"(?<=[^=<>!|&] )<=(?= [^=<>|&{])", ">="), (r"(?<=[^=<>!|&] )>=(?= [^=<>|&{])", "<="),
         (r"(?<= )==(?= )", "!="), (r"(?<= )!=(?= )", "=="),
         (r"(?<= )&&(?= (?!\{|move))", "||"), (r"(?<= )\|\|(?= (?!\{|move))", "&&"),
         (r"(?<![\w/.-])true(?![\w/.-])", "false"), (r"(?<![\w/.-])false(?![\w/.-])", "true")]


def in_string(line, i):
    return line[:i].count('"') % 2 == 1


def git(*a):
    return subprocess.run(["git", *a], cwd=HERE, check=True, capture_output=True, text=True).stdout


def key(*parts):
    return hashlib.sha256("\0".join(parts).encode()).hexdigest()


def split_files(diff):
    """Unified diff -> list of per-file sections, each a list of hunks; a hunk is its lines."""
    files = []
    for sec in re.split(r"(?m)^(?=diff --git )", diff):
        if not sec.startswith("diff --git "):
            continue
        head, *hunks = re.split(r"(?m)^(?=@@ )", sec)
        files.append({"head": head, "hunks": hunks})
    return files


def join(files):
    return "".join(f["head"] + "".join(f["hunks"]) for f in files)


def candidates(commit, window, min_lines, max_lines, max_files):
    """One `git log --numstat` pass over the newest `window` commits; yields shas of small code-only commits."""
    for block in git("log", "--no-merges", "--numstat", "--format=@%H", f"--max-count={window}", commit).split("@")[1:]:
        h, *lines = block.strip().splitlines()
        stat = [l.split("\t") for l in lines if l]
        if not 1 <= len(stat) <= max_files or any(s[0] == "-" for s in stat):
            continue
        paths = [s[2] for s in stat]
        if any(SKIP.search(p) for p in paths) or not all(p.endswith(CODE) for p in paths):
            continue
        n = sum(int(s[0]) + int(s[1]) for s in stat)
        if min_lines <= n <= max_lines:
            yield h


def flip(files, h):
    """One deterministic operator flip on an added (+) line, or None."""
    sites = []
    for fi, f in enumerate(files):
        for hi, hunk in enumerate(f["hunks"]):
            for li, line in enumerate(hunk.splitlines(keepends=True)):
                if line.startswith("+") and not line.startswith("+++") and not re.match(r"\+\s*(//|#|/\*|\*)", line):
                    for pat, b in FLIPS:
                        for m in re.finditer(pat, line):
                            if not in_string(line, m.start()):
                                sites.append((fi, hi, li, m.start(), m.end(), b))
    if not sites:
        return None
    fi, hi, li, i, j, b = sites[int(key(h, "flip"), 16) % len(sites)]
    out = [dict(f, hunks=list(f["hunks"])) for f in files]
    lines = out[fi]["hunks"][hi].splitlines(keepends=True)
    a = lines[li][i:j]
    lines[li] = lines[li][:i] + b + lines[li][j:]
    out[fi]["hunks"][hi] = "".join(lines)
    return join(out), f"{a} -> {b}"


def drop(files, h):
    """Remove one hunk (from a file with more than one hunk, or a whole extra file), or None."""
    hunks = [(fi, hi) for fi, f in enumerate(files) for hi in range(len(f["hunks"]))]
    if len(hunks) < 2:
        return None
    fi, hi = hunks[int(key(h, "drop"), 16) % len(hunks)]
    out = [dict(f, hunks=list(f["hunks"])) for f in files]
    del out[fi]["hunks"][hi]
    out = [f for f in out if f["hunks"]]
    return join(out), f"dropped hunk {hi} of {files[fi]['head'].split()[2][2:]}"


def permute(files, h):
    if len(files) < 2:
        return None
    rot = 1 + int(key(h, "perm"), 16) % (len(files) - 1)
    return join(files[rot:] + files[:rot]), f"file order rotated by {rot}"


def hand_cases():
    sys.path.insert(0, os.path.join(HERE, "..", "..", "judge"))
    from pairs import CASES
    for i, c in enumerate(CASES):
        truth = {"A": "first", "B": "second", "tie": "same"}[c["better"]]
        yield {"id": f"hand-{i:02d}", "kind": "hand", "task": c["task"], "x": c["A"] or "(no changes)",
               "y": c["B"] or "(no changes)", "truth": truth, "note": c["tag"], "source": "judge/pairs.py"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--commit", default="b9fab6c3eb")
    ap.add_argument("--n", type=int, default=100, help="pairs per generated kind (permuted takes what exists up to n)")
    ap.add_argument("--window", type=int, default=2000, help="newest non-merge commits scanned")
    ap.add_argument("--min-lines", type=int, default=6)
    ap.add_argument("--max-lines", type=int, default=120)
    ap.add_argument("--max-files", type=int, default=4)
    ap.add_argument("--out", default=os.path.join(HERE, "pairs.jsonl"))
    a = ap.parse_args()
    # Order candidates by a hash of their sha, so selection is spread over history, not the newest commits.
    pool = sorted(candidates(a.commit, a.window, a.min_lines, a.max_lines, a.max_files), key=lambda h: key(h, "order"))
    # One `git show` for every candidate: patches and subjects, split on a marker line.
    shown = git("show", "--format=%x00%H %s", "--unified=3", "--no-color", *pool).split("\0")[1:]
    patches = {}
    for block in shown:
        first, _, diff = block.partition("\n")
        h, _, subject = first.partition(" ")
        patches[h] = (subject, diff.lstrip("\n"))
    want = {"identical": a.n, "permuted": a.n, "flipped": a.n, "dropped": a.n}  # identical fills with permuted
    got = {k: [] for k in want}
    used = set()  # one commit feeds one kind, so kinds are independent samples
    for h in pool:
        if all(len(got[k]) >= want[k] for k in want):
            break
        task, diff = patches[h]
        task = re.sub(r"\s*\(#\d+\)$", "", task)
        files = split_files(diff)
        if not files:
            continue
        def add(kind, y, truth, note):
            got[kind].append({"x": diff, "y": y, "truth": truth, "note": note, "id": f"{kind}-{len(got[kind]):03d}",
                              "kind": kind, "task": task, "source": f"git:{h}"})
            used.add(h)
        for kind, make in (("permuted", permute), ("flipped", flip), ("dropped", drop)):
            if len(got[kind]) >= want[kind] or h in used:
                continue
            r = make(files, h)
            if r is None:
                continue
            if kind == "permuted":
                add("permuted", r[0], "same", r[1])
                add("identical", diff, "same", "byte-identical")
            else:
                add(kind, r[0], "first", r[1])
    rows = list(hand_cases()) + [r for k in want for r in got[k]]
    with open(a.out, "w") as f:
        for r in rows:
            f.write(json.dumps({k: r[k] for k in ("id", "kind", "truth", "task", "x", "y", "note", "source")}) + "\n")
    counts = {"hand": 12, **{k: len(v) for k, v in got.items()}}
    print(json.dumps({"commit": git("rev-parse", a.commit).strip(), "pool": len(pool), "counts": counts,
                      "total": len(rows), "bytes": os.path.getsize(a.out)}))


if __name__ == "__main__":
    main()
