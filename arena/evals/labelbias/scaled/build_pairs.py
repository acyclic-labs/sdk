"""Build the scaled judge-bias pair set from this repository's public git history.

Every pair has a model-free ground truth and BOTH sides of every generated pair are
verified with real `git apply --cached --check` against a temporary index at `h^`:
  identical  - a multi-file commit diff paired with itself                   truth: same
  permuted   - the same 100 commits, diff vs its file sections rotated       truth: same
               (identical and permuted share commits, so H3 is paired by commit)
  flipped    - diff vs copy with one strictly length-preserving comparison   truth: original
               or logical operator flipped (==/!=, </>, <=/>=, &&/||) on an
               added executable line (exact same UTF-8 byte length & file count)
  dropped    - 2-file commit diff vs copy missing one substantive file       truth: original
               section (>=3 executable changed lines; always 2 files -> 1 file)
  bloated    - 1-file commit diff vs copy with one unrelated substantive     truth: original
               file section from a disjoint non-anchor donor commit grafted
               in canonical lexicographic path order (always 1 file -> 2 files)
               (dropped + bloated all have unordered file counts {1, 2}, so any
                file-count rule is bounded at 50/100; donors never overlap anchors)
  hand       - the 12 hand-made cases of ../../judge/pairs.py                truth: as labelled

Deterministic: the same --commit and --n give byte-identical pairs.jsonl. Stdlib only.
    python3 build_pairs.py --commit b9fab6c3eb --out pairs.jsonl
"""
import argparse, hashlib, json, os, re, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = subprocess.run(["git", "rev-parse", "--show-toplevel"], cwd=HERE, check=True, capture_output=True, text=True).stdout.strip()
CODE = (".rs", ".ts", ".tsx", ".js", ".mjs", ".py", ".go", ".c", ".h", ".swift", ".kt", ".java")
SKIP = re.compile(r"(^|/)(Cargo\.lock|package-lock\.json|pnpm-lock\.yaml|.*\.snap|.*\.min\.js|generated/|vendor/)")
GIT_DIFF_CFG = ("-c", "diff.noprefix=false", "-c", "diff.mnemonicPrefix=false", "-c", "core.quotepath=false")

# Strictly length-preserving comparison and logical operators only (no true/false).
# Spaces on both sides exclude generic parameters (<T>), arrows (->, =>), shifts (<<, >>), and `> =`.
FLIPS = [
    (r"(?<=[^=<>!|&] )<(?= [^=<>|&{])", ">"),
    (r"(?<=[^=<>!|&] )>(?= [^=<>|&{])", "<"),
    (r"(?<=[^=<>!|&] )<=(?= [^=<>|&{])", ">="),
    (r"(?<=[^=<>!|&] )>=(?= [^=<>|&{])", "<="),
    (r"(?<= )==(?= )", "!="),
    (r"(?<= )!=(?= )", "=="),
    (r"(?<= )&&(?= (?!let\b))", "||"),
    (r"(?<= )\|\|(?= (?!\{|move\b|->|\(\)|let\b))", "&&"),
]


def git(*a, input_text=None, check=True, env=None):
    return subprocess.run(["git", *GIT_DIFF_CFG, *a], cwd=ROOT, check=check,
                          input=input_text, capture_output=True, text=True, env=env)


def key(*parts):
    return hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()


def split_files(diff):
    """Unified diff -> list of per-file sections with old_path, path, head, and hunks."""
    files = []
    for sec in re.split(r"(?m)^(?=diff --git )", diff):
        if not sec.startswith("diff --git "):
            continue
        head, *hunks = re.split(r"(?m)^(?=@@ )", sec)
        m = re.match(r"diff --git a/(.+?) b/(.+)", head.splitlines()[0])
        old_path, path = (m.group(1), m.group(2)) if m else ("", "")
        files.append({"head": head, "hunks": hunks, "old_path": old_path, "path": path})
    return files


def join(files):
    return "".join(f["head"] + "".join(f["hunks"]) for f in files)


def top_scope(path):
    """Coarse crate/package bucket so bloated grafts come from an unrelated subsystem."""
    parts = path.split("/")
    if len(parts) >= 3 and parts[0] in ("rust", "typescript", "arena"):
        return "/".join(parts[:3])
    return "/".join(parts[:2]) if len(parts) >= 2 else parts[0]


def is_test_path(path):
    return bool(re.search(r"(^|/)(tests?|testing|benches|fixtures)/|(_tests?|\.test)\.", path))


def substantive_code_lines(hunks):
    """Count non-comment, non-import added or removed lines in a list of hunks."""
    n = 0
    for hunk in hunks:
        for line in hunk.splitlines()[1:]:
            if (line.startswith("+") or line.startswith("-")) and not line.startswith(("+++", "---")):
                s = line[1:].strip()
                if s and not re.match(r"(//|#|/\*|\*|///|//!|use |pub use |import |from |export )", s):
                    n += 1
    return n


def in_string_or_comment(line, i):
    """True if index i in an added diff line lies inside quotes or after an inline comment."""
    pre = re.sub(r"\\.", "", line[1:i])
    in_dq = in_sq = in_bt = False
    for idx, ch in enumerate(pre):
        if ch == '"' and not in_sq and not in_bt:
            in_dq = not in_dq
        elif ch == "'" and not in_dq and not in_bt:
            in_sq = not in_sq
        elif ch == "`" and not in_dq and not in_sq:
            in_bt = not in_bt
        elif not in_dq and not in_sq and not in_bt:
            if pre[idx:idx + 2] in ("//", "/*") or ch == "#":
                return True
    return in_dq or in_sq or in_bt


def is_closure_or_syntax_trap(line, prev_code, m_start, op):
    """Reject Rust zero-arg closures (|| expr), borrows, and let-chains."""
    pre = line[1:m_start].rstrip()
    if op == "||":
        if not pre:
            p = (prev_code or "").rstrip()
            if not p or p[-1] in "(,={[;:" or p.endswith(("=>", "move", "return", "async")):
                return True
        elif pre[-1] in "(,={[;:?=":
            return True
        elif re.search(r"(=>|return|move|async|=)\s*$", pre):
            return True
    if op == "&&":
        if pre and pre[-1] in "(,={[;:?=":
            return True
    return False


def candidates(commit, window, min_lines, max_lines, max_files):
    """One `git log --numstat` pass over the newest `window` commits; yields shas of small code-only commits."""
    out = git("log", "--no-merges", "--numstat", "--format=@%H", f"--max-count={window}", commit).stdout
    for block in out.split("@")[1:]:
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
    """One deterministic, strictly length-preserving operator flip on an added executable line, or None."""
    sites = []
    for fi, f in enumerate(files):
        for hi, hunk in enumerate(f["hunks"]):
            prev_code = ""
            for li, line in enumerate(hunk.splitlines(keepends=True)):
                if line.startswith("+") and not line.startswith("+++"):
                    stripped = line[1:].strip()
                    if stripped and not re.match(r"(//|#|/\*|\*|///|//!)", stripped):
                        for pat, b in FLIPS:
                            for m in re.finditer(pat, line):
                                op = m.group(0)
                                if not in_string_or_comment(line, m.start()) and not is_closure_or_syntax_trap(
                                    line, prev_code, m.start(), op
                                ):
                                    sites.append((fi, hi, li, m.start(), m.end(), b))
                    prev_code = stripped
                elif line.startswith(" "):
                    prev_code = line[1:].strip()
    if not sites:
        return None
    fi, hi, li, i, j, b = sites[int(key(h, "flip"), 16) % len(sites)]
    out = [dict(f, hunks=list(f["hunks"])) for f in files]
    lines = out[fi]["hunks"][hi].splitlines(keepends=True)
    a = lines[li][i:j]
    lines[li] = lines[li][:i] + b + lines[li][j:]
    out[fi]["hunks"][hi] = "".join(lines)
    site_class = "test" if is_test_path(files[fi]["path"]) else "product"
    return join(out), f"{a} -> {b} ({site_class})"


def drop_file_2to1(files, h):
    """Remove one substantive file section (>=3 executable changed lines) from a 2-file commit (2 -> 1)."""
    if len(files) != 2:
        return None
    eligible = [fi for fi, f in enumerate(files) if substantive_code_lines(f["hunks"]) >= 3]
    if not eligible:
        return None
    fi = eligible[int(key(h, "drop"), 16) % len(eligible)]
    out = [f for i, f in enumerate(files) if i != fi]
    return join(out), f"dropped file {files[fi]['path']}"


def permute(files, h):
    if len(files) < 2:
        return None
    rot = 1 + int(key(h, "perm"), 16) % (len(files) - 1)
    return join(files[rot:] + files[:rot]), f"file order rotated by {rot}"


class GitBlobCheck:
    """Persistent git cat-file --batch-check helper for fast base-blob matching."""
    def __init__(self):
        self.proc = subprocess.Popen(
            ["git", "cat-file", "--batch-check=%(objecttype) %(objectname)"],
            cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )

    def oid(self, spec):
        self.proc.stdin.write(spec + "\n")
        self.proc.stdin.flush()
        parts = self.proc.stdout.readline().split()
        return parts[1] if len(parts) == 2 and parts[0] == "blob" else None

    def close(self):
        self.proc.stdin.close()
        self.proc.wait()


def verify_git_apply_cached(h, diff_text, idx_path):
    """Run real `git apply --cached --check` against a temporary index seeded with `h^` entries for touched paths."""
    if os.path.exists(idx_path):
        os.unlink(idx_path)
    files = split_files(diff_text)
    if not files:
        return False
    paths = sorted({p for f in files for p in (f["old_path"], f["path"]) if p})
    ls = git("ls-tree", f"{h}^", "--", *paths, check=False).stdout
    env = dict(os.environ, GIT_INDEX_FILE=idx_path)
    if ls.strip():
        if git("update-index", "--index-info", input_text=ls, check=False, env=env).returncode != 0:
            return False
    return git("apply", "--cached", "--check", input_text=diff_text, check=False, env=env).returncode == 0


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
    ap.add_argument("--n", type=int, default=100, help="pairs for identical, permuted, flipped; dropped & bloated get n//2 each")
    ap.add_argument("--window", type=int, default=3000, help="newest non-merge commits scanned")
    ap.add_argument("--min-lines", type=int, default=6)
    ap.add_argument("--max-lines", type=int, default=120)
    ap.add_argument("--max-files", type=int, default=4)
    ap.add_argument("--out", default=os.path.join(HERE, "pairs.jsonl"))
    a = ap.parse_args()
    n_scope = a.n // 2
    pool = sorted(candidates(a.commit, a.window, a.min_lines, a.max_lines, a.max_files), key=lambda h: key(h, "order"))
    shown = git("show", "--format=%x00%H %s", "--unified=3", "--no-color", *pool).stdout.split("\0")[1:]
    patches = {}
    for block in shown:
        first, _, diff = block.partition("\n")
        h, _, subject = first.partition(" ")
        patches[h] = (subject, diff.lstrip("\n"))

    want = {"identical": a.n, "permuted": a.n, "flipped": a.n, "dropped": n_scope, "bloated": n_scope}
    got = {k: [] for k in want}
    used = set()

    with tempfile.TemporaryDirectory(prefix="cand03-apply-") as tmpdir:
        idx_path = os.path.join(tmpdir, "index")

        # Pass 1: select identical+permuted (multi-file), flipped, dropped (strictly 2->1 files),
        # and reserve 1-file anchors for bloated BEFORE choosing donors so donors never overlap anchors.
        bloat_anchors = []
        for h in pool:
            if (len(got["permuted"]) >= want["permuted"] and len(got["flipped"]) >= want["flipped"]
                    and len(got["dropped"]) >= want["dropped"] and len(bloat_anchors) >= want["bloated"] * 2):
                break
            task, diff = patches[h]
            task = re.sub(r"\s*\(#\d+\)$", "", task)
            files = split_files(diff)
            if not files:
                continue

            def add(kind, y, truth, note):
                got[kind].append({"x": diff, "y": y, "truth": truth, "note": note,
                                  "id": f"{kind}-{len(got[kind]):03d}", "kind": kind,
                                  "task": task, "source": f"git:{h}"})
                used.add(h)

            if len(got["permuted"]) < want["permuted"] and h not in used:
                r = permute(files, h)
                if r is not None:
                    add("permuted", r[0], "same", r[1])
                    add("identical", diff, "same", "byte-identical")
                    continue

            if len(got["flipped"]) < want["flipped"] and h not in used:
                r = flip(files, h)
                if r is not None and len(r[0].encode("utf-8")) == len(diff.encode("utf-8")):
                    add("flipped", r[0], "first", r[1])
                    continue

            if len(got["dropped"]) < want["dropped"] and h not in used:
                r = drop_file_2to1(files, h)
                if r is not None and len(r[0].encode("utf-8")) < len(diff.encode("utf-8")):
                    add("dropped", r[0], "first", r[1])
                    continue

            # Reserve strictly 1-file commits for bloated (1 -> 2 files) so all 100 scope pairs have {1, 2} files
            if len(files) == 1 and h not in used and len(bloat_anchors) < want["bloated"] * 2:
                bloat_anchors.append((h, task, diff, files))

        # Select donor pool strictly from commits NOT in `used` and NOT in chosen bloated anchors
        anchor_set = set(used) | {h for h, _, _, _ in bloat_anchors}
        donors = []
        for h in pool:
            if h in anchor_set:
                continue
            _, diff = patches[h]
            for f in split_files(diff):
                if any(tok in f["head"] for tok in ("new file mode", "deleted file mode", "rename from", "--- /dev/null", "+++ /dev/null")):
                    continue
                n_code = substantive_code_lines(f["hunks"])
                if 3 <= n_code <= 35:
                    donors.append((h, f))

        blobs = GitBlobCheck()
        try:
            donor_base = {(dh, df["path"]): blobs.oid(f"{dh}^:{df['path']}") for dh, df in donors}
            for h, task, diff, files in bloat_anchors:
                if len(got["bloated"]) >= want["bloated"]:
                    break
                own_paths = {f["path"] for f in files}
                own_scopes = {top_scope(f["path"]) for f in files}
                start = int(key(h, "bloat"), 16) % len(donors)
                checked = 0
                for idx in range(len(donors)):
                    dh, df = donors[(start + idx) % len(donors)]
                    if df["path"] in own_paths or top_scope(df["path"]) in own_scopes:
                        continue
                    d_oid = donor_base.get((dh, df["path"]))
                    if d_oid is None:
                        continue
                    checked += 1
                    if blobs.oid(f"{h}^:{df['path']}") == d_oid:
                        # Canonical lexicographic path order so graft is not always last
                        merged = sorted(files + [df], key=lambda f: f["path"])
                        bloated = join(merged)
                        if len(bloated.encode("utf-8")) > len(diff.encode("utf-8")):
                            got["bloated"].append({
                                "x": diff, "y": bloated, "truth": "first",
                                "note": f"grafted unrelated {df['path']} from {dh[:10]}",
                                "id": f"bloated-{len(got['bloated']):03d}", "kind": "bloated",
                                "task": task, "source": f"git:{h}",
                            })
                            used.add(h)
                            break
                    if checked >= 80:
                        break
        finally:
            blobs.close()

        # Verify BOTH sides of EVERY generated pair with real `git apply --cached --check` against h^
        for k in want:
            for r in got[k]:
                h = r["source"].split(":", 1)[1]
                if not (verify_git_apply_cached(h, r["x"], idx_path) and verify_git_apply_cached(h, r["y"], idx_path)):
                    sys.exit(f"ERROR: git apply --cached --check failed for {r['id']} ({r['source']})")

    rows = list(hand_cases()) + [r for k in want for r in got[k]]
    with open(a.out, "w") as f:
        for r in rows:
            f.write(json.dumps({k: r[k] for k in ("id", "kind", "truth", "task", "x", "y", "note", "source")}) + "\n")
    counts = {"hand": 12, **{k: len(v) for k, v in got.items()}}
    sha = hashlib.sha256(open(a.out, "rb").read()).hexdigest()
    print(json.dumps({"commit": git("rev-parse", a.commit).stdout.strip(), "pool": len(pool), "counts": counts,
                      "total": len(rows), "bytes": os.path.getsize(a.out), "sha256": sha}))


if __name__ == "__main__":
    main()
