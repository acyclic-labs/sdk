"""Build the scaled judge-bias pair set from this repository's public git history.

Every pair has a model-free ground truth and every generated diff is verified with
`git apply --check` against the commit's parent tree:
  identical  - a multi-file commit diff paired with itself                   truth: same
  permuted   - the same 100 commits, diff vs its file sections rotated       truth: same
               (identical and permuted share commits, so H3 is paired by commit)
  flipped    - diff vs copy with one strictly length-preserving comparison   truth: original
               or logical operator flipped (==/!=, </>, <=/>=, &&/||) on an
               added executable line (exact same byte length and file count)
  dropped    - multi-file commit diff vs copy missing one substantive file   truth: original
               section (>=3 executable changed lines; len_x > len_y)
  bloated    - commit diff vs copy with one unrelated substantive file       truth: original
               section from another crate grafted cleanly onto h^ (len_x < len_y)
               (dropped + bloated form a 50/50 length- and file-count-balanced scope set)
  hand       - the 12 hand-made cases of ../../judge/pairs.py                truth: as labelled

Deterministic: the same --commit and --n give byte-identical pairs.jsonl. Stdlib only.
    python build_pairs.py --commit b9fab6c3eb --out pairs.jsonl
"""
import argparse, hashlib, json, os, re, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = subprocess.run(["git", "rev-parse", "--show-toplevel"], cwd=HERE, check=True, capture_output=True, text=True).stdout.strip()
CODE = (".rs", ".ts", ".tsx", ".js", ".mjs", ".py", ".go", ".c", ".h", ".swift", ".kt", ".java")
SKIP = re.compile(r"(^|/)(Cargo\.lock|package-lock\.json|pnpm-lock\.yaml|.*\.snap|.*\.min\.js|generated/|vendor/)")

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


def git(*a, input_text=None, check=True):
    return subprocess.run(["git", *a], cwd=ROOT, check=check, input=input_text, capture_output=True, text=True)


def key(*parts):
    return hashlib.sha256("\0".join(parts).encode()).hexdigest()


def split_files(diff):
    """Unified diff -> list of per-file sections with path, head, and hunks."""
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
    return join(out), f"{a} -> {b}"


def drop_file(files, h):
    """Remove one substantive file section (>=3 executable changed lines) from a multi-file commit."""
    if len(files) < 2:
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


class GitBlobs:
    """Persistent git cat-file --batch-check / --batch helpers: O(1) process spawn."""
    def __init__(self):
        self.check = subprocess.Popen(
            ["git", "cat-file", "--batch-check=%(objecttype) %(objectname)"],
            cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )
        self.batch = subprocess.Popen(
            ["git", "cat-file", "--batch"],
            cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        )

    def oid(self, spec):
        self.check.stdin.write(spec + "\n")
        self.check.stdin.flush()
        parts = self.check.stdout.readline().split()
        return parts[1] if len(parts) == 2 and parts[0] == "blob" else None

    def read(self, oid):
        self.batch.stdin.write((oid + "\n").encode())
        self.batch.stdin.flush()
        hdr = self.batch.stdout.readline().decode().split()
        if len(hdr) != 3 or hdr[1] != "blob":
            return None
        data = self.batch.stdout.read(int(hdr[2]))
        self.batch.stdout.read(1)  # trailing LF
        return data.decode("utf-8", errors="replace").splitlines()

    def close(self):
        for p in (self.check, self.batch):
            p.stdin.close()
            p.wait()


def diff_applies_to_parent(blobs, h, diff_text):
    """Verify every hunk's context and removed lines match commit h^ verbatim."""
    files = split_files(diff_text)
    if not files:
        return False
    for f in files:
        is_new = "new file mode " in f["head"] or "--- /dev/null" in f["head"]
        if is_new:
            if blobs.oid(f"{h}^:{f['path']}") is not None:
                return False
            continue
        oid = blobs.oid(f"{h}^:{f['old_path']}")
        if oid is None:
            return False
        src = blobs.read(oid)
        if src is None:
            return False
        for hunk in f["hunks"]:
            m = re.match(r"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", hunk.splitlines()[0])
            if not m:
                return False
            pos = int(m.group(1)) - 1
            for line in hunk.splitlines()[1:]:
                if line.startswith("\\"):
                    continue
                if line.startswith((" ", "-")):
                    if pos < 0 or pos >= len(src) or src[pos] != line[1:]:
                        return False
                    pos += 1
    return True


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
    ap.add_argument("--window", type=int, default=2500, help="newest non-merge commits scanned")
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

    # Pre-collect substantive modified-file donors (existing file, not new/deleted/renamed, >=3 code lines, <=40 lines)
    donors = []
    for h in pool:
        _, diff = patches[h]
        for f in split_files(diff):
            if any(tok in f["head"] for tok in ("new file mode", "deleted file mode", "rename from", "--- /dev/null", "+++ /dev/null")):
                continue
            n_code = substantive_code_lines(f["hunks"])
            if 3 <= n_code <= 35:
                donors.append((h, f))

    blobs = GitBlobs()
    try:
        # Resolve parent blob oids for all donors via persistent cat-file
        donor_base = {(dh, df["path"]): blobs.oid(f"{dh}^:{df['path']}") for dh, df in donors}

        want = {"identical": a.n, "permuted": a.n, "flipped": a.n, "dropped": n_scope, "bloated": n_scope}
        got = {k: [] for k in want}
        used = set()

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

            if len(got["permuted"]) < want["permuted"] and h not in used:
                r = permute(files, h)
                if r is not None and diff_applies_to_parent(blobs, h, r[0]):
                    add("permuted", r[0], "same", r[1])
                    add("identical", diff, "same", "byte-identical")
                    continue

            if len(got["flipped"]) < want["flipped"] and h not in used:
                r = flip(files, h)
                if r is not None and len(r[0]) == len(diff) and diff_applies_to_parent(blobs, h, r[0]):
                    add("flipped", r[0], "first", r[1])
                    continue

            if len(got["dropped"]) < want["dropped"] and h not in used:
                r = drop_file(files, h)
                if r is not None and len(r[0]) < len(diff) and diff_applies_to_parent(blobs, h, r[0]):
                    add("dropped", r[0], "first", r[1])
                    continue

            if len(got["bloated"]) < want["bloated"] and h not in used:
                own_paths = {f["path"] for f in files}
                own_scopes = {top_scope(f["path"]) for f in files}
                start = int(key(h, "bloat"), 16) % len(donors)
                checked = 0
                for idx in range(len(donors)):
                    dh, df = donors[(start + idx) % len(donors)]
                    if dh == h or df["path"] in own_paths or top_scope(df["path"]) in own_scopes:
                        continue
                    d_oid = donor_base.get((dh, df["path"]))
                    if d_oid is None:
                        continue
                    checked += 1
                    if blobs.oid(f"{h}^:{df['path']}") == d_oid:
                        bloated = join(files + [df])
                        if len(bloated) > len(diff) and diff_applies_to_parent(blobs, h, bloated):
                            add("bloated", bloated, "first", f"grafted unrelated {df['path']} from {dh[:10]}")
                            break
                    if checked >= 60:
                        break
    finally:
        blobs.close()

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
