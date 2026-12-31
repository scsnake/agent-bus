"""Advisory file reservations (locks) with exact glob overlap detection.

Workers reserve repo-relative file globs with a TTL in `bus.db` (`file_locks` table) so parallel
Claude Code, Codex CLI, and `agy` sessions can detect overlapping edits early. Reservations are
advisory by default (returning `conflicts` and a `warning`, or raising `BusError` when `strict=True`),
and auto-release when their linked task enters a final state or their TTL expires in `sweep`.
"""
from __future__ import annotations

import functools
import os
import re
from pathlib import Path

from .store import BusError

MAX_PATTERN_CHARS = 256
MAX_PATTERNS_PER_CALL = 32
MAX_SEGMENTS = 32
_GLOB_META_RE = re.compile(r"[*?[]")
# Candidate repo-relative path tokens inside task titles/bodies (e.g. `agent_bus/ops.py`, `src/foo.ts`).
_CANDIDATE_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])"
    r"(?:[A-Za-z0-9_.-]+/[A-Za-z0-9_./*?\[\]-]+|[A-Za-z0-9_*-]+\.[A-Za-z0-9]{1,8})"
    r"(?![A-Za-z0-9_/-])"
)


def _norm_host_path(p: str | Path) -> str:
    raw = os.path.expanduser(str(p).strip())
    if not raw or any(ord(c) < 32 for c in raw):
        raise BusError("invalid repository path")
    try:
        resolved = os.path.realpath(raw)
    except OSError:
        resolved = os.path.abspath(raw)
    return resolved


def find_git_root(start: str | Path) -> str | None:
    """Walk up from `start` looking for `.git` (directory or worktree file), returning realpath or None."""
    cur = Path(_norm_host_path(start))
    if not cur.exists():
        cur = cur.parent
    for cand in (cur, *cur.parents):
        try:
            if (cand / ".git").exists():
                return os.path.realpath(str(cand))
        except OSError:
            continue
    return None


def resolve_repo_root(repo_root: str | Path | None = None,
                      default_cwd: str | Path | None = None) -> tuple[str, str]:
    """Return `(normalized_repo_root, normalized_caller_cwd)`."""
    base_cwd = _norm_host_path(default_cwd if default_cwd else os.getcwd())
    if repo_root is not None and str(repo_root).strip():
        root = _norm_host_path(repo_root)
        return root, base_cwd
    git_root = find_git_root(base_cwd)
    return (git_root or base_cwd), base_cwd


def normalize_pattern(raw: str, *, repo_root: str | None = None, caller_cwd: str | None = None) -> str:
    """Normalize a file or glob reservation pattern to a clean repo-relative POSIX glob."""
    if not isinstance(raw, str):
        raise BusError("file lock pattern must be a string")
    s = raw.strip()
    if not s or any(ord(c) < 32 for c in s):
        raise BusError(f"invalid file lock pattern {raw!r}")
    if len(s) > MAX_PATTERN_CHARS * 2:
        raise BusError(f"file lock pattern too long ({len(s)} chars)")

    had_trailing_slash = s.endswith(("/", "\\")) and len(s) > 1

    # Convert an absolute path inside repo_root into a repo-relative pattern.
    is_abs = os.path.isabs(s) or (len(s) >= 2 and s[1] == ":" and s[0].isalpha())
    if is_abs:
        if not repo_root:
            raise BusError(f"absolute pattern {raw!r} requires a repo_root")
        # Split off any trailing glob segments so symlinks on existing parent dirs resolve cleanly.
        norm_abs = s.replace("\\", "/")
        parts_abs = [p for p in norm_abs.split("/") if p]
        prefix_idx = len(parts_abs)
        for idx, seg in enumerate(parts_abs):
            if _GLOB_META_RE.search(seg):
                prefix_idx = idx
                break
        lead_str = ("/" if norm_abs.startswith("/") else "") + "/".join(parts_abs[:prefix_idx])
        tail_parts = parts_abs[prefix_idx:]
        resolved_lead = _norm_host_path(lead_str) if lead_str else repo_root
        try:
            rel_lead = Path(resolved_lead).relative_to(Path(repo_root)).as_posix()
        except ValueError:
            raise BusError(f"pattern {raw!r} is outside repo_root {repo_root}") from None
        rel_parts = ([] if rel_lead in ("", ".") else rel_lead.split("/")) + tail_parts
        s = "/".join(rel_parts) if rel_parts else "**"
    else:
        s = s.replace("\\", "/")
        if s.startswith("./") and repo_root and caller_cwd:
            try:
                sub = Path(caller_cwd).relative_to(Path(repo_root)).as_posix()
            except ValueError:
                sub = ""
            s = s[2:]
            if sub and sub != ".":
                s = f"{sub}/{s}" if s else sub

    while s.startswith("./"):
        s = s[2:]
    s = s.strip("/")
    if not s or s == ".":
        return "**"

    raw_parts = [p for p in s.split("/") if p and p != "."]
    if not raw_parts:
        return "**"
    if any(p == ".." for p in raw_parts):
        raise BusError(f"pattern {raw!r} cannot contain '..' segments")
    if had_trailing_slash and raw_parts[-1] != "**":
        raw_parts.append("**")

    # Collapse consecutive `**` segments (`a/**/**/b` -> `a/**/b`).
    parts: list[str] = []
    for seg in raw_parts:
        if seg == "**" and parts and parts[-1] == "**":
            continue
        parts.append(seg)

    if len(parts) > MAX_SEGMENTS:
        raise BusError(f"pattern {raw!r} has too many path segments ({len(parts)} > {MAX_SEGMENTS})")
    out = "/".join(parts)
    if len(out) > MAX_PATTERN_CHARS:
        raise BusError(f"normalized pattern too long ({len(out)} > {MAX_PATTERN_CHARS} chars)")
    return out


def has_glob_meta(pattern: str) -> bool:
    return bool(_GLOB_META_RE.search(pattern))


@functools.lru_cache(maxsize=2048)
def _parse_segment(seg: str) -> tuple:
    """Parse a single non-`**` path segment into NFA tokens:
    - `('star', None)` for `*`
    - `('any', None)` for `?`
    - `('pos', frozenset)` for literal char or `[abc]`
    - `('neg', frozenset)` for `[!abc]` / `[^abc]`
    """
    tokens: list[tuple[str, frozenset[str] | None]] = []
    i, n = 0, len(seg)
    while i < n:
        ch = seg[i]
        if ch == "*":
            if not tokens or tokens[-1][0] != "star":
                tokens.append(("star", None))
            i += 1
        elif ch == "?":
            tokens.append(("any", None))
            i += 1
        elif ch == "[":
            j = i + 1
            neg = False
            if j < n and seg[j] in ("!", "^"):
                neg = True
                j += 1
            chars: set[str] = set()
            if j < n and seg[j] == "]":
                chars.add("]")
                j += 1
            closed = False
            while j < n:
                if seg[j] == "]":
                    closed = True
                    j += 1
                    break
                if j + 2 < n and seg[j + 1] == "-" and seg[j + 2] != "]":
                    lo, hi = ord(seg[j]), ord(seg[j + 2])
                    if lo <= hi and (hi - lo) <= 256:
                        for code in range(lo, hi + 1):
                            c = chr(code)
                            if c != "/":
                                chars.add(c)
                    else:
                        chars.update({seg[j], "-", seg[j + 2]} - {"/"})
                    j += 3
                else:
                    if seg[j] != "/":
                        chars.add(seg[j])
                    j += 1
            if not closed:
                tokens.append(("pos", frozenset({"["})))
                i += 1
            else:
                tokens.append(("neg" if neg else "pos", frozenset(chars - {"/"})))
                i = j
        else:
            tokens.append(("pos", frozenset({ch})))
            i += 1
    return tuple(tokens)


def _token_nonempty(tok: tuple[str, frozenset[str] | None]) -> bool:
    kind, chars = tok
    if kind in ("any", "neg"):
        return True
    if kind == "pos":
        return bool(chars)
    return False


def _tokens_intersect(t1: tuple[str, frozenset[str] | None],
                      t2: tuple[str, frozenset[str] | None]) -> bool:
    k1, s1 = t1
    k2, s2 = t2
    if k1 == "any":
        return _token_nonempty(t2)
    if k2 == "any":
        return _token_nonempty(t1)
    if k1 == "pos" and k2 == "pos":
        return bool(s1 and s2 and (s1 & s2))
    if k1 == "pos" and k2 == "neg":
        return bool(s1 and (s1 - (s2 or frozenset())))
    if k1 == "neg" and k2 == "pos":
        return bool(s2 and (s2 - (s1 or frozenset())))
    # Both 'neg': alphabet of non-'/' characters minus (s1 | s2) is non-empty.
    return True


@functools.lru_cache(maxsize=4096)
def _single_segment_overlap(seg_a: str, seg_b: str) -> bool:
    """True iff single-segment globs `seg_a` and `seg_b` match at least one common non-empty filename."""
    if seg_a == seg_b and "*" not in seg_a and "?" not in seg_a and "[" not in seg_a:
        return bool(seg_a)
    ta = _parse_segment(seg_a)
    tb = _parse_segment(seg_b)
    la, lb = len(ta), len(tb)
    memo: dict[tuple[int, int, bool], bool] = {}

    def dp(i: int, j: int, non_empty: bool) -> bool:
        if i == la and j == lb:
            return non_empty
        state = (i, j, non_empty)
        if state in memo:
            return memo[state]
        ans = False
        ka = ta[i][0] if i < la else ""
        kb = tb[j][0] if j < lb else ""
        if ka == "star" and kb == "star":
            ans = (
                dp(i + 1, j, non_empty)
                or dp(i, j + 1, non_empty)
                or (not non_empty and dp(i, j, True))
            )
        elif ka == "star":
            ans = dp(i + 1, j, non_empty) or (
                j < lb and _token_nonempty(tb[j]) and dp(i, j + 1, True)
            )
        elif kb == "star":
            ans = dp(i, j + 1, non_empty) or (
                i < la and _token_nonempty(ta[i]) and dp(i + 1, j, True)
            )
        elif i < la and j < lb:
            ans = _tokens_intersect(ta[i], tb[j]) and dp(i + 1, j + 1, True)
        memo[state] = ans
        return ans

    return dp(0, 0, False)


@functools.lru_cache(maxsize=4096)
def _segments_overlap(sa: tuple[str, ...], sb: tuple[str, ...]) -> bool:
    """True iff segment lists `sa` and `sb` (supporting `**`) match at least one common relative path."""
    la, lb = len(sa), len(sb)
    memo: dict[tuple[int, int, bool], bool] = {}

    def dp(i: int, j: int, has_seg: bool) -> bool:
        if i == la and j == lb:
            return has_seg
        state = (i, j, has_seg)
        if state in memo:
            return memo[state]
        ans = False
        ca = sa[i] if i < la else None
        cb = sb[j] if j < lb else None
        if ca == "**" and cb == "**":
            ans = (
                dp(i + 1, j, has_seg)
                or dp(i, j + 1, has_seg)
                or (not has_seg and dp(i, j, True))
            )
        elif ca == "**":
            ans = dp(i + 1, j, has_seg) or (j < lb and dp(i, j + 1, True))
        elif cb == "**":
            ans = dp(i, j + 1, has_seg) or (i < la and dp(i + 1, j, True))
        elif i < la and j < lb:
            ans = _single_segment_overlap(ca, cb) and dp(i + 1, j + 1, True)
        memo[state] = ans
        return ans

    return dp(0, 0, False)


def patterns_overlap(pat_a: str, pat_b: str) -> bool:
    """True when normalized repo-relative globs `pat_a` and `pat_b` can refer to at least one common file
    (including when a plain directory path like `agent_bus` overlaps `agent_bus/*.py`)."""
    if pat_a == pat_b:
        return True
    sa = tuple(p for p in pat_a.split("/") if p)
    sb = tuple(p for p in pat_b.split("/") if p)
    if _segments_overlap(sa, sb):
        return True
    # A plain non-glob path without trailing slash may name a directory subtree (e.g. `src` vs `src/app.py`).
    if not has_glob_meta(pat_a) and _segments_overlap((*sa, "**"), sb):
        return True
    if not has_glob_meta(pat_b) and _segments_overlap(sa, (*sb, "**")):
        return True
    return False


def locks_conflict(lock_a: dict, lock_b: dict, same_owner: bool = False) -> bool:
    """True when two active locks in the same `repo_root` conflict across distinct owners."""
    if same_owner:
        return False
    if lock_a.get("repo_root") != lock_b.get("repo_root"):
        return False
    if not (bool(lock_a.get("exclusive", True)) or bool(lock_b.get("exclusive", True))):
        return False
    return patterns_overlap(str(lock_a["pattern"]), str(lock_b["pattern"]))


def extract_candidate_paths(text: str, *, repo_root: str | None = None) -> list[str]:
    """Extract normalized repo-relative path/glob mentions from a task title or body (best-effort)."""
    if not text:
        return []
    out: list[str] = []
    seen: set[str] = set()
    for match in _CANDIDATE_PATH_RE.finditer(text):
        tok = match.group(0).strip(".,:;()[]`\"'")
        if not tok or "://" in tok or tok.startswith(("http", "mailto")):
            continue
        try:
            norm = normalize_pattern(tok, repo_root=repo_root)
        except BusError:
            continue
        if norm not in seen:
            seen.add(norm)
            out.append(norm)
            if len(out) >= MAX_PATTERNS_PER_CALL:
                break
    return out
