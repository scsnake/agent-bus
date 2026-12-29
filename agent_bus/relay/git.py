"""Pathway E: Private Git outbox relay (DESIGN.md 9.6, 9.8 Phase 4).

Composes `FolderRelay` inside a dedicated local Git working tree so each device writes only its own
disjoint subtrees (`outbox/<dev>/`, `acks/<dev>/`, `presence/<dev>.json`, `blobs/<dev>/`). Because
devices never touch the same files, concurrent pushes rebase cleanly without content merge conflicts.

All bodies, blobs, and presence snapshots are encrypted with `age` by default (key stored strictly
outside the Git working tree). Network, timeout, and authentication errors raise `RelayOffline`.
"""
import os
import re
import subprocess
import time
import urllib.parse
from pathlib import Path

from .. import oslayer
from ..address import check_device_id
from ..store import BusError
from .base import Relay, RelayOffline
from .folder import SECTIONS, FolderRelay

GIT_FILE_MAX = 5 * 1024 * 1024  # Git keeps every chunk in its history for ever
BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$")
REMOTE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")
SCP_URL_RE = re.compile(r"^[A-Za-z0-9._-]+@[A-Za-z0-9._-]+:.+")
NON_FF_MARKERS = ("non-fast-forward", "fetch first", "rejected", "failed to push some refs")


def check_repo_url(repo_url: str) -> str:
    """Validate a Git remote URL or local path; refuse leading '-' and embedded credentials."""
    if not isinstance(repo_url, str):
        raise BusError("git repo URL must be a string")
    u = repo_url.strip()
    if not u:
        raise BusError("git pathway requires --repo URL")
    if u.startswith("-"):
        raise BusError(f"bad git repo URL {u!r}: cannot start with '-'")
    if any(ord(c) < 32 or ord(c) == 127 for c in u):
        raise BusError("git repo URL cannot contain control characters")
    if "://" in u:
        parsed = urllib.parse.urlsplit(u)
        scheme = (parsed.scheme or "").lower()
        if parsed.password is not None or (scheme in ("http", "https") and parsed.username is not None):
            raise BusError("git repo URL must not embed credentials: use SSH keys or a Git credential helper")
    return u


def normalize_repo_url(repo_url: str) -> str:
    """Validate and resolve relative local filesystem repo paths to absolute paths; keep remote URLs intact."""
    u = check_repo_url(repo_url)
    if "://" in u or SCP_URL_RE.match(u):
        return u
    return str(Path(u).expanduser().resolve())


def check_branch(branch: str) -> str:
    if not isinstance(branch, str) or not BRANCH_RE.fullmatch(branch) \
            or ".." in branch or "//" in branch or "@{" in branch \
            or branch.endswith("/") or branch.endswith(".lock"):
        raise BusError(f"bad git branch name {branch!r}")
    return branch


def check_remote_name(name: str) -> str:
    if not isinstance(name, str) or not REMOTE_RE.fullmatch(name):
        raise BusError(f"bad git remote name {name!r}")
    return name


def git_available() -> tuple[bool, str]:
    exe = oslayer.which("git")
    if not exe or not os.path.isabs(exe):
        return False, "git CLI not found in PATH"
    return True, f"git available ({exe})"


class GitRelay(Relay):
    """Git-backed outbox relay built over `FolderRelay` with non-conflicting per-device paths."""

    def __init__(self, repo_url: str, workdir: Path, device_id: str, branch: str = "main",
                 remote_name: str = "origin", cipher=None, now=time.time, timeout: float = 30.0,
                 max_push_retries: int = 4, cleanup_interval: float = 60.0):
        self.repo_url = normalize_repo_url(repo_url)
        self.workdir = Path(workdir).expanduser().resolve()
        self.device_id = check_device_id(device_id)
        self.branch = check_branch(branch)
        self.remote_name = check_remote_name(remote_name)
        self.cipher = cipher
        self.now = now
        self.timeout = float(timeout)
        self.max_push_retries = max(1, int(max_push_retries))
        self.cleanup_interval = float(cleanup_interval)
        self._last_cleanup = 0.0
        self._custom_ssh_configured: tuple[bool, bool] | None = None  # (workdir_existed, has_core_ssh)
        # Disable FolderRelay's internal auto-cleanup so deletions are always staged & committed via GitRelay.
        self._folder = FolderRelay(
            self.workdir, self.device_id, cipher=cipher, now=now, cleanup_interval=float("inf"),
        )

    def _has_custom_git_ssh(self) -> bool:
        if os.environ.get("GIT_SSH_COMMAND") or os.environ.get("GIT_SSH"):
            return True
        wd = getattr(self, "workdir", None)
        wd_exists = isinstance(wd, Path) and wd.is_dir()
        cached = getattr(self, "_custom_ssh_configured", None)
        if cached is not None and cached[0] == wd_exists:
            return cached[1]
        has_cfg = False
        try:
            probe_env = dict(os.environ, GIT_TERMINAL_PROMPT="0", LC_ALL="C", LANG="C")
            cmd = oslayer.command("git", oslayer.which) + ["config", "--get", "core.sshCommand"]
            r = oslayer.run_isolated(cmd, cwd=str(wd) if wd_exists else None, timeout=5.0, env=probe_env)
            has_cfg = r.returncode == 0 and bool((r.stdout or "").strip())
        except (OSError, subprocess.SubprocessError):
            has_cfg = False
        self._custom_ssh_configured = (wd_exists, has_cfg)
        return has_cfg

    def _git_env(self) -> dict[str, str]:
        env = dict(
            os.environ,
            GIT_TERMINAL_PROMPT="0",
            SSH_ASKPASS_REQUIRE="never",
            GCM_INTERACTIVE="never",
            LC_ALL="C",
            LANG="C",
            GIT_AUTHOR_NAME="agent-bus",
            GIT_AUTHOR_EMAIL="agent-bus@local",
            GIT_COMMITTER_NAME="agent-bus",
            GIT_COMMITTER_EMAIL="agent-bus@local",
        )
        if not self._has_custom_git_ssh():
            env["GIT_SSH_COMMAND"] = "ssh -o BatchMode=yes -o ConnectTimeout=15"
        return env

    def _git(self, *args: str, cwd: Path | None = None) -> tuple[int, str, str]:
        cmd = (
            oslayer.command("git", oslayer.which)
            + ["-c", "core.symlinks=false", "-c", "core.autocrlf=false",
               "-c", "core.eol=lf", "-c", "commit.gpgsign=false"]
            + list(args)
        )
        try:
            r = oslayer.run_isolated(
                cmd,
                cwd=str(cwd) if cwd is not None else None,
                timeout=self.timeout,
                env=self._git_env(),
            )
        except subprocess.TimeoutExpired as e:
            raise RelayOffline(f"git timed out ({self.timeout:.0f}s): {' '.join(args[:2])}") from e
        except OSError as e:
            raise RelayOffline(f"git unavailable: {e}") from e
        return r.returncode, r.stdout, r.stderr

    def _has_head(self) -> bool:
        rc, _, _ = self._git("rev-parse", "--verify", "HEAD", cwd=self.workdir)
        return rc == 0

    def _has_unpushed(self) -> bool:
        if not self._has_head():
            return False
        rc, out, _ = self._git("rev-list", "--count", f"{self.remote_name}/{self.branch}..HEAD", cwd=self.workdir)
        if rc != 0:
            return True  # remote branch not created yet, so HEAD is unpushed
        try:
            return int(out.strip() or "0") > 0
        except ValueError:
            return True

    def _check_no_symlinks(self) -> None:
        """Refuse symlinks anywhere under the relay subtrees so writes/deletes never escape the worktree."""
        if self.workdir.is_symlink():
            raise BusError(f"git relay workdir cannot be a symlink: {self.workdir}")
        for section in SECTIONS:
            base = self.workdir / section
            if base.is_symlink():
                raise BusError(f"symlink refused in git relay worktree: {section}")
            if not base.exists():
                continue
            for root_dir, dirs, files in os.walk(base, followlinks=False):
                rp = Path(root_dir)
                for name in dirs + files:
                    p = rp / name
                    if p.is_symlink():
                        raise BusError(f"symlink refused in git relay worktree: {p.relative_to(self.workdir)}")

    def _is_own_path(self, rel_path: str) -> bool:
        p = rel_path.replace("\\", "/")
        return (
            p == f"presence/{self.device_id}.json"
            or p.startswith(f"outbox/{self.device_id}/")
            or p.startswith(f"acks/{self.device_id}/")
            or p.startswith(f"blobs/{self.device_id}/")
        )

    def _verify_existing_repo(self) -> None:
        """Verify an existing worktree belongs to this exact repo URL (fetch + push) and branch."""
        rc_top, out_top, err_top = self._git("rev-parse", "--show-toplevel", cwd=self.workdir)
        if rc_top != 0 or Path(out_top.strip()).resolve() != self.workdir:
            raise BusError(f"git workdir {self.workdir} is not an isolated Git worktree: {err_top.strip()[:120]}")
        # The configured values, not `git remote get-url`: that one applies the user's url.<base>.insteadOf
        # rules, so its answer never equals repo_url when such a rule matches.
        rc_url, out_url, err_url = self._git("config", "--get-all", f"remote.{self.remote_name}.url", cwd=self.workdir)
        urls = [normalize_repo_url(ln.strip()) for ln in out_url.splitlines() if ln.strip()]
        if rc_url != 0 or not urls:
            raise BusError(f"git workdir {self.workdir} is missing remote {self.remote_name!r}: {err_url.strip()[:120]}")
        got_url = next((u for u in urls if u != self.repo_url), self.repo_url)
        if got_url != self.repo_url:
            raise BusError(
                f"git workdir {self.workdir} points to {got_url!r}, expected {self.repo_url!r}: "
                "remove the old workdir or pass a new --workdir"
            )
        rc_pu, out_pu, err_pu = self._git("config", "--get-all", f"remote.{self.remote_name}.pushurl", cwd=self.workdir)
        if rc_pu not in (0, 1):  # 1: no pushurl, so git pushes to the URL checked above
            raise BusError(f"git workdir {self.workdir} push URL check failed: {err_pu.strip()[:120]}")
        push_urls = [normalize_repo_url(ln.strip()) for ln in out_pu.splitlines() if ln.strip()]
        if any(u != self.repo_url for u in push_urls):
            raise BusError(
                f"git workdir {self.workdir} push URLs {push_urls!r} do not match expected {self.repo_url!r}"
            )
        rc_br, out_br, _ = self._git("symbolic-ref", "--short", "HEAD", cwd=self.workdir)
        if rc_br != 0 or out_br.strip() != self.branch:
            got_br = out_br.strip() if rc_br == 0 else "detached HEAD"
            raise BusError(f"git workdir {self.workdir} is on {got_br!r}, expected branch {self.branch!r}")
        # Reject unexpected staged changes outside this device's own relay subtrees; allow own interrupted stages.
        rc_st, out_st, _ = self._git("status", "--porcelain", "-z", cwd=self.workdir)
        if rc_st == 0 and out_st:
            entries = out_st.split("\0")
            i = 0
            while i < len(entries):
                entry = entries[i]
                i += 1
                if len(entry) < 4:
                    continue
                idx_status = entry[0]
                path = entry[3:]
                if idx_status in ("R", "C"):
                    i += 1  # skip source path in -z rename/copy record
                if idx_status not in (" ", "?") and not self._is_own_path(path):
                    raise BusError(
                        f"git workdir {self.workdir} has unexpected staged change {path!r}: refuse to commit"
                    )

    def ensure_repo(self) -> None:
        """Clone or initialize the dedicated local Git working tree, or verify an existing one."""
        if (self.workdir / ".git").exists():
            self._verify_existing_repo()
            self._check_no_symlinks()
            return
        if self.workdir.exists() and any(self.workdir.iterdir()):
            raise BusError(f"git workdir {self.workdir} exists and is not a Git repository")
        self.workdir.parent.mkdir(parents=True, exist_ok=True)
        # Try direct clone of the configured branch first.
        rc, _, err = self._git("clone", "--branch", self.branch, "--", self.repo_url, str(self.workdir))
        if rc == 0:
            self._check_no_symlinks()
            return
        if self.workdir.exists() and not any(self.workdir.iterdir()):
            self.workdir.rmdir()
        # Distinguish empty remote / unborn branch from network or auth failure via ls-remote.
        ls_rc, ls_out, ls_err = self._git("ls-remote", "--heads", "--", self.repo_url)
        if ls_rc != 0:
            raise RelayOffline(f"git remote unreachable ({self.repo_url}): {(ls_err or err).strip()[:200]}")
        want_ref = f"refs/heads/{self.branch}"
        has_branch = any(ln.split("\t", 1)[-1].strip() == want_ref for ln in ls_out.splitlines() if "\t" in ln)
        if has_branch:
            raise RelayOffline(f"git clone failed for {self.repo_url} ({self.branch}): {err.strip()[:200]}")
        # Remote is reachable and branch is unborn (fresh empty repo): initialize locally.
        self.workdir.mkdir(parents=True, exist_ok=True)
        oslayer.private_dir(self.workdir)
        rc_i, _, err_i = self._git("init", "-b", self.branch, str(self.workdir))
        if rc_i != 0:
            rc_i2, _, err_i2 = self._git("init", str(self.workdir))
            if rc_i2 != 0:
                raise RelayOffline(f"git init failed: {(err_i2 or err_i).strip()[:200]}")
            self._git("symbolic-ref", "HEAD", want_ref, cwd=self.workdir)
        rc_r, _, err_r = self._git("remote", "add", self.remote_name, "--", self.repo_url, cwd=self.workdir)
        if rc_r != 0:
            raise RelayOffline(f"git remote add failed: {err_r.strip()[:200]}")
        self._check_no_symlinks()

    def sync_pull(self) -> None:
        """Fetch the remote branch and fast-forward/rebase local commits on top of it."""
        self.ensure_repo()
        rc, _, err = self._git("fetch", "--", self.remote_name, self.branch, cwd=self.workdir)
        if rc != 0:
            low = err.lower()
            if "couldn't find remote ref" in low or "remote ref does not exist" in low:
                return  # empty remote / unborn branch: nothing to pull yet
            raise RelayOffline(f"git fetch failed: {err.strip()[:200]}")
        if not self._has_head():
            rc_c, _, err_c = self._git("checkout", "-B", self.branch, "FETCH_HEAD", cwd=self.workdir)
            if rc_c != 0:
                raise RelayOffline(f"git checkout FETCH_HEAD failed: {err_c.strip()[:200]}")
            self._check_no_symlinks()
            return
        rc_rb, _, err_rb = self._git("rebase", "--autostash", "FETCH_HEAD", cwd=self.workdir)
        if rc_rb != 0:
            self._git("rebase", "--abort", cwd=self.workdir)
            raise RelayOffline(f"git rebase failed: {err_rb.strip()[:200]}")
        self._check_no_symlinks()

    def _commit_and_push(self, rel_paths: list[str], message: str, update_deletes: bool = False) -> None:
        self.ensure_repo()
        existing = []
        for p in rel_paths:
            if (self.workdir / p).exists():
                existing.append(p)
            elif update_deletes:
                ls_rc, ls_out, _ = self._git("ls-files", "--", p, cwd=self.workdir)
                if ls_rc == 0 and ls_out.strip():
                    existing.append(p)
        if existing:
            add_args = ("add", "-f", "-A", "--", *existing) if update_deletes else ("add", "-f", "--", *existing)
            rc_a, _, err_a = self._git(*add_args, cwd=self.workdir)
            if rc_a != 0:
                raise RelayOffline(f"git add failed: {err_a.strip()[:200]}")
        diff_rc, _, _ = self._git("diff", "--cached", "--quiet", cwd=self.workdir)
        if diff_rc != 0:
            rc_c, _, err_c = self._git("commit", "--no-verify", "-m", message, cwd=self.workdir)
            if rc_c != 0:
                raise RelayOffline(f"git commit failed: {err_c.strip()[:200]}")
        elif not self._has_unpushed():
            return

        last_err = ""
        for _ in range(self.max_push_retries):
            rc_p, _, err_p = self._git(
                "push", "--", self.remote_name, f"HEAD:refs/heads/{self.branch}", cwd=self.workdir
            )
            if rc_p == 0:
                return
            last_err = err_p.strip()
            low = last_err.lower()
            if any(m in low for m in NON_FF_MARKERS):
                rc_f, _, err_f = self._git("fetch", "--", self.remote_name, self.branch, cwd=self.workdir)
                if rc_f != 0:
                    raise RelayOffline(f"git fetch before rebase failed: {err_f.strip()[:200]}")
                rc_rb, _, err_rb = self._git("rebase", "FETCH_HEAD", cwd=self.workdir)
                if rc_rb != 0:
                    self._git("rebase", "--abort", cwd=self.workdir)
                    raise RelayOffline(f"git rebase during push retry failed: {err_rb.strip()[:200]}")
                self._check_no_symlinks()
                continue
            raise RelayOffline(f"git push failed: {last_err[:200]}")
        raise RelayOffline(f"git push failed after {self.max_push_retries} retries: {last_err[:200]}")

    # ---------- Relay interface ----------

    def push(self, envelope: dict) -> None:
        self.ensure_repo()
        self._folder.push(envelope)
        self._commit_and_push([f"outbox/{self.device_id}"], f"bus: push {self.device_id}")
        self.maybe_cleanup()

    def pull(self, cursor: str | None = None) -> tuple[list[dict], str | None]:
        self.sync_pull()
        out = self._folder.pull(cursor)
        self.maybe_cleanup()
        return out

    def adjust_cursor(self, new_cursor: str | None, retry_envs: list[dict]) -> str | None:
        return self._folder.adjust_cursor(new_cursor, retry_envs)

    def ack(self, ids: list[str]) -> None:
        if not ids:
            return
        self.ensure_repo()
        self._folder.ack(ids)
        self._commit_and_push([f"acks/{self.device_id}"], f"bus: ack {self.device_id}")

    def put_blob(self, sha256: str, data: bytes) -> None:
        self.ensure_repo()
        self._folder.put_blob(sha256, data)
        self._commit_and_push([f"blobs/{self.device_id}"], f"bus: blob {self.device_id} {sha256[:12]}")

    def get_blob(self, sha256: str) -> bytes | None:
        self.ensure_repo()
        data = self._folder.get_blob(sha256)
        if data is not None:
            return data
        self.sync_pull()
        return self._folder.get_blob(sha256)

    def file_limit(self) -> int | None:
        return GIT_FILE_MAX

    def publish_presence(self, record: dict) -> None:
        self.ensure_repo()
        self._folder.publish_presence(record)
        self._commit_and_push([f"presence/{self.device_id}.json"], f"bus: presence {self.device_id}")

    def list_presence(self) -> dict[str, dict]:
        self.sync_pull()
        return self._folder.list_presence()

    def cleanup_own_files(self, blob_grace: float = 3600.0) -> dict:
        self.sync_pull()
        res = self._folder.cleanup_own_files(blob_grace=blob_grace)
        if any(res.values()):
            self._commit_and_push(
                [f"outbox/{self.device_id}", f"acks/{self.device_id}", f"blobs/{self.device_id}"],
                f"bus: cleanup {self.device_id}",
                update_deletes=True,
            )
        return res

    def maybe_cleanup(self, blob_grace: float = 3600.0) -> dict | None:
        now = self.now()
        if (now - self._last_cleanup) < self.cleanup_interval:
            return None
        self._last_cleanup = now
        res = self._folder.cleanup_own_files(blob_grace=blob_grace)
        if any(res.values()):
            self._commit_and_push(
                [f"outbox/{self.device_id}", f"acks/{self.device_id}", f"blobs/{self.device_id}"],
                f"bus: cleanup {self.device_id}",
                update_deletes=True,
            )
        return res
