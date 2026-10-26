"""GitHub REST client: shared rate limiter, error handling, and the API odometer.

One GitHubSession is shared by every concurrent extract task, so the rate
limiter and the request counter see all traffic from the whole flow run.
"""

import json
import os
import threading
import time
from collections import Counter

import httpx

from .config import RATE_LIMIT_BUFFER, SECRET_BLOCK

# Set by Ctrl-C (see main.py). Worker threads check it before every request and every
# sleep, so an interrupted run stops promptly instead of finishing in the background.
STOP = threading.Event()


class Interrupted(Exception):
    """Raised in worker threads after Ctrl-C."""


def pause(seconds: float) -> None:
    """time.sleep that wakes up immediately on Ctrl-C."""
    if STOP.wait(seconds):
        raise Interrupted("Run interrupted (Ctrl-C)")


class TransientHTTPError(Exception):
    """Worth retrying later (rate limits, 5xx, network trouble, truncated JSON)."""


class PermanentHTTPError(Exception):
    """Retrying will not help (bad token, missing resource)."""


def retry_unless_permanent(task, task_run, state) -> bool:
    """Prefect retry_condition_fn: retry every failure except PermanentHTTPError."""
    try:
        state.result()
    except (PermanentHTTPError, Interrupted):
        return False
    except Exception:
        return True
    return True


def get_token() -> str:
    """Read the PAT from the environment, falling back to a Prefect Secret block."""
    for var in ("GITHUB_TOKEN", "GH_PAT", "GH_TOKEN"):
        if os.environ.get(var):
            return os.environ[var]
    try:
        from prefect.blocks.system import Secret

        return Secret.load(SECRET_BLOCK).get()
    except Exception as exc:
        raise PermanentHTTPError(
            "No GitHub token: set GITHUB_TOKEN (or GH_PAT) or create the "
            f"Prefect Secret block '{SECRET_BLOCK}'"
        ) from exc


class RateLimiter:
    """Tracks X-RateLimit-Remaining / X-RateLimit-Reset across all threads.

    Before each request it checks the budget; once only RATE_LIMIT_BUFFER requests
    remain it sleeps until the reset time. The sleep happens while holding the
    lock, so every concurrent task pauses together.
    """

    def __init__(self, log_fn=print):
        self.lock = threading.Lock()
        self.remaining = None
        self.reset_at = None
        self.log_fn = log_fn
        self.seconds_slept = 0.0

    def wait_for_budget(self) -> None:
        with self.lock:
            if self.remaining is not None and self.remaining <= RATE_LIMIT_BUFFER:
                wait = max(0.0, (self.reset_at or time.time()) - time.time()) + 5
                self.log_fn(
                    f"Rate limit: {self.remaining} requests left; sleeping {wait:.0f}s "
                    f"until reset at {time.strftime('%H:%M:%S', time.localtime(self.reset_at or 0))}"
                )
                pause(wait)
                self.seconds_slept += wait
                self.remaining = None  # unknown until the next response tells us
            elif self.remaining is not None:
                self.remaining -= 1  # reserve one request for this thread

    def update(self, headers) -> None:
        if "X-RateLimit-Remaining" not in headers:
            return
        remaining = int(headers["X-RateLimit-Remaining"])
        reset_at = int(headers.get("X-RateLimit-Reset", 0))
        with self.lock:
            if self.reset_at is not None and reset_at < self.reset_at:
                return  # a late response from the previous window; ignore it
            if self.reset_at is None or reset_at != self.reset_at or self.remaining is None:
                self.remaining = remaining  # new window: trust the server
            else:
                self.remaining = min(self.remaining, remaining)
            self.reset_at = reset_at


class Odometer:
    """Counts every HTTP request made during one flow run (extended item)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.counts = Counter()

    def tick(self, repo: str, endpoint: str) -> None:
        with self.lock:
            self.counts[(repo, endpoint)] += 1

    @property
    def total(self) -> int:
        return sum(self.counts.values())

    def summary(self) -> str:
        lines = [f"  {repo:<28} {endpoint:<11} {n:>6}" for (repo, endpoint), n in sorted(self.counts.items())]
        return "\n".join(lines + [f"  {'TOTAL':<40} {self.total:>6}"])


class GitHubSession:
    def __init__(self, token: str, log_fn=print):
        self.log_fn = log_fn
        self.limiter = RateLimiter(log_fn)
        self.odometer = Odometer()
        self.client = httpx.Client(
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "cku5zp-package-health",
            },
            timeout=httpx.Timeout(30.0),
            follow_redirects=True,
        )

    def get(self, url: str, repo: str, endpoint: str, max_attempts: int = 5):
        """GET one page. Returns (json_body, next_url).

        Handles the cases where waiting and retrying inside this call is the right
        move (primary/secondary rate limits, brief 5xx blips). If the problem
        persists it raises TransientHTTPError so the Prefect task retries with
        backoff; resume logic means that retry skips everything already on disk.
        """
        last_problem = ""
        for attempt in range(1, max_attempts + 1):
            if STOP.is_set():
                raise Interrupted("Run interrupted (Ctrl-C)")
            self.limiter.wait_for_budget()
            try:
                resp = self.client.get(url)
            except httpx.TransportError as exc:
                last_problem = f"network error {type(exc).__name__}: {exc}"
                self.log_fn(f"{last_problem} on {url} (attempt {attempt}); backing off")
                pause(min(60, 5 * 2**attempt))
                continue
            self.odometer.tick(repo, endpoint)
            self.limiter.update(resp.headers)

            if resp.status_code == 200:
                try:
                    body = resp.json()
                except json.JSONDecodeError as exc:
                    raise TransientHTTPError(f"Unparseable JSON from {url}: {exc}") from exc
                return body, resp.links.get("next", {}).get("url")

            if resp.status_code in (403, 429):
                if resp.headers.get("X-RateLimit-Remaining") == "0":
                    wait = max(0, int(resp.headers.get("X-RateLimit-Reset", 0)) - time.time()) + 5
                    reason = "primary rate limit exhausted"
                elif "Retry-After" in resp.headers:
                    wait = int(resp.headers["Retry-After"]) + 1
                    reason = "secondary rate limit (Retry-After)"
                elif resp.status_code == 429 or "rate limit" in resp.text.lower():
                    wait = 60 * attempt
                    reason = "secondary rate limit (no Retry-After)"
                else:
                    raise PermanentHTTPError(f"403 Forbidden for {url}: {resp.text[:200]}")
                last_problem = f"{resp.status_code} {reason}"
                self.log_fn(f"{last_problem} on {url}; sleeping {wait:.0f}s (attempt {attempt})")
                pause(wait)
                continue

            if resp.status_code >= 500:
                last_problem = f"{resp.status_code} server error"
                self.log_fn(f"{last_problem} on {url} (attempt {attempt}); backing off")
                pause(min(60, 5 * 2**attempt))
                continue

            if resp.status_code == 401:
                raise PermanentHTTPError("401 Unauthorized: check that your GitHub token is valid")
            raise PermanentHTTPError(f"{resp.status_code} for {url}: {resp.text[:200]}")

        raise TransientHTTPError(f"Giving up on {url} after {max_attempts} attempts: {last_problem}")


_session = None
_session_lock = threading.Lock()


def get_session(log_fn=print, fresh: bool = False) -> GitHubSession:
    """Return the run-wide session (fresh=True at the start of each flow run)."""
    global _session
    with _session_lock:
        if _session is None or fresh:
            _session = GitHubSession(get_token(), log_fn)
        return _session
