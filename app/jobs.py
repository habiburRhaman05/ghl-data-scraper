r"""
Durable job queue + worker pool. No database.

Every incoming contact becomes one JSON file in DATA_DIR/jobs/ *before* the
HTTP request is answered, so a crash, restart or deploy never loses a
request: on startup every job that was not finished is put back in the queue.

    queued -> running -> delivering -> delivered
                                    \-> delivery_failed  (auto re-tried later)
    (dry_run jobs stop at `completed` and are not sent to GHL)

Intake is O(1) file write, so bursts of hundreds of requests are absorbed
instantly; the pool works through them at WORKERS websites in parallel.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from app.config import settings
from app.enrich import build_result, parse_contact, region_for
from scraper.site_scraper import Provider, scrape_website

PROVIDER = Provider(
    name=settings.scrape_provider.strip().lower(),
    key=settings.scrape_provider_key,
    params=settings.scrape_provider_params,
    url_template=settings.scrape_provider_url,
    timeout=settings.scrape_provider_timeout,
    max_pages=settings.scrape_provider_max_pages,
    mode=settings.scrape_provider_mode.strip().lower(),
    extra_budget=settings.scrape_provider_extra_budget,
)

log = logging.getLogger("jobs")

ACTIVE = ("queued", "running", "delivering")
FINAL = ("delivered", "completed")
SUMMARY_KEYS = ("id", "status", "created_at", "updated_at", "finished_at", "contact_id",
                "contact_name", "website", "result_status", "new_fields_count",
                "changes_count", "error", "dry_run", "delivery_rounds", "duration_s")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# storage
# ---------------------------------------------------------------------------

class JobStore:
    """One JSON file per job + an in-memory index of summaries for listing."""

    def __init__(self, root: str):
        self.dir = Path(root) / "jobs"
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.index: dict[str, dict] = {}

    def _path(self, job_id: str) -> Path:
        if not job_id.replace("-", "").isalnum():
            raise KeyError(job_id)
        return self.dir / f"{job_id}.json"

    def _summary(self, job: dict) -> dict:
        s = {k: job.get(k) for k in SUMMARY_KEYS}
        res = job.get("result") or {}
        s["result_status"] = res.get("status")
        s["new_fields_count"] = res.get("new_fields_count")
        s["changes_count"] = res.get("changes_count")
        return s

    def save(self, job: dict) -> None:
        job["updated_at"] = _now()
        path = self._path(job["id"])
        tmp = path.with_suffix(f".{threading.get_ident()}.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(job, fh, ensure_ascii=False, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        with self._lock:
            os.replace(tmp, path)
            self.index[job["id"]] = self._summary(job)

    def get(self, job_id: str) -> dict | None:
        try:
            with open(self._path(job_id), encoding="utf-8") as fh:
                return json.load(fh)
        except (OSError, json.JSONDecodeError, KeyError):
            return None

    def create(self, payload: dict, *, dry_run: bool = False) -> dict:
        job_id = f"{int(time.time() * 1000):013d}-{secrets.token_hex(4)}"
        contact = parse_contact(payload)
        job = {
            "id": job_id, "status": "queued", "created_at": _now(),
            "contact_id": contact.get("contact_id", ""),
            "contact_name": contact.get("full_name", ""),
            "website": contact.get("website", ""),
            "dry_run": dry_run, "input": payload, "contact": contact,
            "scrape": None, "result": None, "error": None,
            "delivery_rounds": 0, "delivery_log": [],
        }
        self.save(job)
        return job

    def load_index(self) -> list[dict]:
        """Read every job file; return the ones that must be resumed."""
        resume = []
        for tmp in self.dir.glob("*.tmp"):
            tmp.unlink(missing_ok=True)
        for p in sorted(self.dir.glob("*.json")):
            try:
                job = json.loads(p.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                log.warning("unreadable job file %s", p)
                continue
            with self._lock:
                self.index[job["id"]] = self._summary(job)
            if job.get("status") in ACTIVE:
                resume.append(job)
        return resume

    def list(self, status: str | None = None, q: str | None = None,
             limit: int = 50, offset: int = 0) -> tuple[list[dict], int]:
        with self._lock:
            items = list(self.index.values())
        if status:
            wanted = set(status.split(","))
            items = [i for i in items if i["status"] in wanted]
        if q:
            ql = q.lower()
            items = [i for i in items if ql in " ".join(
                str(i.get(k) or "") for k in ("id", "contact_id", "contact_name", "website")
            ).lower()]
        items.sort(key=lambda i: i["id"], reverse=True)
        return items[offset:offset + limit], len(items)

    def counts(self) -> dict:
        with self._lock:
            items = list(self.index.values())
        out: dict[str, int] = {}
        for i in items:
            out[i["status"]] = out.get(i["status"], 0) + 1
        return out

    def recent_throughput(self, minutes: int = 60) -> int:
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        with self._lock:
            return sum(1 for i in self.index.values()
                       if i.get("finished_at") and i["finished_at"] >= cutoff)

    def prune(self, days: int) -> int:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        with self._lock:
            victims = [i["id"] for i in self.index.values()
                       if i["status"] in FINAL and (i.get("updated_at") or "") < cutoff]
        for jid in victims:
            self._path(jid).unlink(missing_ok=True)
            with self._lock:
                self.index.pop(jid, None)
        return len(victims)


# ---------------------------------------------------------------------------
# webhook delivery
# ---------------------------------------------------------------------------

class Throttle:
    def __init__(self, per_sec: float):
        self.interval = 1.0 / per_sec if per_sec > 0 else 0
        self._next = 0.0
        self._lock = threading.Lock()

    def wait(self):
        if not self.interval:
            return
        with self._lock:
            now = time.monotonic()
            slot = max(now, self._next)
            self._next = slot + self.interval
        if slot > now:
            time.sleep(slot - now)


_throttle = Throttle(settings.webhook_max_per_sec)
_http = threading.local()


def _session() -> requests.Session:
    s = getattr(_http, "s", None)
    if s is None:
        s = _http.s = requests.Session()
    return s


def deliver(payload: dict) -> tuple[bool, list[dict]]:
    """POST to GHL with exponential backoff. Returns (ok, attempt log)."""
    attempts = []
    for n in range(1, settings.webhook_max_attempts + 1):
        _throttle.wait()
        entry = {"at": _now(), "attempt": n}
        try:
            r = _session().post(settings.ghl_webhook_url, json=payload,
                                timeout=settings.webhook_timeout)
            entry["http_status"] = r.status_code
            entry["body"] = r.text[:300]
            if 200 <= r.status_code < 300:
                attempts.append(entry)
                return True, attempts
            retryable = r.status_code == 429 or r.status_code >= 500
        except requests.RequestException as e:
            entry["error"] = f"{type(e).__name__}: {e}"[:300]
            retryable = True
        attempts.append(entry)
        if not retryable:
            break
        if n < settings.webhook_max_attempts:
            time.sleep(min(60, 2 ** n))
    return False, attempts


# ---------------------------------------------------------------------------
# worker pool
# ---------------------------------------------------------------------------

class WorkerPool:
    def __init__(self, store: JobStore):
        self.store = store
        self.q: queue.Queue[str] = queue.Queue()
        self._queued: set[str] = set()       # ids currently in self.q
        self._qlock = threading.Lock()
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self.busy = 0
        self._busy_lock = threading.Lock()

    # -- queue ---------------------------------------------------------------
    def enqueue(self, job_id: str) -> None:
        with self._qlock:
            if job_id in self._queued:
                return
            self._queued.add(job_id)
        self.q.put(job_id)

    def depth(self) -> int:
        return self.q.qsize()

    # -- lifecycle -----------------------------------------------------------
    def start(self) -> None:
        resume = self.store.load_index()
        for job in resume:
            self.enqueue(job["id"])
        if resume:
            log.warning("resumed %d unfinished job(s) from disk", len(resume))
        for i in range(max(1, settings.workers)):
            t = threading.Thread(target=self._worker, name=f"worker-{i}", daemon=True)
            t.start()
            self._threads.append(t)
        threading.Thread(target=self._housekeeping, name="housekeeping", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()

    # -- work ----------------------------------------------------------------
    def _worker(self) -> None:
        while not self._stop.is_set():
            try:
                job_id = self.q.get(timeout=1)
            except queue.Empty:
                continue
            with self._qlock:
                self._queued.discard(job_id)
            with self._busy_lock:
                self.busy += 1
            try:
                self.process(job_id)
            except Exception as e:  # never let one bad job kill a worker
                log.exception("job %s crashed", job_id)
                job = self.store.get(job_id)
                if job:
                    job["status"] = "failed"
                    job["error"] = f"internal error: {e}"
                    job["finished_at"] = _now()
                    self.store.save(job)
            finally:
                with self._busy_lock:
                    self.busy -= 1
                self.q.task_done()

    def process(self, job_id: str) -> None:
        job = self.store.get(job_id)
        if not job or job["status"] in FINAL:
            return
        t0 = time.monotonic()

        # 1) scrape (skipped when a previous run already produced the result
        #    and only the webhook delivery is outstanding)
        if job.get("result") is None:
            job["status"] = "running"
            job["started_at"] = _now()
            self.store.save(job)
            contact = job["contact"]
            if not contact.get("website"):
                job["result"] = build_result(job_id, contact, None,
                                             error="no website on contact (and no company email domain)")
            else:
                try:
                    scrape = scrape_website(
                        contact["website"],
                        region=region_for(contact, settings.scrape_default_region),
                        max_pages=settings.scrape_max_pages,
                        timeout=settings.scrape_timeout,
                        budget=settings.scrape_job_budget,
                        max_bytes=settings.scrape_max_bytes,
                        block_private=settings.scrape_block_private_ips,
                        provider=PROVIDER,
                    )
                    job["scrape"] = scrape
                    job["result"] = build_result(job_id, contact, scrape)
                except Exception as e:
                    log.exception("scrape failed for %s", job_id)
                    job["result"] = build_result(job_id, contact, None, error=f"scrape error: {e}")
            job["duration_s"] = round(time.monotonic() - t0, 2)

        # 2) deliver
        if job.get("dry_run"):
            job["status"] = "completed"
            job["finished_at"] = _now()
            self.store.save(job)
            return

        job["status"] = "delivering"
        self.store.save(job)
        ok, attempts = deliver(job["result"])
        job["delivery_rounds"] = job.get("delivery_rounds", 0) + 1
        job["delivery_log"] = (job.get("delivery_log") or [])[-20:] + attempts
        if ok:
            job["status"] = "delivered"
            job["error"] = None
            job["delivered_at"] = _now()
        else:
            job["status"] = "delivery_failed"
            last = attempts[-1] if attempts else {}
            job["error"] = f"webhook failed: {last.get('http_status') or last.get('error')}"
        job["finished_at"] = _now()
        self.store.save(job)

    # -- background ----------------------------------------------------------
    def _housekeeping(self) -> None:
        last_redeliver = time.monotonic()
        last_prune = 0.0
        while not self._stop.wait(15):
            now = time.monotonic()
            if settings.webhook_redeliver_interval and \
                    now - last_redeliver >= settings.webhook_redeliver_interval:
                last_redeliver = now
                items, _ = self.store.list(status="delivery_failed", limit=100_000)
                for i in items:
                    if (i.get("delivery_rounds") or 0) < settings.webhook_redeliver_max_rounds:
                        self.enqueue(i["id"])
            if now - last_prune >= 3600:
                last_prune = now
                n = self.store.prune(settings.job_retention_days)
                if n:
                    log.info("pruned %d finished job(s)", n)

    # -- admin actions -------------------------------------------------------
    def retry(self, job_id: str, rescrape: bool = False) -> dict | None:
        job = self.store.get(job_id)
        if not job:
            return None
        if job["status"] in ("running", "delivering"):
            return job
        if rescrape or job.get("result") is None or job["status"] == "failed":
            job["result"] = None
            job["scrape"] = None
        if job["status"] == "completed" and job.get("dry_run") and not rescrape:
            job["dry_run"] = False  # "send it for real" on a dry-run job
        job["status"] = "queued"
        job["error"] = None
        self.store.save(job)
        self.enqueue(job_id)
        return job


store = JobStore(settings.data_dir)
pool = WorkerPool(store)
