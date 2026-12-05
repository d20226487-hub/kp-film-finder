"""Bulk check: Kinopoisk IDs -> video DB, as persistent background jobs.

Jobs and their per-film results live in SQLite, so a check of hundreds of thousands of films
survives closing the page and restarting the server (a running job continues where it stopped).
One worker processes running jobs in creation order, a batch at a time; between batches it re-reads
the job status, which is how pause / cancel / delete take effect. Results are read back paginated,
with the "already on our sites" status computed on the fly from the entries table.
"""
import asyncio
import math
import csv
import io
import json
import logging
import re
import time
import uuid
from typing import Optional

import httpx
from fastapi import APIRouter, HTTPException
from fastapi.responses import PlainTextResponse, StreamingResponse
from pydantic import BaseModel

from app.soax import VbClient
from app.main import (PK_DETAIL_FIELDS, PK_ID_RANGE, PK_MOVIE_PATH, PK_PAGE_SIZE, ApiError, FatalApiError, db, fold,
                      get_settings, msk_today, pk_get, pk_item, save_kp_films, sites_for, vb_cache_read, vb_cache_write,
                      vb_lookup)

log = logging.getLogger("bulk")
router = APIRouter()

MAX_IDS = 1_000_000
BATCH = 100
BATCHES_PER_CLIENT = 10
PAGE_MAX = 500

SCHEMA = """
CREATE TABLE IF NOT EXISTS bulk_jobs (
    id TEXT PRIMARY KEY,
    created_at INTEGER NOT NULL,
    finished_at INTEGER,
    status TEXT NOT NULL,                     -- running | paused | done | cancelled | error
    source TEXT NOT NULL,                     -- what is being checked, for the jobs list
    refresh INTEGER NOT NULL DEFAULT 0,       -- 1 = ignore cache
    total INTEGER NOT NULL DEFAULT 0,
    done INTEGER NOT NULL DEFAULT 0,          -- items no longer pending (ok + error)
    in_db INTEGER NOT NULL DEFAULT 0,
    errors INTEGER NOT NULL DEFAULT 0,
    active_seconds REAL NOT NULL DEFAULT 0,   -- time actually spent checking, for speed / ETA
    message TEXT
);
CREATE TABLE IF NOT EXISTS bulk_items (
    job_id TEXT NOT NULL,
    seq INTEGER NOT NULL,                     -- position in the input
    kinopoisk_id INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',    -- pending | done | error
    in_db INTEGER, videos INTEGER, title TEXT, year TEXT, kind TEXT,
    translators TEXT, qualities TEXT, blocked TEXT, last_update TEXT, error TEXT,
    PRIMARY KEY (job_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_bulk_items_state ON bulk_items(job_id, state, seq);
"""

WAKE: Optional[asyncio.Event] = None
LOOP: Optional[asyncio.AbstractEventLoop] = None
_TASKS: set = set()


async def bulk_startup():
    global WAKE, LOOP
    with db() as c:
        c.execute("PRAGMA journal_mode=WAL")  # readers (result pages) don't wait for the worker's writes
        c.executescript(SCHEMA)
        # film details from ПоискКино (added later): per job counters and a per-film state
        have = {r["name"] for r in c.execute("PRAGMA table_info(bulk_jobs)")}
        for col in ("details", "details_done", "details_found", "details_requests"):
            if col not in have:
                c.execute(f"ALTER TABLE bulk_jobs ADD COLUMN {col} INTEGER NOT NULL DEFAULT 0")
        if "det" not in {r["name"] for r in c.execute("PRAGMA table_info(bulk_items)")}:
            c.execute("ALTER TABLE bulk_items ADD COLUMN det INTEGER")  # NULL = to look up, 1 = known/found, 2 = not found
    WAKE = asyncio.Event()
    LOOP = asyncio.get_running_loop()
    t = asyncio.create_task(_worker())
    _TASKS.add(t)
    WAKE.set()  # resume jobs that were running before a restart


def _wake():
    # endpoints run in worker threads; asyncio.Event must be set from the loop's own thread
    if WAKE is not None and LOOP is not None:
        LOOP.call_soon_threadsafe(WAKE.set)


# ---------------------------------------------------------------- worker

async def _worker():
    while True:
        try:
            WAKE.clear()
            with db() as c:
                r = c.execute("SELECT id FROM bulk_jobs WHERE status='running' ORDER BY created_at LIMIT 1").fetchone()
            if not r:
                await WAKE.wait()
                continue
            await _process(r["id"])
        except Exception:  # noqa: BLE001 - keep the worker alive whatever happens
            log.exception("bulk worker error")
            await asyncio.sleep(5)


async def _process(job_id: str):
    while True:
        # settings are re-read every BATCHES_PER_CLIENT batches, so token / proxy / concurrency changes apply mid-job
        s = get_settings()
        async with VbClient(s) as vb:
            if not await _process_some(job_id, s, vb):
                return


async def _process_some(job_id: str, s: dict, vb: VbClient) -> bool:
    """Runs a few batches over one connection; False when the job has nothing more to do now."""
    for _ in range(BATCHES_PER_CLIENT):
        with db() as c:
            job = c.execute("SELECT status, refresh, details FROM bulk_jobs WHERE id=?", (job_id,)).fetchone()
            if not job or job["status"] != "running":
                return False
            rows = c.execute(
                "SELECT seq, kinopoisk_id, det FROM bulk_items WHERE job_id=? AND state='pending' ORDER BY seq LIMIT ?",
                (job_id, BATCH)).fetchall()
        if not rows:
            with db() as c:
                c.execute("UPDATE bulk_jobs SET status='done', finished_at=?, message=NULL "
                          "WHERE id=? AND status='running'", (int(time.time()), job_id))
            return False

        if job["details"] and any(r["det"] is None for r in rows) and not await _load_details(job_id, s):
            return False  # paused: ПоискКино refused (daily limit, token…)

        sem = asyncio.Semaphore(max(1, int(s.get("concurrency") or 5)))
        # cache: one read and one write per batch instead of two connections per film
        cached = {} if job["refresh"] else vb_cache_read(s, [r["kinopoisk_id"] for r in rows])
        fresh = {}

        async def one(seq, kp_id):
            if kp_id in cached:
                return seq, cached[kp_id], None
            async with sem:
                try:
                    res = await vb_lookup(vb, s, kp_id, use_cache=False, store=False)
                    fresh[kp_id] = res
                    return seq, res, None
                except FatalApiError as e:
                    return seq, None, e
                except Exception as e:  # noqa: BLE001
                    return seq, None, str(e)

        t0 = time.monotonic()
        results = await asyncio.gather(*(one(r["seq"], r["kinopoisk_id"]) for r in rows))
        spent = time.monotonic() - t0

        fatal = next((err for _, _, err in results if isinstance(err, FatalApiError)), None)
        if fatal:
            with db() as c:
                c.execute("UPDATE bulk_jobs SET status='error', message=? WHERE id=?", (str(fatal), job_id))
            return False

        ok_rows, err_rows, in_db = [], [], 0
        for seq, res, err in results:
            if err is not None:
                err_rows.append((str(err)[:300], job_id, seq))
                continue
            in_db += 1 if res["in_db"] else 0
            ok_rows.append((
                1 if res["in_db"] else 0, res["videos"], res.get("title_ru") or res.get("title_en"),
                str(res["year"]) if res.get("year") else None, res.get("kind"),
                json.dumps(res["translators"], ensure_ascii=False), json.dumps(res["qualities"]),
                json.dumps(res["blocked"]), res.get("last_update"), job_id, seq,
            ))
        vb_cache_write(s, fresh)
        with db() as c:
            c.executemany(
                "UPDATE bulk_items SET state='done', in_db=?, videos=?, title=?, year=?, kind=?, translators=?, "
                "qualities=?, blocked=?, last_update=?, error=NULL WHERE job_id=? AND seq=?", ok_rows)
            c.executemany("UPDATE bulk_items SET state='error', error=? WHERE job_id=? AND seq=?", err_rows)
            c.execute("UPDATE bulk_jobs SET done=done+?, in_db=in_db+?, errors=errors+?, active_seconds=active_seconds+? "
                      "WHERE id=?", (len(rows), in_db, len(err_rows), spent, job_id))
            # the video DB looks down: a whole batch failed -> pause instead of burning through the list
            if len(err_rows) == len(rows) and len(rows) >= 20:
                c.execute("UPDATE bulk_jobs SET status='paused', message=? WHERE id=? AND status='running'",
                          (f"Приостановлено: вся последняя пачка ({len(rows)}) завершилась ошибкой. "
                           f"Пример: {err_rows[0][0]}", job_id))
        await asyncio.sleep(0)  # let API requests in between batches
    return True


# ---------------------------------------------------------------- jobs API

def known_film_ids(ids: list[int]) -> set[int]:
    """Films whose details the app already has (from Kinopoisk or ПоискКино): no request needed for them."""
    out: set[int] = set()
    with db() as c:
        for i in range(0, len(ids), 500):
            chunk = ids[i:i + 500]
            out |= {r[0] for r in c.execute(
                f"SELECT id FROM kp_films WHERE name IS NOT NULL AND pk_full=1 AND id IN ({','.join('?' * len(chunk))})",
                chunk)}
    return out


def detail_requests(ids: list[int]) -> tuple[int, int]:
    """(films that need a lookup, ПоискКино requests for them): one request covers up to 250 films."""
    lo, hi = PK_ID_RANGE
    need = [i for i in ids if lo <= i <= hi]
    need = [i for i in need if i not in known_film_ids(need)]
    return len(need), math.ceil(len(need) / PK_PAGE_SIZE)


def pk_used_today() -> int:
    with db() as c:
        return c.execute("SELECT COALESCE(SUM(count), 0) FROM kp_usage WHERE day=? AND endpoint LIKE 'pk:%'",
                         (msk_today(),)).fetchone()[0]


async def _load_details(job_id: str, s: dict) -> bool:
    """Film details for the next films of a job: up to 250 films a request; known films cost nothing.
    False when ПоискКино refused and the job was paused."""
    with db() as c:
        chunk = c.execute("SELECT seq, kinopoisk_id FROM bulk_items WHERE job_id=? AND det IS NULL ORDER BY seq LIMIT ?",
                          (job_id, PK_PAGE_SIZE)).fetchall()
    ids = list(dict.fromkeys(r["kinopoisk_id"] for r in chunk))
    known = known_film_ids(ids)
    lo, hi = PK_ID_RANGE
    ask = [i for i in ids if i not in known and lo <= i <= hi]
    found, requests = set(), 0
    if ask:
        try:
            async with httpx.AsyncClient(timeout=60) as client:
                data = await pk_get(client, s, PK_MOVIE_PATH, {"id": ask, "limit": PK_PAGE_SIZE, "page": 1,
                                                               "selectFields": PK_DETAIL_FIELDS}, use_cache=False, store=False)
            requests = 1
        except (ApiError, httpx.HTTPError) as e:
            with db() as c:
                c.execute("UPDATE bulk_jobs SET status='paused', message=? WHERE id=? AND status='running'",
                          (f"Данные о фильмах (ПоискКино): {e}. Устраните причину и нажмите «Продолжить»: суточный лимит "
                           f"обновляется в полночь по Москве, токен меняется в «Настройках». Или запустите проверку "
                           f"без загрузки данных.", job_id))
            return False
        items = [pk_item(d, 0) for d in data.get("docs") or [] if d.get("id")]
        save_kp_films(items)
        found = {it["kinopoisk_id"] for it in items}
    ok = known | found
    with db() as c:
        c.executemany("UPDATE bulk_items SET det=? WHERE job_id=? AND seq=?",
                      [(1 if r["kinopoisk_id"] in ok else 2, job_id, r["seq"]) for r in chunk])
        c.execute("UPDATE bulk_jobs SET details_done=details_done+?, details_found=details_found+?, "
                  "details_requests=details_requests+? WHERE id=?",
                  (len(chunk), sum(1 for r in chunk if r["kinopoisk_id"] in ok), requests, job_id))
    return True


class BulkReq(BaseModel):
    text: str = ""
    site: Optional[str] = None  # also take every kinopoisk_id of this site from our list
    sites: list[str] = []       # same, for several sites (films on several of them are checked once)
    refresh: bool = False
    details: bool = False       # also load each film's details (genres, countries, ratings…) from ПоискКино


def site_film_ids(sites: list[str]) -> list[int]:
    """Kinopoisk ids of all films on the given sites, without duplicates, in the order they were added."""
    out: list[int] = []
    with db() as c:
        for i in range(0, len(sites), 500):
            chunk = sites[i:i + 500]
            out += [r[0] for r in c.execute(
                f"SELECT kinopoisk_id FROM entries WHERE site IN ({','.join('?' * len(chunk))}) ORDER BY id", chunk)]
    return list(dict.fromkeys(out))


def _plural(n: int, one: str, few: str, many: str) -> str:
    m10, m100 = n % 10, n % 100
    return one if m10 == 1 and m100 != 11 else few if 2 <= m10 <= 4 and not 12 <= m100 <= 14 else many


def _job_out(r) -> dict:
    j = dict(r)
    speed = j["done"] / j["active_seconds"] if j["active_seconds"] > 0 else None
    j["speed"] = round(speed, 1) if speed else None
    left = j["total"] - j["done"]
    j["eta_seconds"] = int(left / speed) if speed and left > 0 and j["status"] in ("running", "paused") else None
    return j


@router.post("/api/bulk")
def create_job(req: BulkReq):
    ids = [int(x) for x in re.findall(r"\d+", req.text or "")]
    parts = []
    if ids:
        parts.append(f"список ID ({len(set(ids))})")
    sites = list(dict.fromkeys(x.strip() for x in [*(req.sites or []), req.site or ""] if x and x.strip()))
    if sites:
        site_ids = site_film_ids(sites)
        if not site_ids:
            raise HTTPException(400, "У выбранных сайтов нет сохранённых записей")
        ids += site_ids
        if len(sites) == 1:
            parts.append(f"сайт {sites[0]} ({len(site_ids)})")
        elif len(sites) <= 3:
            parts.append(f"сайты {', '.join(sites)} ({len(site_ids)} {_plural(len(site_ids), 'фильм', 'фильма', 'фильмов')})")
        else:
            parts.append(f"{len(sites)} {_plural(len(sites), 'сайт', 'сайта', 'сайтов')} "
                         f"({len(site_ids)} {_plural(len(site_ids), 'фильм', 'фильма', 'фильмов')})")
    ids = list(dict.fromkeys(i for i in ids if i > 0))
    if not ids:
        raise HTTPException(400, "Не указано ни одного ID Кинопоиска")
    if len(ids) > MAX_IDS:
        raise HTTPException(400, f"Не больше {MAX_IDS:,} ID за одну проверку".replace(",", " "))
    if req.details and not get_settings()["pk_token"]:
        raise HTTPException(400, "Для загрузки данных о фильмах нужен токен ПоискКино (Настройки) — или снимите галочку")
    job_id = uuid.uuid4().hex[:12]
    with db() as c:
        c.execute("INSERT INTO bulk_jobs(id, created_at, status, source, refresh, total, details) VALUES (?,?,?,?,?,?,?)",
                  (job_id, int(time.time()), "running", (lambda t: t[:1].upper() + t[1:])(" + ".join(parts)), 1 if req.refresh else 0, len(ids), 1 if req.details else 0))
        c.executemany("INSERT INTO bulk_items(job_id, seq, kinopoisk_id) VALUES (?,?,?)",
                      ((job_id, i + 1, kid) for i, kid in enumerate(ids)))
    _wake()
    return get_job(job_id)


class SitesReq(BaseModel):
    sites: list[str] = []
    text: str = ""


@router.post("/api/bulk/preview")
def preview_sites(req: SitesReq):
    """What a check of these IDs + sites would cover (each film counted once), and what loading details would cost."""
    sites = [x for x in dict.fromkeys(req.sites) if x]
    rows = 0
    with db() as c:
        for i in range(0, len(sites), 500):
            chunk = sites[i:i + 500]
            rows += c.execute(f"SELECT COUNT(*) FROM entries WHERE site IN ({','.join('?' * len(chunk))})", chunk).fetchone()[0]
    text_ids = [int(x) for x in re.findall(r"\d+", req.text or "")]
    ids = list(dict.fromkeys(i for i in [*text_ids, *(site_film_ids(sites) if sites else [])] if i > 0))
    need, requests = detail_requests(ids)
    return {"sites": len(sites), "films": len(ids), "site_films": len(site_film_ids(sites)) if sites else 0, "rows": rows,
            "details_needed": need, "details_requests": requests, "pk_used_today": pk_used_today(),
            "pk_token_set": bool(get_settings()["pk_token"])}


@router.get("/api/bulk")
def list_jobs():
    with db() as c:
        jobs = [_job_out(r) for r in c.execute("SELECT * FROM bulk_jobs ORDER BY created_at DESC LIMIT 50")]
    # the worker runs one job at a time, oldest first; the other running ones are waiting their turn
    running = [j for j in jobs if j["status"] == "running"]
    for j in running[:-1]:
        j["queued"] = True
        j["eta_seconds"] = None
    return jobs


@router.get("/api/bulk/{job_id}")
def get_job(job_id: str):
    with db() as c:
        r = c.execute("SELECT * FROM bulk_jobs WHERE id=?", (job_id,)).fetchone()
    if not r:
        raise HTTPException(404, "Проверка не найдена")
    return _job_out(r)


def _set_status(job_id: str, allowed_from: tuple, to: str, extra_sql: str = "", args: tuple = ()):
    job = get_job(job_id)
    if job["status"] not in allowed_from:
        raise HTTPException(400, f"Нельзя: проверка в состоянии «{job['status']}»")
    with db() as c:
        c.execute(f"UPDATE bulk_jobs SET status=?, message=NULL{extra_sql} WHERE id=?", (to, *args, job_id))
    if to == "running":
        _wake()
    return get_job(job_id)


@router.post("/api/bulk/{job_id}/pause")
def pause_job(job_id: str):
    return _set_status(job_id, ("running",), "paused")


@router.post("/api/bulk/{job_id}/resume")
def resume_job(job_id: str):
    return _set_status(job_id, ("paused", "error", "cancelled"), "running", ", finished_at=NULL")


@router.post("/api/bulk/{job_id}/cancel")
def cancel_job(job_id: str):
    return _set_status(job_id, ("running", "paused", "error"), "cancelled", ", finished_at=?", (int(time.time()),))


@router.post("/api/bulk/{job_id}/retry-errors")
def retry_errors(job_id: str):
    get_job(job_id)
    with db() as c:
        n = c.execute("UPDATE bulk_items SET state='pending', error=NULL WHERE job_id=? AND state='error'",
                      (job_id,)).rowcount
        c.execute("UPDATE bulk_jobs SET done=done-?, errors=0, status='running', finished_at=NULL, message=NULL "
                  "WHERE id=?", (n, job_id))
    _wake()
    return get_job(job_id)


@router.delete("/api/bulk/{job_id}")
def delete_job(job_id: str):
    with db() as c:
        c.execute("DELETE FROM bulk_items WHERE job_id=?", (job_id,))
        n = c.execute("DELETE FROM bulk_jobs WHERE id=?", (job_id,)).rowcount
    return {"deleted": n}


# ---------------------------------------------------------------- results

def age_label(v) -> str:
    """Kinopoisk age rating "age18" -> "18+"."""
    return f"{str(v)[3:]}+" if v and str(v).startswith("age") else (v or "")


KP_TYPES = {"FILM": "Фильм", "TV_SERIES": "Сериал", "MINI_SERIES": "Мини-сериал", "TV_SHOW": "ТВ-шоу", "VIDEO": "Видео"}
STATUSES = ("gap", "added", "nodb", "broken", "error", "pending")
STATUS_LABELS = {"gap": "Есть в базе, нет на сайте", "added": "Уже добавлен", "nodb": "Нет в базе",
                 "broken": "На сайте, но нет в базе", "error": "Ошибка проверки", "pending": "Ожидает"}


def _query(job_id: str, site: str, q: str):
    """SQL (without status filter) yielding items with their computed status `st`, plus its parameters."""
    params: list = []
    on_site = "EXISTS (SELECT 1 FROM entries e WHERE e.kinopoisk_id = i.kinopoisk_id"
    if site:
        on_site += " AND e.site = ?"
        params.append(site)
    on_site += ")"
    inner = (f"SELECT i.*, {on_site} AS on_site, f.name AS kp_name, f.name_orig AS kp_name_orig, f.year AS kp_year, "
             f"f.type AS kp_type, f.rating_kp, f.rating_imdb, f.genres AS kp_genres, f.countries AS kp_countries, "
             f"f.imdb_id, f.description, f.age_limit, f.duration, f.poster_small, f.poster_url, f.directors, f.actors "
             f"FROM bulk_items i LEFT JOIN kp_films f ON f.id = i.kinopoisk_id WHERE i.job_id = ?")
    params.append(job_id)
    q = (q or "").strip()
    if q:
        inner += (" AND (instr(CAST(i.kinopoisk_id AS TEXT), ?) > 0 OR instr(ci(i.title), ?) > 0"
                  " OR instr(ci(f.name), ?) > 0 OR instr(ci(f.name_orig), ?) > 0)")
        params += [q, fold(q), fold(q), fold(q)]
    sql = (f"SELECT *, CASE WHEN state = 'pending' THEN 'pending' WHEN state = 'error' THEN 'error' "
           f"WHEN in_db = 1 THEN (CASE WHEN on_site THEN 'added' ELSE 'gap' END) "
           f"ELSE (CASE WHEN on_site THEN 'broken' ELSE 'nodb' END) END AS st FROM ({inner})")
    return sql, params


def _item_out(r, sites: dict) -> dict:
    loads = lambda v: json.loads(v) if v else []  # noqa: E731
    return {
        "seq": r["seq"], "kinopoisk_id": r["kinopoisk_id"], "name": r["kp_name"] or r["title"],
        "name_orig": r["kp_name_orig"], "year": r["kp_year"] or r["year"], "st": r["st"],
        "kp_type": r["kp_type"], "rating_kp": r["rating_kp"], "rating_imdb": r["rating_imdb"],
        "genres": loads(r["kp_genres"]), "countries": loads(r["kp_countries"]),
        "imdb_id": r["imdb_id"], "description": r["description"], "age_limit": r["age_limit"],
        "duration": r["duration"], "poster_small": r["poster_small"], "poster_url": r["poster_url"],
        "directors": loads(r["directors"]), "actors": loads(r["actors"]),
        "error": r["error"], "sites": sites.get(r["kinopoisk_id"], []),
        "vb": None if r["state"] != "done" else {
            "in_db": bool(r["in_db"]), "videos": r["videos"] or 0, "translators": loads(r["translators"]),
            "qualities": loads(r["qualities"]), "blocked": loads(r["blocked"]), "kind": r["kind"],
        },
    }


@router.get("/api/bulk/{job_id}/items")
def job_items(job_id: str, site: str = "", status: str = "", q: str = "", offset: int = 0, limit: int = 100):
    get_job(job_id)
    sql, params = _query(job_id, site, q)
    limit = max(1, min(limit, PAGE_MAX))
    with db() as c:
        counts = {r[0]: r[1] for r in c.execute(f"SELECT st, COUNT(*) FROM ({sql}) GROUP BY st", params)}
        where, wparams = ("WHERE st = ?", [status]) if status in STATUSES else ("", [])
        rows = c.execute(f"SELECT * FROM ({sql}) {where} ORDER BY seq LIMIT ? OFFSET ?",
                         params + wparams + [limit, max(0, offset)]).fetchall()
    sites = sites_for([r["kinopoisk_id"] for r in rows])
    total = counts.get(status, 0) if status in STATUSES else sum(counts.values())
    return {"total": total, "counts": counts, "items": [_item_out(r, sites) for r in rows]}


def _filtered_rows(job_id: str, site: str, status: str, q: str):
    """Streams all matching rows in input order, 2000 at a time, with their sites."""
    sql, params = _query(job_id, site, q)
    where, wparams = ("WHERE st = ?", [status]) if status in STATUSES else ("", [])
    with db() as c:
        cur = c.execute(f"SELECT * FROM ({sql}) {where} ORDER BY seq", params + wparams)
        while True:
            chunk = cur.fetchmany(2000)
            if not chunk:
                return
            yield chunk, sites_for([r["kinopoisk_id"] for r in chunk])


@router.get("/api/bulk/{job_id}/export.csv")
def export_csv(job_id: str, site: str = "", status: str = "", q: str = ""):
    get_job(job_id)

    def gen():
        buf = io.StringIO()
        w = csv.writer(buf, delimiter=";")
        w.writerow(["№", "kinopoisk_id", "Название", "Оригинальное название", "Год", "Рейтинг КП", "Рейтинг IMDb",
                    "Тип", "Жанры", "Страны", "IMDb ID", "Возраст", "Длительность, мин", "Описание", "Постер (малый)", "Постер",
                    "В базе", "Переводов", "Качество", "Переводы", "Гео-блок", "Наши сайты",
                    "Статус", "Ошибка", "Режиссёр", "Актёры"])
        yield "﻿" + buf.getvalue()
        for chunk, sites in _filtered_rows(job_id, site, status, q):
            buf = io.StringIO()
            w = csv.writer(buf, delimiter=";")
            for r in chunk:
                it = _item_out(r, sites)
                vb = it["vb"] or {}
                w.writerow([it["seq"], it["kinopoisk_id"], it["name"] or "", it["name_orig"] or "", it["year"] or "",
                            it["rating_kp"] or "", it["rating_imdb"] or "", KP_TYPES.get(it["kp_type"], it["kp_type"] or ""),
                            ", ".join(it["genres"]), ", ".join(it["countries"]),
                            it["imdb_id"] or "", age_label(it["age_limit"]), it["duration"] or "", it["description"] or "",
                            it["poster_small"] or "", it["poster_url"] or "",
                            "" if not it["vb"] else (1 if vb["in_db"] else 0), vb.get("videos", ""),
                            ", ".join(vb.get("qualities", [])), ", ".join(vb.get("translators", [])),
                            ", ".join(vb.get("blocked", [])), ", ".join(s["site"] for s in it["sites"]),
                            STATUS_LABELS[it["st"]], it["error"] or "", ", ".join(it["directors"]), ", ".join(it["actors"])])
            yield buf.getvalue()

    return StreamingResponse(gen(), media_type="text/csv",
                             headers={"Content-Disposition": f"attachment; filename=bulk-{job_id}.csv"})


@router.get("/api/bulk/{job_id}/ids.txt", response_class=PlainTextResponse)
def export_ids(job_id: str, site: str = "", status: str = "", q: str = ""):
    get_job(job_id)
    return "\n".join(str(r["kinopoisk_id"]) for chunk, _ in _filtered_rows(job_id, site, status, q) for r in chunk)
