"""KP Gap Finder: popular Kinopoisk films -> present in video DB (apivb)? -> already on our sites?"""
import asyncio
import base64
import binascii
import csv
import io
import json
import logging
import os
import re
import secrets
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel

from app.soax import SoaxConfigError, VbClient, label as soax_label

DB_PATH = os.getenv("DB_PATH", str(Path(__file__).resolve().parent.parent / "data" / "app.db"))
APP_USER = os.getenv("APP_USER", "admin")
APP_PASSWORD = os.getenv("APP_PASSWORD", "")
STATIC_DIR = Path(__file__).parent / "static"


class _QuietPolling(logging.Filter):
    """Keeps the access log small: successful health checks and the page's background polling
    (version check, job progress) are not logged. Real actions and all errors still are."""
    QUIET = re.compile(r"^/(healthz|api/version|api/bulk|api/bulk/[0-9a-f]+|api/jobs/[0-9a-f]+)$")

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and len(args) >= 5:
            method, path, status = args[1], str(args[2]).split("?", 1)[0], args[4]
            if method == "GET" and self.QUIET.match(path) and str(status).isdigit() and int(status) < 400:
                return False
        return True


logging.getLogger("uvicorn.access").addFilter(_QuietPolling())

DEFAULT_SETTINGS = {
    "kp_token": "",
    "kp_base_url": "https://kinopoiskapiunofficial.tech",
    # ПоискКино (poiskkino.dev, ex kinopoisk.dev): source of the «Подборки» mode
    "pk_token": "",
    "pk_base_url": "https://api.poiskkino.dev",
    "vb_token": "",
    "vb_base_url": "https://apivb.com",
    "extra1_label": "URL",
    "extra2_label": "Название",
    "extra3_label": "Примечание",
    "cache_hours": "24",
    "concurrency": "5",
    # optional SOAX proxy, video database only (app/soax.py)
    "soax_enabled": "0",
    "soax_key": "",
    "soax_format": "current",
    "soax_network": "res",
    "soax_package_id": "",
    "soax_country": "kz",
    "soax_host": "proxy.soax.com",
    "soax_port": "",
}
SECRET_KEYS = {"kp_token", "pk_token", "vb_token", "soax_key"}

# «Подборки» come from ПоискКино (poiskkino.dev): ~300 Kinopoisk collections in
# categories (Критика, Премии, Жанры…). GET /v1.4/list is the catalogue; the
# films of one collection come from GET /v1.4/movie?lists=<slug>.
PK_LIST_PATH = "/v1.4/list"
PK_MOVIE_PATH = "/v1.4/movie"
PK_PAGE_SIZE = 250            # the API's maximum per page
PK_MAX_PAGE = 10              # demo/free plan: only the first 10 pages of any query
PK_ID_RANGE = (250, 99_999_999)   # /v1.4/movie?id=…: one id outside this range makes the whole request fail
# fields a bulk check asks for: smaller answers, and IMDb ID / premiere, which the default answer leaves out
PK_DETAIL_FIELDS = ["id", "name", "alternativeName", "enName", "year", "type", "isSeries", "rating", "genres", "countries",
                    "poster", "ageRating", "premiere", "externalId", "description", "shortDescription",
                    "movieLength", "seriesLength", "persons"]
PK_TOP_ACTORS = 10            # actors kept per film, in Kinopoisk's order (all directors are kept)
PK_DAILY_LIMIT = 200          # free plan: requests per day (shown next to our own count)
PK_CATALOG_TTL = 7 * 24 * 3600
PK_CATEGORY_ORDER = ["Фильмы", "Сериалы", "Жанры", "Критика", "Премии", "Сборы",
                     "Онлайн-кинотеатр", "Направления", "Годы", "Страны"]
PK_SLUG = re.compile(r"[\w.\-]{1,100}")

# ---------------------------------------------------------------- database

def init_db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with db() as c:
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);
            CREATE TABLE IF NOT EXISTS entries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                site TEXT NOT NULL,
                kinopoisk_id INTEGER NOT NULL,
                type TEXT NOT NULL,
                extra1 TEXT, extra2 TEXT, extra3 TEXT,
                created_at INTEGER NOT NULL,
                UNIQUE(site, kinopoisk_id)
            );
            CREATE INDEX IF NOT EXISTS idx_entries_kp ON entries(kinopoisk_id);
            CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, data TEXT, fetched_at INTEGER);
            CREATE INDEX IF NOT EXISTS idx_cache_fetched ON cache(fetched_at);
            -- every film seen in a Kinopoisk response; enriches bulk-check results for free
            CREATE TABLE IF NOT EXISTS kp_films (
                id INTEGER PRIMARY KEY, name TEXT, name_orig TEXT, year TEXT, type TEXT,
                rating_kp REAL, rating_imdb REAL, genres TEXT, countries TEXT, updated_at INTEGER,
                imdb_id TEXT, description TEXT, age_limit TEXT, duration INTEGER, poster_small TEXT, poster_url TEXT,
                directors TEXT, actors TEXT, pk_full INTEGER
            );
            -- where each Top query stopped, so the next run can continue from the following page
            CREATE TABLE IF NOT EXISTS top_progress (
                key TEXT PRIMARY KEY, last_page INTEGER NOT NULL, total_pages INTEGER, updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS kp_usage (day TEXT, endpoint TEXT, count INTEGER NOT NULL DEFAULT 0,
                                                 PRIMARY KEY (day, endpoint));
            -- finished «Топ фильмов» checks, kept so each can be reopened or downloaded later
            CREATE TABLE IF NOT EXISTS top_saved (
                id TEXT PRIMARY KEY, label TEXT NOT NULL, mode TEXT NOT NULL, query TEXT NOT NULL,
                first_page INTEGER, last_page INTEGER, total_pages INTEGER,
                items TEXT NOT NULL, count INTEGER NOT NULL, gap INTEGER NOT NULL,
                created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_top_saved_updated ON top_saved(updated_at);
            UPDATE settings SET value='Название' WHERE key='extra2_label' AND value='Title';
            UPDATE settings SET value='Примечание' WHERE key='extra3_label' AND value='Note';
            """
        )


def fold(text: str) -> str:
    """Case-insensitive form for search; also treats ё as е."""
    return text.casefold().replace("ё", "е")


@contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA synchronous=NORMAL")  # safe with WAL, much faster commits
    # SQLite's LIKE/lower() only fold ASCII; this folds any alphabet (Cyrillic too) for case-insensitive search
    conn.create_function("ci", 1, lambda v: fold(v) if isinstance(v, str) else v, deterministic=True)
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def clean_base_url(value: str, default: str) -> str:
    """Base URL as the app needs it: "apivb.com", "https://apivb.com/api/videos.json?id_kp=1&token=x"
    and similar pasted endpoint links all become "https://apivb.com" (the app adds the API path itself)."""
    v = re.split(r"[?#]", (value or "").strip(), maxsplit=1)[0]
    if v and "://" not in v:
        v = "https://" + v
    v = re.sub(r"(?<=[^/])/(api|documentation)(/.*)?$", "", v)
    return v.rstrip("/") or default


def get_settings() -> dict:
    s = dict(DEFAULT_SETTINGS)
    with db() as c:
        for r in c.execute("SELECT key, value FROM settings"):
            s[r["key"]] = r["value"]
    for k in ("kp_base_url", "pk_base_url", "vb_base_url"):
        s[k] = clean_base_url(s[k], DEFAULT_SETTINGS[k])  # also repairs values saved before this check existed
    return s


def cache_get(key: str, max_age_s: int):
    with db() as c:
        r = c.execute("SELECT data, fetched_at FROM cache WHERE key=?", (key,)).fetchone()
    if r and time.time() - r["fetched_at"] < max_age_s:
        return json.loads(r["data"])
    return None


def cache_set(key: str, data):
    with db() as c:
        c.execute(
            "INSERT OR REPLACE INTO cache(key, data, fetched_at) VALUES (?,?,?)",
            (key, json.dumps(data, ensure_ascii=False), int(time.time())),
        )


# ---------------------------------------------------------------- auth

PUBLIC_PATHS = {"/healthz"}  # Docker health check: must answer without a password or Traefik drops the container


def _basic_credentials(request: Request) -> Optional[tuple[bytes, bytes]]:
    """Parses the Basic auth header ourselves: FastAPI's HTTPBasic only accepts ASCII,
    which would make passwords with Cyrillic letters impossible."""
    scheme, _, value = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "basic" or not value:
        return None
    try:
        user, sep, password = base64.b64decode(value.strip(), validate=True).partition(b":")
    except (binascii.Error, ValueError):
        return None
    return (user, password) if sep else None


def auth(request: Request):
    """HTTP Basic auth for every route (pages, API, docs) when APP_PASSWORD is set."""
    if not APP_PASSWORD or request.url.path in PUBLIC_PATHS:
        return
    creds = _basic_credentials(request)
    ok = False
    if creds:
        # browsers send UTF-8 (we ask for it via charset="UTF-8"); some older clients use Latin-1
        for enc in ("utf-8", "latin-1"):
            try:
                user_ok = secrets.compare_digest(creds[0], APP_USER.encode(enc))
                pass_ok = secrets.compare_digest(creds[1], APP_PASSWORD.encode(enc))
            except UnicodeEncodeError:
                continue
            if user_ok and pass_ok:
                ok = True
                break
    if not ok:
        raise HTTPException(401, "Требуется авторизация",
                            headers={"WWW-Authenticate": 'Basic realm="KP Gap Finder", charset="UTF-8"'})


# FastAPI's built-in docs routes would bypass the auth dependency, so they are disabled here
# and re-added below as ordinary (protected) routes. /docs is our Russian user guide.
app = FastAPI(title="KP Gap Finder", dependencies=[Depends(auth)], docs_url=None, redoc_url=None, openapi_url=None)
README_PATH = Path(__file__).resolve().parent.parent / "README.md"
if not APP_PASSWORD:
    logging.getLogger("uvicorn.error").warning(
        "APP_PASSWORD is not set: the app is open to anyone who can reach it (fine on 127.0.0.1, not on a server)")


@app.get("/api/openapi.json", include_in_schema=False)
def openapi_schema():
    return app.openapi()


@app.get("/api/docs", include_in_schema=False)
def api_reference():
    return get_swagger_ui_html(openapi_url="/api/openapi.json", title="KP Gap Finder — API")


KP_FILM_EXTRA_COLUMNS = {"imdb_id": "TEXT", "description": "TEXT", "age_limit": "TEXT", "duration": "INTEGER",
                         "poster_small": "TEXT", "poster_url": "TEXT",
                         # NULL = people never asked for (Kinopoisk lists have none); "[]" = asked, none listed
                         "directors": "TEXT", "actors": "TEXT",
                         "pk_full": "INTEGER"}  # 1 = full details (with people) received from ПоискКино
KP_FILM_DROPPED_COLUMNS = ("cover_url", "logo_url")  # of the images, only poster links are kept (for CSV)


@app.on_event("startup")
def _startup():
    init_db()
    with db() as c:
        have = {r["name"] for r in c.execute("PRAGMA table_info(kp_films)")}
        missing = [k for k in KP_FILM_EXTRA_COLUMNS if k not in have]
        for col in missing:
            c.execute(f"ALTER TABLE kp_films ADD COLUMN {col} {KP_FILM_EXTRA_COLUMNS[col]}")
        for col in KP_FILM_DROPPED_COLUMNS:
            if col in have:
                c.execute(f"ALTER TABLE kp_films DROP COLUMN {col}")
        for col in ("poster_small", "poster_url"):  # placeholders stored before poster_link() existed
            c.execute(f"UPDATE kp_films SET {col}=NULL WHERE {col} LIKE '%no-poster%'")
        # countries stored before COUNTRY_ALIASES existed: rewrite them with our sites' names
        for fid, cn in c.execute("SELECT id, countries FROM kp_films WHERE countries IS NOT NULL").fetchall():
            old = json.loads(cn or "[]")
            new = site_countries(old)
            if new != old:
                c.execute("UPDATE kp_films SET countries=? WHERE id=?", (json.dumps(new, ensure_ascii=False), fid))
    backfill_kp_films(force=bool(missing))


def backfill_kp_films(force: bool = False):
    """Fill kp_films from Kinopoisk pages already in the cache (no API requests).
    Runs once on an empty table, and again after new columns were added."""
    with db() as c:
        if not force and c.execute("SELECT 1 FROM kp_films LIMIT 1").fetchone():
            return
        pages = [r["data"] for r in c.execute("SELECT data FROM cache WHERE key LIKE 'kp:%'")]
    items = []
    for data in pages:
        try:
            for f in (json.loads(data) or {}).get("items") or []:
                if f.get("kinopoiskId"):
                    items.append(kp_item(f, 0))
        except (ValueError, AttributeError):
            continue
    save_kp_films(items)


@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-cache"})  # always revalidate after updates


@app.get("/favicon.svg", include_in_schema=False)
@app.get("/favicon.ico", include_in_schema=False)
def favicon():
    return FileResponse(STATIC_DIR / "favicon.svg", media_type="image/svg+xml",
                        headers={"Cache-Control": "public, max-age=86400"})


@app.get("/docs")
def docs_page():
    return FileResponse(STATIC_DIR / "docs.html", headers={"Cache-Control": "no-cache"})  # always revalidate after updates


@app.get("/api/readme", response_class=PlainTextResponse)
def readme():
    if not README_PATH.exists():
        raise HTTPException(404, "Документация не найдена")
    return README_PATH.read_text(encoding="utf-8")


@app.get("/api/version")
def version():
    """Changes whenever the page or server code changes; open pages compare it to offer a reload."""
    files = list(STATIC_DIR.glob("*.html")) + list(Path(__file__).parent.glob("*.py"))
    return {"version": str(int(max(f.stat().st_mtime for f in files)))}


@app.get("/healthz")
def healthz():
    return {"ok": True}


# ---------------------------------------------------------------- settings

def mask(v: str) -> str:
    return "" if not v else ("•" * 6 + v[-4:])


@app.get("/api/settings")
def read_settings():
    s = get_settings()
    out = {k: (mask(v) if k in SECRET_KEYS else v) for k, v in s.items()}
    out["kp_token_set"] = bool(s["kp_token"])
    out["pk_token_set"] = bool(s["pk_token"])
    out["vb_token_set"] = bool(s["vb_token"])
    out["soax_key_set"] = bool(s["soax_key"])
    return out


@app.put("/api/settings")
def write_settings(payload: dict):
    with db() as c:
        for k, v in payload.items():
            if k not in DEFAULT_SETTINGS:
                continue
            v = "" if v is None else str(v).strip()
            if k in SECRET_KEYS and (v == "" or v.startswith("•")):
                continue  # empty / masked value = keep existing token
            if k.endswith("_base_url"):
                v = clean_base_url(v, DEFAULT_SETTINGS[k])
            c.execute("INSERT OR REPLACE INTO settings(key, value) VALUES (?,?)", (k, v))
    return read_settings()


@app.post("/api/settings/test")
async def test_settings():
    s = get_settings()
    out = {}
    async with httpx.AsyncClient(timeout=20) as client, VbClient(s) as vb:
        try:
            await kp_get(client, s, FILTERS_PATH, {}, use_cache=False)
            out["kp"] = {"ok": True, "message": "API Кинопоиска: подключение работает"}
        except Exception as e:  # noqa: BLE001
            out["kp"] = {"ok": False, "message": str(e)}
        try:
            cat = await pk_catalog(client, s, use_cache=False)
            out["pk"] = {"ok": True, "message": f"ПоискКино: подключение работает (подборок: {len(cat)})"}
        except Exception as e:  # noqa: BLE001
            out["pk"] = {"ok": False, "message": str(e)}
        try:
            r = await vb_lookup(vb, s, 326, use_cache=False)  # 326 = The Shawshank Redemption
            how = f"через {soax_label(s)}" if vb.via_soax else "напрямую"
            out["vb"] = ({"ok": True, "message": f"Видеобаза: подключение работает {how} (тестовый фильм найден)"} if r["in_db"] else
                         {"ok": False, "message": "Видеобаза отвечает, но не нашла тестовый фильм (ID 326), "
                                                  "проверьте токен и базовый URL"})
        except Exception as e:  # noqa: BLE001
            out["vb"] = {"ok": False, "message": str(e)}
    return out


# ---------------------------------------------------------------- external APIs

class ApiError(Exception):
    pass


class FatalApiError(ApiError):
    """Wrong or missing token: retrying other films is pointless, a bulk job must stop."""


async def pk_get(client: httpx.AsyncClient, s: dict, path: str, params: dict, use_cache=True, ttl: int | None = None,
                 store=True):
    """GET from ПоискКино (poiskkino.dev). Same caching as kp_get; every real call is counted
    (free plan: PK_DAILY_LIMIT requests a day)."""
    if not s["pk_token"]:
        raise ApiError("Не указан токен ПоискКино (Настройки)")
    params = {k: v for k, v in params.items() if v not in (None, "")}
    key = "pk:" + s["pk_base_url"] + path + "?" + "&".join(f"{k}={params[k]}" for k in sorted(params))
    if ttl is None:
        ttl = int(float(s.get("cache_hours") or 0) * 3600)
    if use_cache and (hit := cache_get(key, ttl)) is not None:
        return hit
    r = await client.get(f"{s['pk_base_url']}{path}", params=params, headers={"X-API-KEY": s["pk_token"]})
    log_kp_request("pk:" + path)

    def detail() -> str:
        try:
            body = r.json()
            return str(body.get("message") or body.get("error") or "")[:200]
        except ValueError:
            return r.text[:200]

    if r.status_code == 401:
        raise ApiError("ПоискКино: неверный или пустой токен (401)")
    if r.status_code in (402, 403):
        raise ApiError(f"ПоискКино: доступ ограничен ({r.status_code}): {detail() or 'вероятно, исчерпан суточный лимит'}")
    if r.status_code == 429:
        raise ApiError("ПоискКино: слишком много запросов (429), повторите чуть позже")
    if r.status_code >= 400:
        raise ApiError(f"ПоискКино: HTTP {r.status_code}: {detail()}")
    data = r.json()
    if store:  # bulk detail lookups keep their results in kp_films instead of caching ~0.5 MB answers
        cache_set(key, data)
    return data


def pk_visible(lst: dict) -> bool:
    """Every collection with a name (one unnamed technical list is left out)."""
    return bool((lst.get("name") or "").strip())


async def pk_catalog(client: httpx.AsyncClient, s: dict, use_cache=True) -> list[dict]:
    """All ПоискКино collections worth offering (cached for a week): 1–2 requests."""
    out, page, pages = [], 1, 1
    while page <= pages:
        data = await pk_get(client, s, PK_LIST_PATH, {"page": page, "limit": PK_PAGE_SIZE},
                            use_cache, ttl=PK_CATALOG_TTL)
        pages = int(data.get("pages") or 1)
        out += data.get("docs") or []
        page += 1
    order = {c: i for i, c in enumerate(PK_CATEGORY_ORDER)}
    items = [{"slug": d["slug"], "name": (d.get("name") or "").strip(), "category": d.get("category") or "Другое",
              "count": d.get("moviesCount")} for d in out if d.get("slug") and pk_visible(d)]
    items.sort(key=lambda d: (order.get(d["category"], len(order)), d["category"], d["name"].casefold()))
    return items


def kp_cache_key(s: dict, path: str, params: dict) -> str:
    params = {k: v for k, v in params.items() if v not in (None, "")}
    return "kp:" + s["kp_base_url"] + path + "?" + "&".join(f"{k}={params[k]}" for k in sorted(params))


async def kp_get(client: httpx.AsyncClient, s: dict, path: str, params: dict, use_cache=True, ttl: int | None = None):
    if not s["kp_token"]:
        raise ApiError("Не указан токен API Кинопоиска (Настройки)")
    params = {k: v for k, v in params.items() if v not in (None, "")}
    key = kp_cache_key(s, path, params)
    if ttl is None:
        ttl = int(float(s.get("cache_hours") or 0) * 3600)
    if use_cache and (hit := cache_get(key, ttl)) is not None:
        return hit
    r = await client.get(f"{s['kp_base_url']}{path}", params=params, headers={"X-API-KEY": s["kp_token"]})
    if r.status_code not in (401, 402, 429):  # rejected calls do not use up the quota
        log_kp_request(path)
    if r.status_code == 401:
        raise ApiError("Кинопоиск: неверный или пустой токен (401)")
    if r.status_code == 402:
        raise ApiError("Кинопоиск: исчерпан лимит запросов (402)")
    if r.status_code == 429:
        raise ApiError("Кинопоиск: слишком много запросов (429), повторите чуть позже")
    if r.status_code >= 400:
        raise ApiError(f"Кинопоиск: HTTP {r.status_code}: {r.text[:200]}")
    data = r.json()
    cache_set(key, data)
    return data


def summarize_vb(raw) -> dict:
    """apivb videos.json returns a list of video entries (one per translation). Empty list = not in DB."""
    items = raw if isinstance(raw, list) else []
    if isinstance(raw, dict) and isinstance(raw.get("data"), list):
        items = raw["data"]
    translators, qualities, blocked = [], set(), set()
    kind, title_ru, title_en, year, last_added = None, None, None, None, None
    for v in items:
        if not isinstance(v, dict):
            continue
        title_ru = title_ru or v.get("title_ru")
        title_en = title_en or v.get("title_en")
        year = year or v.get("year")
        if v.get("translator") and v["translator"] not in translators:
            translators.append(v["translator"])
        if v.get("quality"):
            qualities.add(v["quality"])
        if isinstance(v.get("block"), list):
            blocked.update(v["block"])
        iframe = v.get("iframe_url") or ""
        if "/serial/" in iframe or v.get("serial_episodes"):
            kind = "serial"
        elif "/movie/" in iframe and not kind:
            kind = "movie"
        d = v.get("update_date") or v.get("added_date")
        if d and (not last_added or d > last_added):
            last_added = d
    return {
        "in_db": len(items) > 0,
        "videos": len(items),
        "translators": translators,
        "qualities": sorted(qualities),
        "blocked": sorted(blocked),
        "kind": kind,
        "title_ru": title_ru,
        "title_en": title_en,
        "year": year,
        "last_update": last_added,
    }


def vb_cache_key(s: dict, kp_id: int) -> str:
    # "vb2": entries written before API errors were recognised (old "vb:" prefix) must not be reused
    return f"vb2:{s['vb_base_url']}:{kp_id}"


def vb_parse(r: httpx.Response) -> list:
    """Video entries from an apivb answer. Only a JSON list is a result ([] = not in the database).
    The API reports its own errors with HTTP 200 and {"code": 5, "text": "Токен не найден"}."""
    try:
        raw = r.json()
    except ValueError:
        raise ApiError(f"Видеобаза: ответ не в формате JSON: {r.text[:120]!r}")
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict):
        text = str(raw.get("text") or raw.get("error") or raw.get("message") or raw)[:200]
        code = f" (код {raw['code']})" if "code" in raw else ""
        err = FatalApiError if "токен" in text.lower() or "token" in text.lower() else ApiError
        raise err(f"Видеобаза: {text}{code}")
    raise ApiError(f"Видеобаза: неожиданный ответ: {r.text[:120]!r}")


def cache_ttl(s: dict) -> int:
    return int(float(s.get("cache_hours") or 0) * 3600)


def vb_cache_read(s: dict, kp_ids: list[int]) -> dict[int, dict]:
    """Fresh cached video-DB results for many films in one query (chunks of 500)."""
    keys = {vb_cache_key(s, k): k for k in kp_ids}
    out: dict[int, dict] = {}
    ttl = cache_ttl(s)
    if not keys or ttl <= 0:
        return out
    key_list = list(keys)
    with db() as c:
        for i in range(0, len(key_list), 500):
            chunk = key_list[i:i + 500]
            for r in c.execute(f"SELECT key, data FROM cache WHERE fetched_at > ? AND key IN ({','.join('?' * len(chunk))})",
                               [int(time.time()) - ttl, *chunk]):
                out[keys[r["key"]]] = json.loads(r["data"])
    return out


def vb_cache_write(s: dict, results: dict[int, dict]):
    """Stores many video-DB results in one transaction."""
    if not results:
        return
    now = int(time.time())
    with db() as c:
        c.executemany("INSERT OR REPLACE INTO cache(key, data, fetched_at) VALUES (?,?,?)",
                      [(vb_cache_key(s, k), json.dumps(v, ensure_ascii=False), now) for k, v in results.items()])


async def vb_lookup(vb: VbClient, s: dict, kp_id: int, use_cache=True, store=True) -> dict:
    """store=False: caller writes the cache itself (bulk jobs do it once per batch)."""
    if not s["vb_token"]:
        raise FatalApiError("Не указан токен видеобазы (Настройки)")
    key = vb_cache_key(s, kp_id)
    ttl = int(float(s.get("cache_hours") or 0) * 3600)
    if use_cache and (hit := cache_get(key, ttl)) is not None:
        return hit
    url = f"{s['vb_base_url']}/api/videos.json"
    last_err = None
    for attempt in range(3):
        try:
            client = vb.current()
        except SoaxConfigError as e:
            raise FatalApiError(f"Прокси SOAX: {e} (Настройки)")
        try:
            r = await client.get(url, params={"id_kp": kp_id, "token": s["vb_token"]})
            if r.status_code in (401, 403):
                raise FatalApiError(f"Видеобаза: доступ запрещён ({r.status_code}), проверьте токен")
            elif r.status_code == 429 or r.status_code >= 500:
                last_err = f"Видеобаза: HTTP {r.status_code}"
                await asyncio.sleep(1.5 * (attempt + 1))
                continue
            elif r.status_code == 404 or 300 <= r.status_code < 400:
                raise FatalApiError(f"Видеобаза: HTTP {r.status_code} по адресу {url}. Если базовый URL в настройках верный "
                                    f"(обычно {DEFAULT_SETTINGS['vb_base_url']}), видеобаза, вероятно, не пускает IP "
                                    + ("прокси: попробуйте другую страну SOAX" if vb.via_soax else "этого сервера: включите прокси SOAX в настройках"))
            elif r.status_code >= 400:
                raise ApiError(f"Видеобаза: HTTP {r.status_code}: {r.text[:200]}")
            else:
                raw = vb_parse(r)
            res = summarize_vb(raw)
            if store:
                cache_set(key, res)
            return res
        except httpx.HTTPError as e:
            if isinstance(e, httpx.ProxyError) and re.match(r"(401|402|403|407)\b", str(e)):
                # the proxy itself refused us: wrong key / package, or no traffic left
                raise FatalApiError(f"Прокси SOAX отклонил подключение ({e}). Проверьте ключ, формат и остаток трафика")
            last_err = f"{'Прокси SOAX' if vb.via_soax else 'Видеобаза'}: {type(e).__name__}"
            if isinstance(e, httpx.ProxyError):
                last_err += f" ({e})"
            vb.rotate(client)
            await asyncio.sleep(1.5 * (attempt + 1))
    raise ApiError(last_err or "Видеобаза: неизвестная ошибка")


# ---------------------------------------------------------------- matching with our sites

def people_json(names) -> Optional[str]:
    """None when the source had no people at all (keeps what is stored), else a JSON list."""
    return None if names is None else json.dumps(list(names), ensure_ascii=False)


def save_kp_films(items: list[dict]):
    """Remember film details from Kinopoisk responses (genres, countries, ratings, titles)."""
    rows = [(it["kinopoisk_id"], it.get("name"), it.get("name_orig"), str(it["year"]) if it.get("year") else None,
             it.get("kp_type"), it.get("rating_kp"), it.get("rating_imdb"),
             json.dumps(it.get("genres") or [], ensure_ascii=False), json.dumps(it.get("countries") or [], ensure_ascii=False),
             int(time.time()), it.get("imdb_id"), it.get("description"), it.get("age_limit"), it.get("duration"),
             it.get("poster_small"), it.get("poster_url"),
             people_json(it.get("directors")), people_json(it.get("actors")), it.get("pk_full"))
            for it in items if it.get("kinopoisk_id")]
    if not rows:
        return
    with db() as c:
        # keep known values when a newer response lacks them (premieres have no ratings, for example)
        c.executemany(
            """INSERT INTO kp_films(id, name, name_orig, year, type, rating_kp, rating_imdb, genres, countries, updated_at,
                                   imdb_id, description, age_limit, duration, poster_small, poster_url, directors, actors,
                                   pk_full)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(id) DO UPDATE SET
                 name=COALESCE(excluded.name, name), name_orig=COALESCE(excluded.name_orig, name_orig),
                 year=COALESCE(excluded.year, year), type=COALESCE(excluded.type, type),
                 rating_kp=COALESCE(excluded.rating_kp, rating_kp), rating_imdb=COALESCE(excluded.rating_imdb, rating_imdb),
                 genres=CASE WHEN excluded.genres='[]' THEN genres ELSE excluded.genres END,
                 countries=CASE WHEN excluded.countries='[]' THEN countries ELSE excluded.countries END,
                 imdb_id=COALESCE(excluded.imdb_id, imdb_id), description=COALESCE(excluded.description, description),
                 age_limit=COALESCE(excluded.age_limit, age_limit), duration=COALESCE(excluded.duration, duration),
                 poster_small=COALESCE(excluded.poster_small, poster_small), poster_url=COALESCE(excluded.poster_url, poster_url),
                 directors=COALESCE(excluded.directors, directors), actors=COALESCE(excluded.actors, actors),
                 pk_full=COALESCE(excluded.pk_full, pk_full),
                 updated_at=excluded.updated_at""", rows)


def sites_for(kp_ids: list[int]) -> dict[int, list[dict]]:
    out: dict[int, list[dict]] = {}
    if not kp_ids:
        return out
    with db() as c:
        for chunk in range(0, len(kp_ids), 500):
            ids = kp_ids[chunk : chunk + 500]
            q = f"SELECT site, kinopoisk_id, type FROM entries WHERE kinopoisk_id IN ({','.join('?' * len(ids))})"
            for r in c.execute(q, ids):
                out.setdefault(r["kinopoisk_id"], []).append({"site": r["site"], "type": r["type"]})
    return out


# ---------------------------------------------------------------- background jobs

JOBS: dict[str, dict] = {}
TASKS: set = set()  # keep references so background tasks are not garbage-collected


def spawn(coro):
    t = asyncio.create_task(coro)
    TASKS.add(t)
    t.add_done_callback(TASKS.discard)


def new_job(kind: str) -> dict:
    # keep memory bounded
    if len(JOBS) > 50:
        for k in sorted(JOBS, key=lambda k: JOBS[k]["created"])[:25]:
            JOBS.pop(k, None)
    job = {"id": uuid.uuid4().hex[:12], "kind": kind, "status": "running", "stage": "", "done": 0, "total": 0,
           "items": [], "errors": [], "created": time.time()}
    JOBS[job["id"]] = job
    return job


async def check_items(job: dict, vb: VbClient, s: dict, items: list[dict], use_cache: bool):
    """items: [{kinopoisk_id, ...kp fields}] -> fills vb + sites."""
    job["stage"] = "Проверка по видеобазе"
    job["total"] = len(items)
    job["done"] = 0
    sem = asyncio.Semaphore(max(1, int(s.get("concurrency") or 5)))
    # one cache read and one cache write for the whole list instead of two DB connections per film
    cached = vb_cache_read(s, [it["kinopoisk_id"] for it in items]) if use_cache else {}
    fresh: dict[int, dict] = {}
    fatal: list[FatalApiError] = []

    async def one(it):
        kp_id = it["kinopoisk_id"]
        if kp_id in cached:
            it["vb"] = cached[kp_id]
            job["done"] += 1
            return
        async with sem:
            try:
                if fatal:
                    return
                it["vb"] = fresh[kp_id] = await vb_lookup(vb, s, kp_id, use_cache=False, store=False)
            except FatalApiError as e:
                fatal.append(e)
            except Exception as e:  # noqa: BLE001
                it["vb"] = None
                it["vb_error"] = str(e)
                if len(job["errors"]) < 20:
                    job["errors"].append(f"{kp_id}: {e}")
            job["done"] += 1

    await asyncio.gather(*(one(it) for it in items))
    vb_cache_write(s, fresh)
    if fatal:
        raise fatal[0]
    site_map = sites_for([it["kinopoisk_id"] for it in items])
    for it in items:
        it["sites"] = site_map.get(it["kinopoisk_id"], [])
        vb = it.get("vb") or {}
        # fill titles for bulk-check ids from the video DB
        it["name"] = it.get("name") or vb.get("title_ru") or vb.get("title_en")
        it["year"] = it.get("year") or vb.get("year")
    return items


# Kinopoisk uses newer names for some countries; our sites (and their exports) use these instead
COUNTRY_ALIASES = {
    "Белоруссия": "Беларусь",
    "Киргизия": "Кыргызстан",
    "Эсватини": "Свазиленд",
    "Северная Македония": "Македония",
    "Кот-д’Ивуар": "Берег Слоновой кости",
}


def site_countries(names) -> list[str]:
    """Country names as our sites spell them: aliases replaced, stray spaces trimmed, no duplicates."""
    out: list[str] = []
    for n in names:
        n = COUNTRY_ALIASES.get(str(n).strip(), str(n).strip())
        if n and n not in out:
            out.append(n)
    return out


def poster_link(url: Optional[str]) -> Optional[str]:
    """Films without a poster get a link to .../no-poster.png, which is a 404: treat it as no link."""
    return None if not url or "no-poster" in url else url


def kp_item(f: dict, rank: int) -> dict:
    return {
        "rank": rank,
        "kinopoisk_id": f.get("kinopoiskId"),
        "name": f.get("nameRu") or f.get("nameEn") or f.get("nameOriginal"),
        "name_orig": f.get("nameOriginal") or f.get("nameEn"),
        "year": f.get("year"),
        "kp_type": f.get("type"),
        "rating_kp": f.get("ratingKinopoisk"),
        "rating_imdb": f.get("ratingImdb"),
        "genres": [g.get("genre") for g in f.get("genres") or [] if g.get("genre")],
        "countries": site_countries(g.get("country") for g in f.get("countries") or [] if g.get("country")),
        "premiere_ru": f.get("premiereRu"),
        "poster_small": poster_link(f.get("posterUrlPreview")),
        "poster_url": poster_link(f.get("posterUrl")),
        "imdb_id": f.get("imdbId"),
        "description": f.get("description"),
        "age_limit": f.get("ratingAgeLimits"),   # e.g. "age18"
        "duration": f.get("duration"),           # minutes (premieres only)
    }


PK_TYPES = {"movie": "FILM", "cartoon": "FILM", "tv-series": "TV_SERIES", "animated-series": "TV_SERIES",
            "mini-series": "MINI_SERIES", "tv-show": "TV_SHOW"}


def people(f: dict, profession: str, limit: Optional[int] = None) -> Optional[list[str]]:
    """Names of a ПоискКино film's people of one profession, in Kinopoisk's order.
    None when the answer carried no people at all (the request did not ask for them)."""
    if "persons" not in f:
        return None
    names: list[str] = []
    for p in f.get("persons") or []:
        name = (p.get("name") or p.get("enName") or "").strip()
        if p.get("enProfession") == profession and name and name not in names:
            names.append(name)
    return names[:limit] if limit else names


def pk_item(f: dict, rank: int) -> dict:
    """A ПоискКино movie in the same shape as kp_item (tables, CSV and the film store read it).
    Collection results carry no premiere, IMDb ID or people: those stay empty."""
    def rating(v):
        try:
            return round(float(v), 1) or None
        except (TypeError, ValueError):
            return None

    r = f.get("rating") or {}
    poster = f.get("poster") or {}
    age = f.get("ageRating")
    premiere_ru = ((f.get("premiere") or {}).get("russia") or "")[:10] or None
    return {
        "rank": rank,
        "kinopoisk_id": f.get("id"),
        "name": f.get("name") or f.get("alternativeName") or f.get("enName"),
        "name_orig": f.get("alternativeName") or f.get("enName"),
        "year": f.get("year"),
        "kp_type": PK_TYPES.get(f.get("type")) or ("TV_SERIES" if f.get("isSeries") else "FILM"),
        "rating_kp": rating(r.get("kp")),
        "rating_imdb": rating(r.get("imdb")),
        "genres": [g.get("name") for g in f.get("genres") or [] if g.get("name")],
        "countries": site_countries(c.get("name") for c in f.get("countries") or [] if c.get("name")),
        "premiere_ru": premiere_ru,
        "poster_small": poster_link(poster.get("previewUrl")),
        "poster_url": poster_link(poster.get("url")),
        "imdb_id": (f.get("externalId") or {}).get("imdb"),
        "description": f.get("description") or f.get("shortDescription"),
        "age_limit": f"age{age}" if age not in (None, "") else None,
        "duration": f.get("movieLength") or f.get("seriesLength"),
        "directors": people(f, "director"),
        "actors": people(f, "actor", PK_TOP_ACTORS),
        "pk_full": 1 if "persons" in f else None,  # asked with PK_DETAIL_FIELDS: description, people… are complete
    }


FILTER_PATH = "/api/v2.2/films"


def filter_params(req: "TopReq", page: int) -> dict:
    """Query for one page of the filter mode (20 films a page)."""
    return {
        "type": req.type, "order": req.order, "genres": req.genre, "countries": req.country,
        "ratingFrom": req.rating_from, "ratingTo": req.rating_to,
        "yearFrom": req.year_from, "yearTo": req.year_to, "keyword": (req.keyword or "").strip(),
        "page": page,
    }


# /api/v2.2/films returns at most 100 films (5 pages of 20), whatever the filter: total says 100 and
# page 6 comes back empty (checked 2026-12-03; it used to be 400 / 20 pages).
FILTER_MAX_PAGE = 5
MAX_PAGES_PER_RUN = 50


def top_key(req: "TopReq") -> Optional[str]:
    """Identifies a paged Top query whatever the page, so its stop point can be remembered."""
    if req.mode == "collection":
        return f"pk-collection:{req.collection}"  # ПоискКино slug (the old KP collection keys are unrelated)
    if req.mode == "filter":
        return "filter:" + json.dumps([req.type, req.order, req.genre, req.country, req.rating_from, req.rating_to,
                                       req.year_from, req.year_to, (req.keyword or "").strip().casefold()], ensure_ascii=False)
    return None  # premieres: one request for the whole month, nothing to continue


def save_top_progress(key: str, start: int, last_page: int, total_pages: Optional[int]):
    """The stop point means "pages 1..N are checked": a run that jumped ahead (from page 10) must not move it."""
    with db() as c:
        r = c.execute("SELECT last_page FROM top_progress WHERE key=?", (key,)).fetchone()
        if start > (r["last_page"] if r else 0) + 1:
            return
        c.execute("""INSERT INTO top_progress(key, last_page, total_pages, updated_at) VALUES (?,?,?,?)
                     ON CONFLICT(key) DO UPDATE SET last_page=MAX(last_page, excluded.last_page),
                       total_pages=excluded.total_pages, updated_at=excluded.updated_at""",
                  (key, last_page, total_pages, int(time.time())))


async def run_top_job(job: dict, req: "TopReq", use_cache: bool):
    s = get_settings()
    try:
        async with httpx.AsyncClient(timeout=25) as client:
            items, seen = [], set()

            def add(raw_items, before=0, conv=kp_item):
                for n, f in enumerate(raw_items or [], before + 1):  # n = position in the source list
                    it = conv(f, n)
                    kid = it.get("kinopoisk_id")
                    if kid and kid not in seen:
                        seen.add(kid)
                        items.append(it)

            last_page, total_pages = None, None

            if req.mode == "premieres":
                job["stage"] = "Загрузка премьер Кинопоиска"
                job["total"] = 1
                data = await kp_get(client, s, "/api/v2.2/films/premieres",
                                    {"year": req.year, "month": req.month}, use_cache)
                add(data.get("items"))
                job["done"] = 1
            else:
                start = max(1, req.start_page)
                max_page = FILTER_MAX_PAGE if req.mode == "filter" else PK_MAX_PAGE
                pages = max(1, min(req.pages, max_page))
                if start > max_page:
                    raise ApiError(f"API Кинопоиска отдаёт не больше {FILTER_MAX_PAGE} страниц фильтра" if req.mode == "filter"
                                   else f"ПоискКино (бесплатный тариф) отдаёт только первые {PK_MAX_PAGE} страниц подборки")
                pages = min(pages, max_page - start + 1)
                job["stage"] = "Загрузка " + ("результатов фильтра Кинопоиска" if req.mode == "filter" else "подборки ПоискКино")
                job["total"] = pages
                for p in range(start, start + pages):
                    try:
                        if req.mode == "filter":
                            data = await kp_get(client, s, FILTER_PATH, filter_params(req, p), use_cache)
                        else:
                            data = await pk_get(client, s, PK_MOVIE_PATH, {
                                "lists": req.collection, "page": p, "limit": PK_PAGE_SIZE,
                                "sortField": "votes.kp", "sortType": "-1",
                                # people, IMDb ID and premiere are not in the default answer
                                "selectFields": PK_DETAIL_FIELDS}, use_cache)
                    except ApiError as e:
                        if p == start:
                            raise
                        # e.g. the daily quota ran out midway: check what is loaded, continue from this page next time
                        loaded = f"страница {start}" if p - 1 == start else f"страницы {start}–{p - 1}"
                        job["note"] = f"Загружено: {loaded}, дальше ошибка: {e}"
                        break
                    pk = req.mode == "collection"
                    total_pages = int(data.get("pages" if pk else "totalPages") or 0) or total_pages
                    page_items = data.get("docs" if pk else "items")
                    if not page_items:
                        if p == start:
                            raise ApiError("На этой странице фильмов нет" + (f": всего страниц {total_pages}" if total_pages else ""))
                        break
                    last_page = p
                    if pk:
                        add(page_items, (p - 1) * PK_PAGE_SIZE, pk_item)
                    else:
                        add(page_items, (p - 1) * 20)
                    job["done"] = p - start + 1
                    if total_pages and p >= total_pages:
                        break
            save_kp_films(items)
            async with VbClient(s) as vb:
                job["items"] = await check_items(job, vb, s, items, use_cache)
            if last_page:  # only after the video-DB check went through: a stopped run must be repeatable
                save_top_progress(top_key(req), start, last_page, total_pages)
            job["saved_id"] = save_top_result(req, job["items"], start if req.mode != "premieres" else None,
                                              last_page, total_pages)
        job["status"] = "done"
    except Exception as e:  # noqa: BLE001
        job["status"] = "error"
        job["errors"].insert(0, str(e))


MONTHS = ["JANUARY", "FEBRUARY", "MARCH", "APRIL", "MAY", "JUNE", "JULY", "AUGUST", "SEPTEMBER", "OCTOBER",
          "NOVEMBER", "DECEMBER"]


class TopReq(BaseModel):
    mode: str = "collection"  # collection | filter | premieres
    collection: str = ""      # ПоискКино collection slug (e.g. theme_dance)
    # saved checks: the page's name for this query, and the saved check a «Продолжить» run adds to
    label: Optional[str] = None
    save_id: Optional[str] = None
    pages: int = 5
    start_page: int = 1
    refresh: bool = False
    # filter mode (/api/v2.2/films): one genre + one country max, 100 results max
    type: str = "ALL"
    order: str = "NUM_VOTE"
    genre: Optional[int] = None
    country: Optional[int] = None
    rating_from: Optional[float] = None
    rating_to: Optional[float] = None
    year_from: Optional[int] = None
    year_to: Optional[int] = None
    keyword: Optional[str] = None
    # premieres mode
    year: Optional[int] = None
    month: Optional[str] = None


@app.get("/api/collections")
async def collections():
    """ПоискКино collections for the «Подборки» picker, grouped by category (cached for a week)."""
    s = get_settings()
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            items = await pk_catalog(client, s)
    except (ApiError, httpx.HTTPError) as e:
        return {"error": str(e) if isinstance(e, ApiError) else f"ПоискКино: {type(e).__name__}",
                "categories": [], "items": []}
    counts: dict[str, int] = {}
    for it in items:
        counts[it["category"]] = counts.get(it["category"], 0) + 1
    return {"error": None, "page_size": PK_PAGE_SIZE, "max_page": PK_MAX_PAGE,
            "categories": [{"name": k, "count": v} for k, v in counts.items()], "items": items}


MSK = timezone(timedelta(hours=3))  # Kinopoisk API daily quota resets at midnight Moscow time


def msk_today() -> str:
    return datetime.now(MSK).strftime("%Y-%m-%d")


ENDPOINT_LABELS = {
    "pk:" + PK_MOVIE_PATH: "Подборки",
    "pk:" + PK_LIST_PATH: "Список подборок",
    "/api/v2.2/films": "Фильтр",
    "/api/v2.2/films/premieres": "Премьеры",
    "/api/v2.2/films/filters": "Списки жанров и стран",
}


def log_kp_request(path: str):
    """Counts real (non-cached) requests this app sent to the Kinopoisk API, per Moscow day."""
    with db() as c:
        c.execute(
            "INSERT INTO kp_usage(day, endpoint, count) VALUES (?,?,1) "
            "ON CONFLICT(day, endpoint) DO UPDATE SET count = count + 1",
            (msk_today(), path),
        )


@app.get("/api/kp/quota")
async def kp_quota():
    """Official usage of the API key (same numbers as the kinopoiskapiunofficial.tech profile)
    plus what this app itself sent today."""
    s = get_settings()
    with db() as c:
        rows = c.execute("SELECT endpoint, count FROM kp_usage WHERE day=? ORDER BY count DESC", (msk_today(),)).fetchall()
    labelled = [{"endpoint": r["endpoint"], "label": ENDPOINT_LABELS.get(r["endpoint"], r["endpoint"]), "count": r["count"]}
                for r in rows]
    app_today = [r for r in labelled if not r["endpoint"].startswith("pk:")]
    pk_today = [r for r in labelled if r["endpoint"].startswith("pk:")]
    out = {"app_today": app_today, "app_today_total": sum(r["count"] for r in app_today), "official": None, "error": None,
           "pk_today": pk_today, "pk_today_total": sum(r["count"] for r in pk_today), "pk_daily_limit": PK_DAILY_LIMIT,
           "pk_token_set": bool(s["pk_token"])}
    if not s["kp_token"]:
        out["error"] = "Не указан токен API Кинопоиска (Настройки)"
        return out
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            r = await client.get(f"{s['kp_base_url']}/api/v1/api_keys/{s['kp_token']}",
                                 headers={"X-API-KEY": s["kp_token"]})
        if r.status_code >= 400:
            out["error"] = f"Кинопоиск: HTTP {r.status_code}"
        else:
            d = r.json()
            out["official"] = {
                "daily_used": (d.get("dailyQuota") or {}).get("used"),
                "daily_limit": (d.get("dailyQuota") or {}).get("value"),
                "total_used": (d.get("totalQuota") or {}).get("used"),
                "total_limit": (d.get("totalQuota") or {}).get("value"),
                "account_type": d.get("accountType"),
            }
    except httpx.HTTPError as e:
        out["error"] = f"Кинопоиск: {type(e).__name__}"
    return out


# country IDs that exist in Kinopoisk's list but find no films (checked 03.12.2026, also on the VPS):
# the same countries are found under their other names, Беларусь (128) and Кыргызстан (65)
FILTER_HIDDEN_COUNTRIES = {
    235,  # Белоруссия
    236,  # Киргизия
}


@app.get("/api/kp/filters")
async def kp_filters():
    """Genre and country ids for the filter mode (cached for a week)."""
    s = get_settings()
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            data = await kp_get(client, s, FILTERS_PATH, {}, True, ttl=FILTERS_TTL)
    except ApiError as e:
        raise HTTPException(502, str(e))
    genres = sorted((g for g in data.get("genres", []) if g.get("genre")), key=lambda g: g["genre"])
    countries = sorted((c for c in data.get("countries", []) if c.get("country") and c.get("id") not in FILTER_HIDDEN_COUNTRIES),
                       key=lambda c: c["country"])
    return {"genres": genres, "countries": countries}


@app.post("/api/jobs/top")
async def start_top(req: TopReq):
    if req.mode not in ("collection", "filter", "premieres"):
        raise HTTPException(400, "Неизвестный режим")
    if req.mode == "collection" and not PK_SLUG.fullmatch(req.collection or ""):
        raise HTTPException(400, "Выберите подборку")
    if req.mode == "filter":
        if req.type not in ("ALL", "FILM", "TV_SERIES", "MINI_SERIES", "TV_SHOW"):
            raise HTTPException(400, "Неизвестный тип")
        if req.order not in ("RATING", "NUM_VOTE", "YEAR"):
            raise HTTPException(400, "Неизвестная сортировка")
    if req.mode == "premieres":
        if not req.year or req.month not in MONTHS:
            raise HTTPException(400, "Для премьер укажите год и месяц")
    job = new_job("top")
    spawn(run_top_job(job, req, not req.refresh))
    return {"id": job["id"]}


@app.post("/api/top/progress")
def top_progress(req: TopReq):
    """Where this query stopped last time (null = never run, or not paged)."""
    with db() as c:
        r = c.execute("SELECT last_page, total_pages, updated_at FROM top_progress WHERE key=?", (top_key(req),)).fetchone()
    if not r:
        return None
    total = r["total_pages"]
    if req.mode == "filter":
        total = min(total or FILTER_MAX_PAGE, FILTER_MAX_PAGE)
    return {"last_page": r["last_page"], "total_pages": total, "updated_at": r["updated_at"],
            "finished": bool(total and r["last_page"] >= total)}


@app.post("/api/top/progress/reset")
def top_progress_reset(req: TopReq):
    with db() as c:
        return {"deleted": c.execute("DELETE FROM top_progress WHERE key=?", (top_key(req),)).rowcount}


class RetryReq(BaseModel):
    ids: list[int]
    save_id: Optional[str] = None  # saved check these films belong to: refreshed with the new results


RETRY_CONCURRENCY = 2  # the video DB answers 503 under load, so failed films are re-asked gently


async def run_retry_job(job: dict, ids: list[int], save_id: Optional[str] = None):
    s = get_settings()
    s["concurrency"] = str(min(RETRY_CONCURRENCY, max(1, int(s.get("concurrency") or 5))))
    try:
        async with VbClient(s) as vb:
            job["items"] = await check_items(job, vb, s, [{"kinopoisk_id": i} for i in ids], use_cache=True)
        if save_id:
            update_saved_items(save_id, job["items"])
        job["status"] = "done"
    except Exception as e:  # noqa: BLE001
        job["status"] = "error"
        job["errors"].insert(0, str(e))


@app.post("/api/jobs/retry")
async def start_retry(req: RetryReq):
    """Re-checks the given films in the video DB only: no Kinopoisk requests."""
    ids = list(dict.fromkeys(i for i in req.ids if i > 0))
    if not ids or len(ids) > 1000:
        raise HTTPException(400, "Укажите от 1 до 1000 фильмов")
    job = new_job("retry")
    spawn(run_retry_job(job, ids, req.save_id))
    return {"id": job["id"]}


class PeopleReq(BaseModel):
    ids: list[int]
    save_id: Optional[str] = None  # saved check these films belong to: gets the details too


# what «Дополнить данные о фильмах» may fill in; a value already in the table is never replaced
DETAIL_KEYS = ["description", "age_limit", "duration", "rating_kp", "rating_imdb", "kp_type", "imdb_id",
               "premiere_ru", "directors", "actors"]


def fill_empty(item: dict, details: dict):
    for k in DETAIL_KEYS:
        if item.get(k) in (None, "") and details.get(k) not in (None, ""):
            item[k] = details[k]
    item["pk_full"] = 1  # asked: the button does not offer this film again


def update_saved_details(save_id: str, details: dict[int, dict]):
    """Details filled in later («Фильтр», «Премьеры») are written into the saved check too."""
    with db() as c:
        row = c.execute("SELECT items FROM top_saved WHERE id=?", (save_id,)).fetchone()
        if not row:
            return
        items = json.loads(row["items"])
        for it in items:
            d = details.get(it.get("kinopoisk_id"))
            if d is not None:
                fill_empty(it, d)
        c.execute("UPDATE top_saved SET items=? WHERE id=?", (json.dumps(items, ensure_ascii=False), save_id))


@app.post("/api/top/people")
async def top_details(req: PeopleReq):
    """Description, age rating, duration, ratings, type, IMDb ID, directors and the first actors for films
    whose list lacked them (Kinopoisk's «Фильтр» and «Премьеры»): one ПоискКино request per 250 films;
    films whose full details are already known cost nothing."""
    lo, hi = PK_ID_RANGE
    ids = list(dict.fromkeys(i for i in req.ids if lo <= i <= hi))
    if not ids or len(ids) > 5000:
        raise HTTPException(400, "Укажите от 1 до 5000 фильмов")
    loads = lambda v: json.loads(v) if v else []  # noqa: E731
    details: dict[int, dict] = {}
    with db() as c:
        for i in range(0, len(ids), 500):
            chunk = ids[i:i + 500]
            for r in c.execute(f"SELECT * FROM kp_films WHERE pk_full=1 AND id IN ({','.join('?' * len(chunk))})", chunk):
                details[r["id"]] = {"description": r["description"], "age_limit": r["age_limit"], "duration": r["duration"],
                                    "rating_kp": r["rating_kp"], "rating_imdb": r["rating_imdb"], "kp_type": r["type"],
                                    "imdb_id": r["imdb_id"], "directors": loads(r["directors"]), "actors": loads(r["actors"])}
    ask = [i for i in ids if i not in details]
    s, requests, error, missing = get_settings(), 0, None, 0
    async with httpx.AsyncClient(timeout=90) as client:
        for i in range(0, len(ask), PK_PAGE_SIZE):
            chunk = ask[i:i + PK_PAGE_SIZE]
            try:
                data = await pk_get(client, s, PK_MOVIE_PATH, {"id": chunk, "limit": PK_PAGE_SIZE, "page": 1,
                                                               "selectFields": PK_DETAIL_FIELDS}, use_cache=False, store=False)
            except (ApiError, httpx.HTTPError) as e:
                error = str(e)  # e.g. the daily limit ran out midway: keep what was found so far
                break
            requests += 1
            items = {it["kinopoisk_id"]: it for it in (pk_item(d, 0) for d in data.get("docs") or [] if d.get("id"))}
            save_kp_films(list(items.values()))
            for fid in chunk:  # a film ПоискКино does not have gets empty people: not offered again
                details[fid] = items.get(fid) or {"directors": [], "actors": []}
                missing += fid not in items
    if req.save_id and details:
        update_saved_details(req.save_id, details)
    out = {str(k): {key: v.get(key) for key in DETAIL_KEYS} for k, v in details.items()}
    found = sum(1 for v in details.values() if v.get("description") or v.get("directors") or v.get("actors"))
    return {"details": out, "requests": requests, "asked": len(ask), "found": found, "missing": missing, "error": error}


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str):
    job = JOBS.get(job_id)
    if not job:
        raise HTTPException(404, "Задача не найдена (сервер перезапускался?)")
    return job


# ---------------------------------------------------------------- saved checks

# Saved checks are kept until deleted with ✕ (no automatic clean-up for now).


def _gap_count(items: list[dict]) -> int:
    """«Есть в базе, нет на сайте» across all our sites (the page's own site filter isn't applied)."""
    return sum(1 for it in items if not it.get("vb_error") and (it.get("vb") or {}).get("in_db") and not it.get("sites"))


def save_top_result(req: "TopReq", items: list[dict], first_page: Optional[int], last_page: Optional[int],
                    total_pages: Optional[int]) -> Optional[str]:
    """Stores a finished check. A «Продолжить» run of the same query (save_id) adds its new films to
    that saved check instead of creating another one. Returns the saved check's id."""
    if not items:
        return None
    now = int(time.time())
    query = req.model_dump(exclude={"label", "save_id", "refresh", "pages", "start_page"})
    with db() as c:
        row = c.execute("SELECT * FROM top_saved WHERE id=?", (req.save_id,)).fetchone() if req.save_id else None
        if row and json.loads(row["query"]) == query:
            merged = json.loads(row["items"])
            known = {it.get("kinopoisk_id") for it in merged}
            merged += [it for it in items if it.get("kinopoisk_id") not in known]
            c.execute("UPDATE top_saved SET items=?, count=?, gap=?, last_page=?, total_pages=?, updated_at=? WHERE id=?",
                      (json.dumps(merged, ensure_ascii=False), len(merged), _gap_count(merged),
                       max(last_page or 0, row["last_page"] or 0) or None, total_pages or row["total_pages"], now, row["id"]))
            return row["id"]
        sid = uuid.uuid4().hex[:12]
        c.execute("INSERT INTO top_saved(id, label, mode, query, first_page, last_page, total_pages, items, count, gap, "
                  "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                  (sid, (req.label or "").strip()[:300] or req.mode, req.mode, json.dumps(query, ensure_ascii=False),
                   first_page, last_page, total_pages, json.dumps(items, ensure_ascii=False), len(items),
                   _gap_count(items), now, now))
        return sid


def update_saved_items(save_id: str, fresh: list[dict]):
    """After «Повторить ошибки»: the re-checked films' video-DB results replace the stored ones."""
    by_id = {it.get("kinopoisk_id"): it for it in fresh}
    with db() as c:
        row = c.execute("SELECT items FROM top_saved WHERE id=?", (save_id,)).fetchone()
        if not row:
            return
        items = json.loads(row["items"])
        for it in items:
            x = by_id.get(it.get("kinopoisk_id"))
            if x:
                it["vb"], it["vb_error"], it["sites"] = x.get("vb"), x.get("vb_error"), x.get("sites", [])
        c.execute("UPDATE top_saved SET items=?, gap=?, updated_at=? WHERE id=?",
                  (json.dumps(items, ensure_ascii=False), _gap_count(items), int(time.time()), save_id))


def _saved_head(r) -> dict:
    return {"id": r["id"], "label": r["label"], "mode": r["mode"], "first_page": r["first_page"],
            "last_page": r["last_page"], "total_pages": r["total_pages"], "count": r["count"], "gap": r["gap"],
            "created_at": r["created_at"], "updated_at": r["updated_at"]}


@app.get("/api/saved")
def list_saved():
    """Saved «Топ фильмов» checks, newest first (without their films)."""
    with db() as c:
        rows = c.execute("SELECT id, label, mode, first_page, last_page, total_pages, count, gap, created_at, updated_at "
                         "FROM top_saved ORDER BY updated_at DESC").fetchall()
    return [_saved_head(r) for r in rows]


@app.get("/api/saved/{save_id}")
def get_saved(save_id: str):
    """One saved check with its films. Our-site links are refreshed, so «Уже добавлен» reflects today."""
    with db() as c:
        r = c.execute("SELECT * FROM top_saved WHERE id=?", (save_id,)).fetchone()
    if not r:
        raise HTTPException(404, "Сохранённая проверка не найдена")
    items = json.loads(r["items"])
    sites = sites_for([it["kinopoisk_id"] for it in items if it.get("kinopoisk_id")])
    for it in items:
        it["sites"] = sites.get(it.get("kinopoisk_id"), [])
    return {**_saved_head(r), "query": json.loads(r["query"]), "items": items}


@app.delete("/api/saved/{save_id}")
def delete_saved(save_id: str):
    with db() as c:
        return {"deleted": c.execute("DELETE FROM top_saved WHERE id=?", (save_id,)).rowcount}


# ---------------------------------------------------------------- intersections («Пересечения» tab)

SERIES_KP_TYPES = {"TV_SERIES", "MINI_SERIES", "TV_SHOW"}
_SERIES_WORDS = ("сериал", "series", "шоу", "show")
CROSS_KINDS = ("film", "series")


def title_kind(kp_type: Optional[str], type_text: Optional[str] = None) -> str:
    """'film' or 'series'. The Kinopoisk type wins when known (film store / check results);
    otherwise the type typed in the site import: «сериал», «шоу»… = series, anything else = film."""
    if kp_type:
        return "series" if kp_type in SERIES_KP_TYPES else "film"
    t = fold(type_text or "")
    return "series" if any(w in t for w in _SERIES_WORDS) else "film"


def _page(items: list, offset: int, limit: int) -> list:
    return items[max(0, offset): max(0, offset) + max(1, min(limit, 100000))]


@app.get("/api/intersect/sites")
def intersect_sites(kind: str = "film", min_sites: int = 2, pair: str = "", q: str = "",
                    offset: int = 0, limit: int = 100):
    """Titles that sit on several of our sites. kind = film | series; pair = "a|b" keeps titles on
    both of those sites. Also returns per-kind totals, per-site counts and site pairs by overlap."""
    if kind not in CROSS_KINDS:
        raise HTTPException(400, "kind: film или series")
    with db() as c:
        rows = c.execute("SELECT e.site, e.kinopoisk_id, e.type, e.extra2, f.type AS kp_type, f.name, f.year "
                         "FROM entries e LEFT JOIN kp_films f ON f.id = e.kinopoisk_id").fetchall()
    titles: dict[int, dict] = {}
    for r in rows:
        t = titles.get(r["kinopoisk_id"])
        if t is None:
            t = titles[r["kinopoisk_id"]] = {"kinopoisk_id": r["kinopoisk_id"], "name": r["name"] or r["extra2"] or None,
                                             "year": r["year"], "kp_type": r["kp_type"], "types": set(), "sites": set()}
        t["sites"].add(r["site"])
        t["types"].add(r["type"] or "")
        if not t["name"] and r["extra2"]:
            t["name"] = r["extra2"]
    for t in titles.values():
        t["kind"] = title_kind(t["kp_type"], " ".join(t["types"]))

    summary = {k: {"titles": 0, "shared": 0} for k in CROSS_KINDS}
    per_site: dict[str, dict] = {}
    pairs: dict[tuple, int] = {}
    for t in titles.values():
        summary[t["kind"]]["titles"] += 1
        for site in t["sites"]:
            per_site.setdefault(site, {"site": site, "film": 0, "series": 0})[t["kind"]] += 1
        if len(t["sites"]) > 1:
            summary[t["kind"]]["shared"] += 1
            if t["kind"] == kind:
                ss = sorted(t["sites"])
                for i in range(len(ss)):
                    for j in range(i + 1, len(ss)):
                        pairs[(ss[i], ss[j])] = pairs.get((ss[i], ss[j]), 0) + 1

    pair_sites = [p for p in pair.split("|") if p] if pair else []
    qf = fold(q.strip())
    hits = [t for t in titles.values()
            if t["kind"] == kind and len(t["sites"]) >= max(2, min_sites)
            and all(p in t["sites"] for p in pair_sites)
            and (not qf or qf in str(t["kinopoisk_id"]) or qf in fold(t["name"] or ""))]
    hits.sort(key=lambda t: (-len(t["sites"]), fold(t["name"] or "~"), t["kinopoisk_id"]))
    out = [{"kinopoisk_id": t["kinopoisk_id"], "name": t["name"], "year": t["year"], "kp_type": t["kp_type"],
            "kind": t["kind"], "sites": sorted(t["sites"])} for t in _page(hits, offset, limit)]
    return {
        "summary": summary,
        "sites": sorted(per_site.values(), key=lambda x: -(x["film"] + x["series"])),
        "pairs": [{"a": a, "b": b, "count": n} for (a, b), n in sorted(pairs.items(), key=lambda kv: -kv[1])[:300]],
        "total": len(hits), "items": out,
    }


@app.get("/api/intersect/checks")
def intersect_checks(ids: str, mode: str = "any", kind: str = "film", q: str = "", offset: int = 0, limit: int = 100):
    """Films/series found in several of the chosen saved checks. mode = any (in at least two) | all
    (in every chosen check). Our-site links and statuses are as of now."""
    if kind not in CROSS_KINDS:
        raise HTTPException(400, "kind: film или series")
    if mode not in ("any", "all"):
        raise HTTPException(400, "mode: any или all")
    want = list(dict.fromkeys(i for i in ids.split(",") if i.strip()))
    if len(want) < 2:
        raise HTTPException(400, "Выберите хотя бы две сохранённые проверки")
    with db() as c:
        rows = c.execute(f"SELECT id, label, items FROM top_saved WHERE id IN ({','.join('?' * len(want))})", want).fetchall()
    if len(rows) < 2:
        raise HTTPException(404, "Выбранные проверки не найдены (удалены?)")
    found: dict[int, dict] = {}
    for r in rows:
        for it in json.loads(r["items"]):
            kid = it.get("kinopoisk_id")
            if not kid:
                continue
            f = found.get(kid)
            if f is None:
                f = found[kid] = {"item": it, "checks": []}
            if not any(ch["id"] == r["id"] for ch in f["checks"]):
                f["checks"].append({"id": r["id"], "label": r["label"]})
    need = len(rows) if mode == "all" else 2
    summary = {k: 0 for k in CROSS_KINDS}
    hits = []
    qf = fold(q.strip())
    for kid, f in found.items():
        if len(f["checks"]) < need:
            continue
        it = f["item"]
        k = title_kind(it.get("kp_type"))
        summary[k] += 1
        if k != kind:
            continue
        if qf and not (qf in str(kid) or qf in fold(it.get("name") or "") or qf in fold(it.get("name_orig") or "")):
            continue
        hits.append(f)
    hits.sort(key=lambda f: (-len(f["checks"]), -int(((f["item"].get("rating_kp") or 0)) * 10), f["item"].get("kinopoisk_id")))
    page = _page(hits, offset, limit)
    sites = sites_for([f["item"]["kinopoisk_id"] for f in page])
    items = []
    for f in page:
        it = dict(f["item"])
        it["sites"] = sites.get(it["kinopoisk_id"], [])
        it["checks"] = f["checks"]
        it["kind"] = kind
        items.append(it)
    return {"summary": summary, "checks": [{"id": r["id"], "label": r["label"]} for r in rows],
            "total": len(hits), "items": items}


# ---------------------------------------------------------------- our sites (entries)

class Entry(BaseModel):
    site: str
    kinopoisk_id: int
    type: str
    extra1: Optional[str] = None
    extra2: Optional[str] = None
    extra3: Optional[str] = None


class ImportReq(BaseModel):
    text: str
    replace_sites: bool = False  # delete existing rows of sites present in the import first


def norm_site(s: str) -> str:
    s = (s or "").strip().lower()
    s = re.sub(r"^https?://", "", s)
    return s.split("/")[0].removeprefix("www.")


def upsert(c, e: Entry):
    c.execute(
        """INSERT INTO entries(site, kinopoisk_id, type, extra1, extra2, extra3, created_at)
           VALUES (?,?,?,?,?,?,?)
           ON CONFLICT(site, kinopoisk_id) DO UPDATE SET
             type=excluded.type, extra1=excluded.extra1, extra2=excluded.extra2, extra3=excluded.extra3""",
        (norm_site(e.site), e.kinopoisk_id, e.type.strip(), e.extra1 or None, e.extra2 or None, e.extra3 or None,
         int(time.time())),
    )


@app.get("/api/sites")
def list_sites():
    with db() as c:
        return [dict(r) for r in c.execute(
            "SELECT site, COUNT(*) AS count FROM entries GROUP BY site ORDER BY site")]


@app.get("/api/entries")
def list_entries(site: str = "", q: str = "", limit: int = 100, offset: int = 0):
    where, args = [], []
    if site:
        where.append("site=?")
        args.append(site)
    if q:
        where.append("(instr(CAST(kinopoisk_id AS TEXT), ?) > 0 OR instr(ci(type), ?) > 0 OR instr(ci(extra1), ?) > 0"
                     " OR instr(ci(extra2), ?) > 0 OR instr(ci(extra3), ?) > 0)")
        args += [fold(q.strip())] * 5
    w = ("WHERE " + " AND ".join(where)) if where else ""
    with db() as c:
        total = c.execute(f"SELECT COUNT(*) FROM entries {w}", args).fetchone()[0]
        rows = c.execute(f"SELECT * FROM entries {w} ORDER BY id DESC LIMIT ? OFFSET ?",
                         args + [min(limit, 1000), offset]).fetchall()
    return {"total": total, "items": [dict(r) for r in rows]}


@app.post("/api/entries")
def add_entry(e: Entry):
    if not e.site.strip() or not e.type.strip():
        raise HTTPException(400, "Сайт, ID Кинопоиска и тип обязательны")
    with db() as c:
        upsert(c, e)
    return {"ok": True}


@app.post("/api/entries/import")
def import_entries(req: ImportReq):
    text = req.text.lstrip("﻿")
    lines = [l for l in text.splitlines() if l.strip()]
    if not lines:
        raise HTTPException(400, "Нечего импортировать")
    def split(line: str) -> list[str]:  # separator detected per line: tab > ; > ,
        d = "\t" if "\t" in line else (";" if ";" in line else ",")
        return next(csv.reader([line], delimiter=d))

    rows = [split(l) for l in lines]
    delim = ";"
    parsed, errors = [], []
    for n, row in enumerate(rows, 1):
        row = [x.strip() for x in row]
        if len(row) < 3 or not row[1].isdigit():
            if n == 1 and len(row) >= 2 and not row[1].isdigit():
                continue  # header
            errors.append(f"строка {n}: ожидается сайт{delim}kinopoisk_id{delim}тип")
            continue
        if not row[0] or not row[2]:
            errors.append(f"строка {n}: сайт и тип обязательны")
            continue
        extras = (row[3:6] + [None, None, None])[:3]
        parsed.append(Entry(site=row[0], kinopoisk_id=int(row[1]), type=row[2],
                            extra1=extras[0], extra2=extras[1], extra3=extras[2]))
    with db() as c:
        if req.replace_sites:
            for s in {norm_site(p.site) for p in parsed}:
                c.execute("DELETE FROM entries WHERE site=?", (s,))
        for p in parsed:
            upsert(c, p)
    return {"imported": len(parsed), "errors": errors[:50], "error_count": len(errors)}


@app.delete("/api/entries/{entry_id}")
def delete_entry(entry_id: int):
    with db() as c:
        c.execute("DELETE FROM entries WHERE id=?", (entry_id,))
    return {"ok": True}


@app.delete("/api/sites/{site}")
def delete_site(site: str):
    with db() as c:
        n = c.execute("DELETE FROM entries WHERE site=?", (site,)).rowcount
    return {"deleted": n}


@app.get("/api/entries/export.csv")
def export_entries(site: str = ""):
    s = get_settings()
    with db() as c:
        q = "SELECT site, kinopoisk_id, type, extra1, extra2, extra3 FROM entries"
        rows = c.execute(q + (" WHERE site=?" if site else "") + " ORDER BY site, kinopoisk_id",
                         [site] if site else []).fetchall()
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";")
    w.writerow(["site", "kinopoisk_id", "type", s["extra1_label"], s["extra2_label"], s["extra3_label"]])
    for r in rows:
        w.writerow(list(r))
    return StreamingResponse(iter(["﻿" + buf.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": "attachment; filename=entries.csv"})


FILTERS_PATH = "/api/v2.2/films/filters"
FILTERS_TTL = 7 * 86400  # genre/country lists change rarely: kept a week regardless of the cache setting
CACHE_CLEAN_EVERY = 3600


def clean_expired_cache() -> int:
    """Deletes cache entries past their lifetime, so the database stops growing (SQLite reuses the freed pages)."""
    s = get_settings()
    now = int(time.time())
    filters_like = f"kp:%{FILTERS_PATH}%"
    with db() as c:
        n = c.execute("DELETE FROM cache WHERE key NOT LIKE ? AND fetched_at < ?", (filters_like, now - cache_ttl(s))).rowcount
        n += c.execute("DELETE FROM cache WHERE key LIKE ? AND fetched_at < ?", (filters_like, now - FILTERS_TTL)).rowcount
    return n


async def _cache_janitor():
    log = logging.getLogger("uvicorn.error")
    while True:
        try:
            n = await asyncio.to_thread(clean_expired_cache)
            if n:
                log.info("cache cleanup: removed %d expired entries", n)
        except Exception:  # noqa: BLE001 - never let cleanup take the app down
            log.exception("cache cleanup failed")
        await asyncio.sleep(CACHE_CLEAN_EVERY)


_JANITOR: set = set()


@app.on_event("startup")
async def _start_cache_janitor():
    t = asyncio.create_task(_cache_janitor())
    _JANITOR.add(t)


# ---------------------------------------------------------------- disk usage

STORAGE_PARTS = [  # (table, label); every other table is counted under «Прочее»
    ("bulk_items", "Массовые проверки"),
    ("top_saved", "Сохранённые проверки («Топ фильмов»)"),
    ("cache", "Кэш ответов API"),
    ("kp_films", "Данные о фильмах"),
    ("entries", "Наши сайты"),
]


def _content_bytes(c, table: str, where: str = "", args: tuple = ()) -> int:
    """Approximate stored size of a table's rows: the length of every value plus ~40 bytes a row."""
    cols = [r["name"] for r in c.execute(f"PRAGMA table_info({table})")]
    expr = " + ".join(f"LENGTH(COALESCE({col}, ''))" for col in cols) or "0"
    row = c.execute(f"SELECT COALESCE(SUM({expr}), 0) + 40 * COUNT(*) FROM {table} {where}", args).fetchone()
    return int(row[0])


@app.get("/api/storage")
def storage():
    """Space used by the database: the whole file, each part, and the biggest checks.
    Per-table figures are exact where SQLite can report them (dbstat: the Docker image), estimates otherwise."""
    files = [DB_PATH, DB_PATH + "-wal", DB_PATH + "-shm"]
    with db() as c:
        page = c.execute("PRAGMA page_size").fetchone()[0]
        free = c.execute("PRAGMA freelist_count").fetchone()[0] * page
        owner = {r["name"]: r["tbl_name"] for r in c.execute("SELECT name, tbl_name FROM sqlite_master WHERE type IN ('table','index')")}
        exact: dict[str, int] = {}
        try:  # pages of each table plus its indexes
            for r in c.execute("SELECT name, SUM(pgsize) AS b FROM dbstat GROUP BY name"):
                t = owner.get(r["name"], r["name"])
                exact[t] = exact.get(t, 0) + r["b"]
        except sqlite3.OperationalError:
            exact = {}
        parts, counted = [], 0
        for table, label in STORAGE_PARTS:
            n = c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            b = exact.get(table) if exact else _content_bytes(c, table)
            counted += b or 0
            parts.append({"key": table, "label": label, "bytes": b or 0, "rows": n})
        jobs = []
        for r in c.execute("SELECT id, source, created_at, total FROM bulk_jobs ORDER BY created_at DESC"):
            jobs.append({"id": r["id"], "source": r["source"], "created_at": r["created_at"], "films": r["total"],
                         "bytes": _content_bytes(c, "bulk_items", "WHERE job_id=?", (r["id"],))})
        saved = [{"id": r["id"], "label": r["label"], "updated_at": r["updated_at"], "films": r["count"],
                  "bytes": r["b"] + 200}
                 for r in c.execute("SELECT id, label, updated_at, count, LENGTH(items) AS b FROM top_saved ORDER BY updated_at DESC")]
    file_bytes = sum(os.path.getsize(f) for f in files if os.path.exists(f))
    if exact:  # bulk_items is one table: share its exact size out by each check's content
        total_est = sum(j["bytes"] for j in jobs) or 1
        bulk_exact = next(p["bytes"] for p in parts if p["key"] == "bulk_items")
        for j in jobs:
            j["bytes"] = round(bulk_exact * j["bytes"] / total_est)
        saved_est = sum(x["bytes"] for x in saved) or 1
        saved_exact = next(p["bytes"] for p in parts if p["key"] == "top_saved")
        for x in saved:
            x["bytes"] = round(saved_exact * x["bytes"] / saved_est)
    return {"file_bytes": file_bytes, "free_bytes": free, "exact": bool(exact), "parts": parts,
            "other_bytes": max(0, file_bytes - free - counted) if exact else None,
            "bulk_jobs": jobs, "saved": saved,
            "bulk_total": sum(j["bytes"] for j in jobs), "saved_total": sum(x["bytes"] for x in saved)}


@app.post("/api/cache/clear")
def clear_cache():
    with db() as c:
        n = c.execute("DELETE FROM cache").rowcount
    try:
        with db() as c:
            c.execute("VACUUM")  # give the freed space back to the disk (explicit action, may take a few seconds)
    except sqlite3.OperationalError:
        pass  # busy (e.g. a bulk check is writing): space is still reused, just not returned to the disk now
    return {"deleted": n}


# ---------------------------------------------------------------- bulk check (persistent background jobs)
# imported last: app.bulk uses the helpers defined above
from app.bulk import bulk_startup, router as bulk_router  # noqa: E402

app.include_router(bulk_router)
app.add_event_handler("startup", bulk_startup)
