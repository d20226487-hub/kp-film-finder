"""Optional SOAX proxy for video-database requests (Kinopoisk always goes direct).

SOAX routes by the proxy USERNAME; the package key is the password. Same two formats as Serp Monitor:
    current (port 1337): network-res-country-kz-session-ab12-onerror-fail   (res = residential, mob = mobile)
    legacy  (port 5000): package-123-country-kz-sessionid-ab12-sessionlength-600

A session id pins one exit IP, and `onerror-fail` makes a dead node fail instead of being swapped silently.
Lookups here are independent of each other, so after a connection failure the next attempt simply starts
a new session (= another IP). There is no fallback to a direct connection.
"""
import re
import secrets

import httpx

FORMATS = {"current": 1337, "legacy": 5000}
NETWORKS = {"res": "резидентные", "mob": "мобильные"}  # current format; in the legacy one the package decides
DEFAULT_HOST = "proxy.soax.com"
SESSION_SECONDS = 600  # legacy format only


def label(s: dict) -> str:
    """"SOAX, KZ, резидентные" for messages."""
    kind = "" if s.get("soax_format") == "legacy" else f", {NETWORKS.get(s.get('soax_network') or 'res', '?')}"
    return f"SOAX, {(s.get('soax_country') or '').upper()}{kind}"


class SoaxConfigError(Exception):
    pass


def enabled(s: dict) -> bool:
    return s.get("soax_enabled") == "1"


def proxy_for(s: dict) -> httpx.Proxy:
    """Proxy with a fresh session id, built from the app settings."""
    key, fmt = s.get("soax_key", ""), s.get("soax_format") or "current"
    country = (s.get("soax_country") or "").strip().lower()
    package = (s.get("soax_package_id") or "").strip()
    if not key:
        raise SoaxConfigError("не указан ключ пакета")
    network = s.get("soax_network") or "res"
    if network not in NETWORKS:
        raise SoaxConfigError("неизвестный тип IP")
    if fmt not in FORMATS:
        raise SoaxConfigError("неизвестный формат подключения")
    if not re.fullmatch(r"[a-z]{2}", country):
        raise SoaxConfigError("код страны должен состоять из двух латинских букв, например kz")
    session = secrets.token_hex(8)
    if fmt == "legacy":
        if not re.fullmatch(r"[A-Za-z0-9]+", package):
            raise SoaxConfigError("для старого формата нужен ID пакета")
        user = f"package-{package}-country-{country}-sessionid-{session}-sessionlength-{SESSION_SECONDS}"
    else:
        user = f"network-{network}-country-{country}-session-{session}-onerror-fail"
    host = re.sub(r"^\w+://", "", (s.get("soax_host") or "").strip()).strip("/") or DEFAULT_HOST
    port = (s.get("soax_port") or "").strip() or str(FORMATS[fmt])
    if not re.fullmatch(r"[A-Za-z0-9.-]+", host) or not port.isdigit() or not 0 < int(port) < 65536:
        raise SoaxConfigError("неверный хост или порт")
    return httpx.Proxy(f"http://{host}:{port}", auth=(user, key))


class VbClient:
    """HTTP client for the video database: direct, or through SOAX when it is enabled."""

    def __init__(self, s: dict):
        self._s = s
        self.via_soax = enabled(s)
        self._client: httpx.AsyncClient | None = None
        self._retired: list[httpx.AsyncClient] = []  # closed at the end: other requests may still be using them

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        for c in [*self._retired, self._client]:
            if c is not None:
                await c.aclose()

    def current(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = (httpx.AsyncClient(timeout=40, proxy=proxy_for(self._s), trust_env=False) if self.via_soax
                            else httpx.AsyncClient(timeout=25))
        return self._client

    def rotate(self, failed: httpx.AsyncClient):
        """New SOAX session after a failure. Parallel requests that failed on the same session rotate it once."""
        if self.via_soax and self._client is failed:
            self._retired.append(failed)
            self._client = None
